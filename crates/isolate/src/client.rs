use std::{
    collections::{
        BTreeMap,
        BTreeSet,
        HashMap,
        VecDeque,
    },
    env,
    mem,
    pin::pin,
    sync::{
        atomic::{
            AtomicBool,
            AtomicUsize,
            Ordering,
        },
        Arc,
        Once,
    },
    task::Poll,
    time::Duration,
};

use ::metrics::{
    IntoLabel,
    Timer,
};
use anyhow::Context as _;
use async_trait::async_trait;
use common::{
    auth::AuthConfig,
    backoff::Backoff,
    codel_queue::{
        new_codel_queue_async_with_reserved_capacity,
        CoDelQueueExpiredReceiver,
        CoDelQueueReceiver,
        CoDelQueueSendError,
        CoDelQueueSender,
        ExpiredInQueue,
    },
    components::{
        CanonicalizedComponentFunctionPath,
        CanonicalizedComponentModulePath,
        ComponentDefinitionPath,
    },
    errors::{
        recapture_stacktrace,
        JsError,
    },
    execution_context::ExecutionContext,
    fastrace_helpers::{
        initialize_root_from_parent,
        EncodedSpan,
    },
    http::{
        fetch::FetchClient,
        RoutedHttpPath,
    },
    knobs::{
        ANALYZE_CONCURRENCY,
        CODEL_QUEUE_CONGESTED_EXPIRATION_MILLIS,
        CODEL_QUEUE_IDLE_EXPIRATION_MILLIS,
        HEAP_WORKER_REPORT_INTERVAL_SECONDS,
        ISOLATE_CONTEXT_CACHE_MAX_RESIDENTS,
        ISOLATE_CONTROL_PLANE_HARD_MAX_AGE_MILLIS,
        ISOLATE_CONTROL_PLANE_LANE_ENABLED,
        ISOLATE_CONTROL_PLANE_QUEUE_CAPACITY,
        ISOLATE_DEPENDENCY_WORKER_RESERVE,
        ISOLATE_IDLE_TIMEOUT,
        ISOLATE_MAX_ARRAY_BUFFER_TOTAL_SIZE,
        ISOLATE_MAX_HEAP_EXTRA_SIZE,
        ISOLATE_MAX_LIFETIME,
        ISOLATE_MAX_USER_HEAP_SIZE,
        ISOLATE_QUEUE_DELAY_CONTROL_ENABLED,
        ISOLATE_QUEUE_DELAY_INTERVAL_MILLIS,
        ISOLATE_QUEUE_DELAY_SHED_THRESHOLD_MILLIS,
        ISOLATE_QUEUE_DELAY_TARGET_MILLIS,
        ISOLATE_QUEUE_HARD_MAX_AGE_MILLIS,
        ISOLATE_QUEUE_SIZE,
        MAX_ISOLATE_ACTION_WORKERS,
        MAX_ISOLATE_ACTION_WORKERS_PER_FUNCTION,
        REUSE_ISOLATES,
        V8_THREADS,
    },
    log_lines::LogLine,
    memory_pressure::MemoryPressureSignal,
    query_analysis_admission::{
        QueryAnalysisAdmission,
        QueryAnalysisPermit,
    },
    query_journal::QueryJournal,
    runtime::{
        shutdown_and_join,
        Runtime,
        SpawnHandle,
        UnixTimestamp,
    },
    schemas::DatabaseSchema,
    types::{
        ActiveJavascriptClass,
        DeploymentMetadata,
        HttpActionRoute,
        ModuleEnvironment,
        SchedulerDependencyClass,
        UdfRuntime,
        UdfType,
    },
    utils::ensure_utc,
};
use database::{
    shutdown_error,
    Transaction,
};
use deno_core::v8::{
    self,
    V8,
};
use errors::{
    ErrorMetadata,
    ErrorMetadataAnyhowExt,
};
use fastrace::{
    func_path,
    future::FutureExt as _,
    local::LocalSpan,
    Event,
};
use file_storage::{
    FileDownloads,
    TransactionalFileStorage,
};
use futures::{
    future::{
        self,
        Join,
        Ready,
    },
    stream::{
        self,
        FuturesUnordered,
        StreamExt,
    },
    task::AtomicWaker,
    TryStreamExt as _,
};
use itertools::Either;
use keybroker::{
    FunctionRunnerKeyBroker,
    Identity,
};
use model::{
    config::types::ModuleConfig,
    environment_variables::types::{
        EnvVarName,
        EnvVarValue,
    },
    modules::module_versions::{
        AnalyzedModule,
        FullModuleSource,
        ModuleSource,
        SourceMap,
    },
    udf_config::types::UdfConfig,
};
use parking_lot::Mutex;
use prometheus::VMHistogram;
use sync_types::CanonicalizedModulePath;
#[cfg(feature = "static-hermes-wasmtime-gate")]
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::{
    mpsc,
    oneshot,
};
use tokio_stream::wrappers::ReceiverStream;
use tracing::Instrument as _;
use udf::{
    validation::{
        ActionReturnValidation,
        ValidatedHttpPath,
        ValidatedPathAndArgs,
    },
    ActionCallbacks,
    ActionOutcome,
    EvaluateAppDefinitionsResult,
    FunctionOutcome,
    HttpActionOutcome,
    HttpActionResponseStreamer,
    NestedUdfOutcome,
};

#[cfg(feature = "static-hermes-wasmtime-gate")]
use crate::environment::udf::static_hermes_wasmtime_gate::{
    observe_v8_primary_demand,
    PreparedStaticHermesWasmtimeInvocation,
    PrimaryDemandObservation,
    StaticHermesWasmtimeRouteHandle,
};
use crate::{
    concurrency_limiter::{
        ConcurrencyLimiter,
        ConcurrencyPermit,
        ConcurrencyPermitPhase,
    },
    context_cache::{
        context_cache_key,
        CachedContexts,
        ContextCache,
        ContextCacheBudget,
        MissRetention,
        MissWorkerSelection,
        ReusableContextKind,
        MAX_REUSABLE_CONTEXTS_PER_ISOLATE,
    },
    isolate::{
        Isolate,
        IsolateHeapStats,
    },
    isolate_queue::{
        new_isolate_queue,
        IsolateQueueConfig,
        IsolateQueueEligibility,
        IsolateQueueExpiredReceiver,
        IsolateQueueLane,
        IsolateQueueMetricsReporter,
        IsolateQueueOutput,
        IsolateQueueReceiver,
        IsolateQueueRejection,
        IsolateQueueSendError,
        IsolateQueueSender,
    },
    metrics::{
        self,
        log_aggregated_heap_stats,
        log_pool_max,
        log_pool_running_count,
        log_worker_stolen,
        queue_timer,
        rejected_before_execution_error,
        RejectedBeforeExecutionReason,
        SchedulerContextAffinityOutcome,
    },
    module_cache::{
        AnalysisModuleSnapshot,
        ModuleCache,
        V8ModuleSource,
    },
    termination::{
        ContextId,
        ExecutionHandle,
        IsolateTerminationReason,
    },
};

const ISOLATE_QUEUE_METRICS_LOG_FREQUENCY: Duration = Duration::from_secs(1);

struct AnalysisCapacityReservation {
    _permit: QueryAnalysisPermit,
}

impl AnalysisCapacityReservation {
    fn new(permit: QueryAnalysisPermit) -> Self {
        metrics::increment_analysis_capacity_reservations_in_use();
        Self { _permit: permit }
    }
}

impl Drop for AnalysisCapacityReservation {
    fn drop(&mut self) {
        // Keep the permit unavailable until after occupancy accounting is
        // decremented so a replacement cannot make the gauge exceed capacity.
        metrics::decrement_analysis_capacity_reservations_in_use();
    }
}

struct AnalyzeResponse {
    result: anyhow::Result<Result<AnalyzedModule, JsError>>,
    _capacity_reservation: Option<AnalysisCapacityReservation>,
}

impl AnalyzeResponse {
    fn into_result(self) -> anyhow::Result<Result<AnalyzedModule, JsError>> {
        // Keep admission through response receipt, then release it before the
        // caller can classify the result and enter retry backoff.
        let Self {
            result,
            _capacity_reservation,
        } = self;
        drop(_capacity_reservation);
        result
    }
}

/// Owns analysis admission until the queued attempt produces its response.
///
/// The reservation moves into the response payload so caller cancellation
/// cannot release shared capacity while a dispatched worker is still running.
pub struct AnalyzeResponseSender {
    sender: oneshot::Sender<AnalyzeResponse>,
    capacity_reservation: Option<AnalysisCapacityReservation>,
}

impl AnalyzeResponseSender {
    fn new(
        sender: oneshot::Sender<AnalyzeResponse>,
        capacity_reservation: Option<AnalysisCapacityReservation>,
    ) -> Self {
        Self {
            sender,
            capacity_reservation,
        }
    }

    pub fn send(self, result: anyhow::Result<Result<AnalyzedModule, JsError>>) {
        // A failed send drops this payload here, after the worker or scheduler
        // has finished owning the request, rather than at caller cancellation.
        let response = AnalyzeResponse {
            result,
            _capacity_reservation: self.capacity_reservation,
        };
        let _ = self.sender.send(response);
    }

    fn is_closed(&self) -> bool {
        self.sender.is_closed()
    }

    async fn closed(&mut self) {
        self.sender.closed().await;
    }
}

pub const PAUSE_RECREATE_CLIENT: &str = "recreate_client";
pub const PAUSE_REQUEST: &str = "pause_request";

/// Caller-drop signal for one isolate execution tree.
///
/// Nested UDF syscalls are unbatched, so same-isolate recursion has one active
/// descendant chain. Waking the most recently registered frame repolls the
/// `RecursiveExecutor` tree.
#[derive(Clone)]
pub struct CancellationSignal {
    inner: Arc<CancellationState>,
}

struct CancellationState {
    cancelled: AtomicBool,
    waker: AtomicWaker,
    execution: parking_lot::Mutex<Option<(ExecutionHandle, ContextId)>>,
}

pub(crate) struct CancellationRegistration(CancellationSignal);

impl Drop for CancellationRegistration {
    fn drop(&mut self) {
        self.0.inner.execution.lock().take();
    }
}

impl CancellationSignal {
    pub(crate) fn new() -> Self {
        Self {
            inner: Arc::new(CancellationState {
                cancelled: AtomicBool::new(false),
                waker: AtomicWaker::new(),
                execution: parking_lot::Mutex::new(None),
            }),
        }
    }

    pub(crate) fn cancel(&self) {
        self.inner.cancelled.store(true, Ordering::Release);
        if let Some((handle, context)) = &*self.inner.execution.lock() {
            handle.terminate_if_current(
                context,
                IsolateTerminationReason::SystemError(Some(
                    ErrorMetadata::bad_request(
                        "AnalysisCancelled",
                        "Deployment analysis was cancelled",
                    )
                    .into(),
                ))
                .into(),
            );
        }
        self.inner.waker.wake();
    }

    pub(crate) fn bind_analysis_execution(
        &self,
        handle: ExecutionHandle,
        context: ContextId,
    ) -> CancellationRegistration {
        {
            let mut execution = self.inner.execution.lock();
            assert!(
                execution.is_none(),
                "cancellation signal already owns an execution"
            );
            *execution = Some((handle, context));
        }
        if self.is_cancelled() {
            self.cancel();
        }
        CancellationRegistration(self.clone())
    }

    #[cfg(test)]
    pub(crate) fn new_for_test() -> Self {
        Self::new()
    }

    #[cfg(test)]
    pub(crate) fn cancel_for_test(&self) {
        self.cancel();
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        self.inner.cancelled.load(Ordering::Acquire)
    }

    pub(crate) async fn cancelled(&self) {
        std::future::poll_fn(|cx| {
            if self.is_cancelled() {
                return std::task::Poll::Ready(());
            }
            self.inner.waker.register(cx.waker());
            // Recheck after registration so cancellation between the first load and
            // waker installation cannot be lost.
            if self.is_cancelled() {
                std::task::Poll::Ready(())
            } else {
                std::task::Poll::Pending
            }
        })
        .await
    }
}

struct CancelExecutionOnDrop(Option<CancellationSignal>);

impl CancelExecutionOnDrop {
    fn disarm(mut self) {
        self.0 = None;
    }
}

impl Drop for CancelExecutionOnDrop {
    fn drop(&mut self) {
        if let Some(signal) = &self.0 {
            signal.cancel();
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct RequestSchedulingProperties {
    unblocks_ancestor: bool,
    can_block_on_descendant: bool,
    is_isolate_action: bool,
    is_control_plane: bool,
    active_javascript_class: ActiveJavascriptClass,
}

impl RequestSchedulingProperties {
    fn queue_lane(self) -> IsolateQueueLane {
        assert!(
            !self.is_control_plane || !self.unblocks_ancestor,
            "control-plane isolate requests must not unblock an ancestor"
        );
        if self.is_control_plane {
            IsolateQueueLane::ControlPlane
        } else if self.unblocks_ancestor {
            IsolateQueueLane::Dependency
        } else if self.active_javascript_class == ActiveJavascriptClass::HighPriorityMutation {
            IsolateQueueLane::HighPriorityMutation
        } else if self.is_isolate_action {
            IsolateQueueLane::IndependentAction
        } else {
            IsolateQueueLane::Ordinary
        }
    }
}

impl IntoLabel for RequestSchedulingProperties {
    fn as_label(&self) -> &'static str {
        if self.is_control_plane {
            assert!(
                !self.unblocks_ancestor && !self.can_block_on_descendant && !self.is_isolate_action,
                "control-plane isolate scheduling properties are inconsistent"
            );
            return "control_plane";
        }
        match (self.unblocks_ancestor, self.can_block_on_descendant) {
            (false, false) => "independent",
            (false, true) => "descendant_holder",
            (true, false) => "dependency",
            (true, true) => "dependency_descendant_holder",
        }
    }
}

fn log_scheduler_caller_dropped(
    pool_name: &'static str,
    scheduling_properties: RequestSchedulingProperties,
) {
    if !scheduling_properties.is_control_plane {
        return;
    }
    metrics::log_scheduler_request_rejected(
        pool_name,
        scheduling_properties.as_label(),
        "caller_dropped",
    );
    metrics::log_isolate_queue_rejection(
        pool_name,
        scheduling_properties.queue_lane().as_label(),
        "caller_dropped",
    );
}

enum SchedulerQueueSender<RT: Runtime, T> {
    Legacy(CoDelQueueSender<RT, T>),
    LaneDelayControl(IsolateQueueSender<RT, T>),
}

impl<RT: Runtime, T> Clone for SchedulerQueueSender<RT, T> {
    fn clone(&self) -> Self {
        match self {
            Self::Legacy(sender) => Self::Legacy(sender.clone()),
            Self::LaneDelayControl(sender) => Self::LaneDelayControl(sender.clone()),
        }
    }
}

impl<RT: Runtime, T> SchedulerQueueSender<RT, T> {
    fn try_send(&self, item: T, lane: IsolateQueueLane) -> Result<bool, IsolateQueueSendError> {
        match self {
            Self::Legacy(sender) => {
                let result = if lane == IsolateQueueLane::Dependency {
                    sender.try_send_with_reserved_capacity_detailed(item)
                } else {
                    sender.try_send_detailed(item).map(|()| false)
                };
                result.map_err(|error| match error {
                    CoDelQueueSendError::Full => IsolateQueueSendError::QueueFull,
                    CoDelQueueSendError::Closed => IsolateQueueSendError::SchedulerClosed,
                })
            },
            Self::LaneDelayControl(sender) => sender.try_send(item, lane),
        }
    }
}

pub(crate) enum SchedulerQueueReceiver<RT: Runtime, T> {
    Legacy(CoDelQueueReceiver<RT, T>),
    LaneDelayControl(IsolateQueueReceiver<RT, T>),
}

enum SchedulerQueueExpiredReceiver<RT: Runtime, T> {
    Legacy(CoDelQueueExpiredReceiver<RT, T>),
    LaneDelayControl(IsolateQueueExpiredReceiver<RT, T>),
}

impl<RT: Runtime, T> SchedulerQueueReceiver<RT, T> {
    async fn recv_next_selecting(
        &mut self,
        mut select: impl FnMut(&T) -> IsolateQueueEligibility,
    ) -> Option<IsolateQueueOutput<T>> {
        match self {
            Self::Legacy(receiver) => receiver
                .recv_next_selecting(|item| select(item).is_eligible().then_some(()))
                .await
                .map(|(item, expiration)| match expiration {
                    Ok(permit_deadline) => IsolateQueueOutput {
                        item,
                        rejection: None,
                        permit_deadline: Some(permit_deadline),
                        dispatch_sojourn: None,
                    },
                    Err(_) => IsolateQueueOutput {
                        item,
                        rejection: Some(IsolateQueueRejection::HardExpired),
                        permit_deadline: None,
                        dispatch_sojourn: None,
                    },
                }),
            Self::LaneDelayControl(receiver) => receiver.recv_next_selecting(select).await,
        }
    }

    fn metrics_reporter(&self) -> Option<IsolateQueueMetricsReporter<RT, T>> {
        match self {
            Self::Legacy(_) => None,
            Self::LaneDelayControl(receiver) => Some(receiver.metrics_reporter()),
        }
    }

    fn expired_receiver(&self) -> SchedulerQueueExpiredReceiver<RT, T> {
        match self {
            Self::Legacy(receiver) => {
                SchedulerQueueExpiredReceiver::Legacy(receiver.expired_receiver())
            },
            Self::LaneDelayControl(receiver) => {
                SchedulerQueueExpiredReceiver::LaneDelayControl(receiver.expired_receiver())
            },
        }
    }
}

impl<RT: Runtime, T> SchedulerQueueExpiredReceiver<RT, T> {
    async fn recv_next_expired(
        &mut self,
        select: impl FnMut(&T) -> IsolateQueueEligibility,
    ) -> Option<IsolateQueueOutput<T>> {
        match self {
            Self::Legacy(receiver) => receiver.next().await.map(|(item, _)| IsolateQueueOutput {
                item,
                rejection: Some(IsolateQueueRejection::HardExpired),
                permit_deadline: None,
                dispatch_sojourn: None,
            }),
            Self::LaneDelayControl(receiver) => receiver.recv_next_expired(select).await,
        }
    }
}

fn new_scheduler_queue<RT: Runtime, T>(
    rt: RT,
    pool_name: &'static str,
    capacity: usize,
    reserved_capacity: usize,
    delay_control_config: Option<IsolateQueueConfig>,
) -> (SchedulerQueueSender<RT, T>, SchedulerQueueReceiver<RT, T>) {
    let total_capacity = capacity
        .checked_add(reserved_capacity)
        .expect("validated isolate queue capacity must not overflow");
    metrics::log_isolate_queue_capacity(pool_name, "shared_base", capacity);
    metrics::log_isolate_queue_capacity(pool_name, "total", total_capacity);
    if let Some(config) = delay_control_config {
        metrics::log_isolate_queue_capacity(
            pool_name,
            "control_plane_lane",
            config.control_plane_capacity,
        );
        let (sender, receiver) =
            new_isolate_queue(rt, pool_name, capacity, reserved_capacity, config);
        (
            SchedulerQueueSender::LaneDelayControl(sender),
            SchedulerQueueReceiver::LaneDelayControl(receiver),
        )
    } else {
        let (sender, receiver) =
            new_codel_queue_async_with_reserved_capacity(rt, capacity, reserved_capacity);
        metrics::log_isolate_queue_policy(pool_name, "legacy_codel");
        metrics::log_isolate_queue_config(
            pool_name,
            "idle_expiration_millis",
            *CODEL_QUEUE_IDLE_EXPIRATION_MILLIS,
        );
        metrics::log_isolate_queue_config(
            pool_name,
            "congested_expiration_millis",
            *CODEL_QUEUE_CONGESTED_EXPIRATION_MILLIS,
        );
        (
            SchedulerQueueSender::Legacy(sender),
            SchedulerQueueReceiver::Legacy(receiver),
        )
    }
}

enum ExternalPermitWaitOutcome {
    Acquired(ConcurrencyPermit),
    CallerDropped,
    DeadlineElapsed,
}

enum InternalPermitWaitOutcome {
    Acquired(ConcurrencyPermit),
    CallerDropped,
}

fn reject_queued_request<RT: Runtime>(
    request: Request<RT>,
    rejection: IsolateQueueRejection,
    pool_name: &'static str,
    control_plane_lane_enabled: bool,
) {
    let scheduling_properties = request.scheduling_properties(control_plane_lane_enabled);
    match rejection {
        IsolateQueueRejection::HardExpired => {
            metrics::log_scheduler_request_expired(pool_name, scheduling_properties.as_label());
        },
        IsolateQueueRejection::DelayControlShed => {
            metrics::log_scheduler_request_rejected(
                pool_name,
                scheduling_properties.as_label(),
                "delay_control_shed",
            );
        },
    }
    request.expire(ExpiredInQueue);
}

async fn wait_for_external_permit<RT: Runtime>(
    rt: RT,
    limiter: ConcurrencyLimiter,
    mut request: Request<RT>,
    permit_deadline: tokio::time::Instant,
    dispatch_sojourn: Option<(IsolateQueueLane, Duration)>,
) -> PendingExternalPermit<RT> {
    let client_id = Arc::new(request.client_id.clone());
    let active_javascript_class = request.active_javascript_class;
    let outcome = tokio::select! {
        biased;
        () = request.response_closed() => ExternalPermitWaitOutcome::CallerDropped,
        () = rt.wait(
            permit_deadline.saturating_duration_since(rt.monotonic_now()),
        ) => ExternalPermitWaitOutcome::DeadlineElapsed,
        permit = limiter.acquire_with_class(
            client_id,
            active_javascript_class,
            ConcurrencyPermitPhase::Initial,
        ) => {
            // The timer precedes the permit so an ordinary readiness tie times
            // out without registering capacity. Recheck absolute time after
            // acquisition in case the clock advanced before wake delivery.
            if rt.monotonic_now() >= permit_deadline {
                ExternalPermitWaitOutcome::DeadlineElapsed
            } else {
                ExternalPermitWaitOutcome::Acquired(permit)
            }
        },
    };
    PendingExternalPermit {
        request,
        outcome,
        dispatch_sojourn,
    }
}

fn validate_control_plane_lane_config(
    enabled: bool,
    control_plane_capacity: usize,
    control_plane_hard_max_age: Duration,
    queue_capacity: usize,
    ordinary_hard_max_age: Duration,
    delay_control_enabled: bool,
    analyze_concurrency: usize,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        analyze_concurrency > 0,
        "ANALYZE_CONCURRENCY must be greater than zero"
    );
    if !enabled {
        return Ok(());
    }
    anyhow::ensure!(
        delay_control_enabled,
        "ISOLATE_CONTROL_PLANE_LANE_ENABLED requires ISOLATE_QUEUE_DELAY_CONTROL_ENABLED=true"
    );
    anyhow::ensure!(
        control_plane_capacity >= analyze_concurrency,
        "ISOLATE_CONTROL_PLANE_QUEUE_CAPACITY must be at least ANALYZE_CONCURRENCY"
    );
    anyhow::ensure!(
        control_plane_capacity < queue_capacity,
        "ISOLATE_CONTROL_PLANE_QUEUE_CAPACITY must leave ordinary space in ISOLATE_QUEUE_SIZE"
    );
    anyhow::ensure!(
        control_plane_hard_max_age > ordinary_hard_max_age,
        "ISOLATE_CONTROL_PLANE_HARD_MAX_AGE_MILLIS must be greater than \
         ISOLATE_QUEUE_HARD_MAX_AGE_MILLIS"
    );
    Ok(())
}

#[derive(Clone, Copy, Debug, Default)]
struct ActiveRequestCounts {
    total: usize,
    independent_actions: usize,
    control_plane: usize,
}

impl ActiveRequestCounts {
    fn is_empty(&self) -> bool {
        self.total == 0
    }

    fn increment(&mut self, properties: RequestSchedulingProperties) {
        self.total += 1;
        self.control_plane += usize::from(properties.is_control_plane);
        if properties.is_isolate_action && !properties.unblocks_ancestor {
            self.independent_actions += 1;
        }
    }

    fn decrement(&mut self, properties: RequestSchedulingProperties) {
        self.total = self
            .total
            .checked_sub(1)
            .expect("active request class count underflow");
        self.control_plane = self
            .control_plane
            .checked_sub(usize::from(properties.is_control_plane))
            .expect("active control-plane count underflow");
        if properties.is_isolate_action && !properties.unblocks_ancestor {
            self.independent_actions = self
                .independent_actions
                .checked_sub(1)
                .expect("active independent action count underflow");
        }
    }

    fn add_assign(&mut self, other: Self) {
        self.total += other.total;
        self.independent_actions += other.independent_actions;
        self.control_plane += other.control_plane;
    }
}

fn active_javascript_class_index(class: ActiveJavascriptClass) -> usize {
    match class {
        ActiveJavascriptClass::Dependency => 0,
        ActiveJavascriptClass::Protected => 1,
        ActiveJavascriptClass::Degradable => 2,
        ActiveJavascriptClass::ControlPlane => 3,
        ActiveJavascriptClass::HighPriorityMutation => 4,
    }
}

struct PendingExternalPermit<RT: Runtime> {
    request: Request<RT>,
    outcome: ExternalPermitWaitOutcome,
    dispatch_sojourn: Option<(IsolateQueueLane, Duration)>,
}

struct PendingInternalPermit<RT: Runtime> {
    request: Request<RT>,
    outcome: InternalPermitWaitOutcome,
}

async fn wait_for_internal_permit<RT: Runtime>(
    limiter: ConcurrencyLimiter,
    mut request: Request<RT>,
) -> PendingInternalPermit<RT> {
    let client_id = Arc::new(request.client_id.clone());
    assert_eq!(
        request.active_javascript_class,
        ActiveJavascriptClass::Dependency,
        "internal isolate callbacks must unblock an ancestor"
    );
    let outcome = tokio::select! {
        biased;
        () = request.response_closed() => InternalPermitWaitOutcome::CallerDropped,
        permit = limiter.acquire_internal_dependency(client_id) => {
            InternalPermitWaitOutcome::Acquired(permit)
        },
    };
    PendingInternalPermit { request, outcome }
}

enum SchedulerDispatchOutcome {
    Continue,
    Shutdown,
}

struct ActiveRequestGuard {
    active_workers: Arc<AtomicUsize>,
    pool_name: &'static str,
    scheduling_properties: RequestSchedulingProperties,
    // A response can precede context preparation or dirty-isolate destruction.
    // Keep V8 query/analysis capacity until this worker becomes reusable.
    _v8_capacity_reservation: Option<QueryAnalysisPermit>,
    #[cfg(feature = "static-hermes-wasmtime-gate")]
    _primary_demand: Option<[PrimaryDemandObservation; 2]>,
}

fn per_client_worker_capacity(max_workers: usize, max_percent_per_client: usize) -> usize {
    // Split the percentage calculation so a representable worker total cannot
    // overflow before the result is clamped back to that same total.
    let percentage_capacity = if max_percent_per_client >= 100 {
        max_workers
    } else {
        let complete_hundreds = (max_workers / 100) * max_percent_per_client;
        let remainder = (max_workers % 100) * max_percent_per_client;
        complete_hundreds + remainder.div_ceil(100)
    };
    percentage_capacity.max(1).min(max_workers)
}

fn context_cache_capacity(
    max_workers: usize,
    per_isolate_capacity: usize,
    configured_capacity: Option<usize>,
) -> anyhow::Result<usize> {
    per_isolate_capacity
        .checked_mul(16)
        .context("context cache frequency-aging interval overflow")?;
    let structural_capacity = max_workers
        .checked_mul(per_isolate_capacity)
        .context("isolate context cache structural capacity overflow")?;
    let capacity = configured_capacity.unwrap_or(structural_capacity);
    anyhow::ensure!(
        capacity > 0,
        "ISOLATE_CONTEXT_CACHE_MAX_RESIDENTS must be greater than zero"
    );
    anyhow::ensure!(
        capacity <= structural_capacity,
        "ISOLATE_CONTEXT_CACHE_MAX_RESIDENTS must not exceed the structural capacity of \
         {structural_capacity}"
    );
    Ok(capacity)
}

impl ActiveRequestGuard {
    fn new(
        active_workers: Arc<AtomicUsize>,
        pool_name: &'static str,
        scheduling_properties: RequestSchedulingProperties,
        v8_capacity_reservation: Option<QueryAnalysisPermit>,
    ) -> Self {
        active_workers.fetch_add(1, Ordering::Relaxed);
        metrics::log_scheduler_active_request_started(
            pool_name,
            scheduling_properties.as_label(),
            scheduling_properties.is_isolate_action,
        );
        Self {
            active_workers,
            pool_name,
            scheduling_properties,
            _v8_capacity_reservation: v8_capacity_reservation,
            #[cfg(feature = "static-hermes-wasmtime-gate")]
            _primary_demand: None,
        }
    }
}

impl Drop for ActiveRequestGuard {
    fn drop(&mut self) {
        self.active_workers
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |count| {
                count.checked_sub(1)
            })
            .expect("active worker count underflow");
        metrics::log_scheduler_active_request_finished(
            self.pool_name,
            self.scheduling_properties.as_label(),
            self.scheduling_properties.is_isolate_action,
        );
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct IndependentActionKey {
    client_id: String,
    function: CanonicalizedComponentFunctionPath,
    http_route: Option<HttpActionRoute>,
}

struct SchedulerStateSnapshot {
    in_progress_counts_by_client: HashMap<String, ActiveRequestCounts>,
    active_counts: ActiveRequestCounts,
    max_workers: usize,
    base_worker_capacity: usize,
    control_plane_worker_reserve: usize,
    max_independent_actions: usize,
    max_independent_actions_per_function: usize,
    independent_actions_by_function: HashMap<IndependentActionKey, usize>,
    max_workers_per_client: usize,
    base_workers_per_client: usize,
}

impl SchedulerStateSnapshot {
    fn can_start_request(
        &self,
        properties: RequestSchedulingProperties,
        client_id: &str,
        action_key: Option<&IndependentActionKey>,
    ) -> bool {
        self.request_eligibility(properties, client_id, action_key)
            .is_eligible()
    }

    fn request_eligibility(
        &self,
        properties: RequestSchedulingProperties,
        client_id: &str,
        action_key: Option<&IndependentActionKey>,
    ) -> IsolateQueueEligibility {
        let client_active_counts = self
            .in_progress_counts_by_client
            .get(client_id)
            .copied()
            .unwrap_or_default();
        IsolateQueueEligibility {
            physical_total: self.active_counts.total >= self.max_workers,
            shared_base: !properties.unblocks_ancestor
                && self.active_counts.total
                    >= self
                        .base_worker_capacity
                        .saturating_sub(if properties.is_control_plane {
                            0
                        } else {
                            self.control_plane_worker_reserve
                                .saturating_sub(self.active_counts.control_plane)
                        }),
            per_client_total: client_active_counts.total >= self.max_workers_per_client,
            per_client_base: !properties.unblocks_ancestor
                && client_active_counts.total
                    >= self.base_workers_per_client.saturating_sub(
                        if properties.is_control_plane {
                            0
                        } else {
                            self.control_plane_worker_reserve
                                .min(self.base_workers_per_client.saturating_sub(1))
                                .saturating_sub(client_active_counts.control_plane)
                        },
                    ),
            independent_action_cap: properties.is_isolate_action
                && !properties.unblocks_ancestor
                && self.active_counts.independent_actions >= self.max_independent_actions,
            independent_action_function_cap: action_key.is_some_and(|key| {
                self.independent_actions_by_function
                    .get(key)
                    .copied()
                    .unwrap_or(0)
                    >= self.max_independent_actions_per_function
            }),
            active_javascript_class_pending: false,
        }
    }

    fn dependency_dispatch_uses_reserve(&self) -> bool {
        self.active_counts.total >= self.base_worker_capacity
    }
}

#[derive(Clone)]
pub struct IsolateConfig {
    // Name of isolate pool, used in metrics.
    pub name: &'static str,

    // Typically, the user timeout is configured based on environment. This
    // allows us to set an upper bound to it that we use for tests.
    max_user_timeout: Option<Duration>,

    pub(crate) limiter: ConcurrencyLimiter,

    context_cache_budget: Arc<ContextCacheBudget>,
    memory_pressure: MemoryPressureSignal,
}

impl IsolateConfig {
    pub fn new(name: &'static str, limiter: ConcurrencyLimiter) -> Self {
        Self {
            name,
            max_user_timeout: None,
            limiter,
            context_cache_budget: Arc::new(ContextCacheBudget::new(
                *MAX_REUSABLE_CONTEXTS_PER_ISOLATE,
            )),
            memory_pressure: MemoryPressureSignal::default(),
        }
    }

    pub fn max_user_timeout(&self) -> Option<Duration> {
        self.max_user_timeout
    }

    pub fn with_context_cache_budget(
        mut self,
        capacity: usize,
        memory_pressure: MemoryPressureSignal,
    ) -> Self {
        self.context_cache_budget = Arc::new(ContextCacheBudget::new(capacity));
        self.memory_pressure = memory_pressure;
        self
    }
}

pub struct UdfRequest<RT: Runtime> {
    pub path_and_args: ValidatedPathAndArgs,
    pub udf_type: UdfType,
    pub transaction: Transaction<RT>,
    pub unix_timestamp: UnixTimestamp,
    pub journal: QueryJournal,
    pub context: ExecutionContext,
    pub environment_data: EnvironmentData<RT>,
    pub file_downloads: FileDownloads,
    /// Query-shadow collection is opt-in because normal UDF execution has no
    /// consumer for this process-local evidence.
    pub trace_host_operations: bool,
    /// Capture only reads made while the user handler is executing.
    pub capture_handler_reads: bool,
    /// Keep shadow admission held while separately scheduled nested V8 work
    /// drains after the parent Wasm request is cancelled.
    #[cfg(feature = "static-hermes-wasmtime-gate")]
    pub shadow_work_guard: Option<Arc<OwnedSemaphorePermit>>,
}

pub struct HttpActionRequest<RT: Runtime> {
    pub http_module_path: ValidatedHttpPath,
    pub routed_path: RoutedHttpPath,
    pub http_route: Option<HttpActionRoute>,
    pub http_request: udf::HttpActionRequest,
    pub transaction: Transaction<RT>,
    pub identity: Identity,
    pub context: ExecutionContext,
    pub environment_data: EnvironmentData<RT>,
}

pub struct ActionRequest<RT: Runtime> {
    pub params: ActionRequestParams,
    pub return_validation: ActionReturnValidation,
    pub transaction: Transaction<RT>,
    pub identity: Identity,
    pub context: ExecutionContext,
    pub environment_data: EnvironmentData<RT>,
}

#[derive(Clone, PartialEq, Eq)]
pub struct ActionRequestParams {
    pub path_and_args: ValidatedPathAndArgs,
}

#[derive(Clone)]
pub struct EnvironmentData<RT: Runtime> {
    pub key_broker: FunctionRunnerKeyBroker,
    pub default_system_env_vars: BTreeMap<EnvVarName, EnvVarValue>,
    pub file_storage: TransactionalFileStorage<RT>,
    pub module_loader: Arc<dyn ModuleCache<RT>>,
    pub deployment: DeploymentMetadata,
    pub udf_runtime: Option<UdfRuntime>,
    #[cfg(feature = "static-hermes-wasmtime-gate")]
    pub host_secret_values: Option<BTreeMap<String, HostSecretValue>>,
}

#[cfg(feature = "static-hermes-wasmtime-gate")]
#[derive(Clone, Eq, PartialEq)]
pub struct HostSecretValue(Arc<Vec<u8>>);

#[cfg(feature = "static-hermes-wasmtime-gate")]
impl HostSecretValue {
    pub fn new(value: impl Into<Vec<u8>>) -> Self {
        Self(Arc::new(value.into()))
    }

    pub(crate) fn as_bytes(&self) -> &[u8] {
        self.0.as_slice()
    }
}

pub struct Request<RT: Runtime> {
    pub client_id: String,
    pub inner: RequestType<RT>,
    pub parent_trace: EncodedSpan,
    pub scheduler_dependency: SchedulerDependencyClass,
    pub active_javascript_class: ActiveJavascriptClass,
    // The worker owns this through cancellation cleanup, even after the caller
    // releases its application-level cache-leader permit.
    pub(crate) v8_capacity_reservation: Option<QueryAnalysisPermit>,
    // Dispatched work retains whole-job admission after subscriber cancellation.
    pub(crate) deployment_job: Option<common::query_analysis_admission::DeploymentAnalysisPermit>,
}

impl<RT: Runtime> Request<RT> {
    pub fn new(client_id: String, inner: RequestType<RT>, parent_trace: EncodedSpan) -> Self {
        Self::new_with_scheduler_dependency(
            client_id,
            inner,
            parent_trace,
            SchedulerDependencyClass::Independent,
        )
    }

    pub fn new_with_scheduler_dependency(
        client_id: String,
        inner: RequestType<RT>,
        parent_trace: EncodedSpan,
        scheduler_dependency: SchedulerDependencyClass,
    ) -> Self {
        Self::new_with_active_javascript_class(
            client_id,
            inner,
            parent_trace,
            scheduler_dependency,
            ActiveJavascriptClass::Protected,
        )
    }

    pub fn new_with_active_javascript_class(
        client_id: String,
        inner: RequestType<RT>,
        parent_trace: EncodedSpan,
        scheduler_dependency: SchedulerDependencyClass,
        active_javascript_class: ActiveJavascriptClass,
    ) -> Self {
        let active_javascript_class = if inner.is_control_plane() {
            ActiveJavascriptClass::ControlPlane
        } else {
            assert_ne!(
                active_javascript_class,
                ActiveJavascriptClass::ControlPlane,
                "only configuration evaluation may use control-plane JavaScript admission"
            );
            active_javascript_class.for_scheduler_dependency(scheduler_dependency)
        };
        let request = Self {
            v8_capacity_reservation: None,
            deployment_job: common::query_analysis_admission::DEPLOYMENT_ANALYSIS_JOB
                .try_with(Clone::clone)
                .ok(),
            client_id,
            inner,
            parent_trace,
            scheduler_dependency,
            active_javascript_class,
        };
        assert!(
            !request.inner.is_control_plane() || !request.scheduler_dependency.unblocks_ancestor(),
            "control-plane isolate requests must not unblock an ancestor"
        );
        if request.active_javascript_class == ActiveJavascriptClass::Degradable {
            let is_independent_root_query = matches!(
                &request.inner,
                RequestType::Udf { request, reactor_depth: 0, .. }
                    if request.udf_type == UdfType::Query
            ) && !request.scheduler_dependency.unblocks_ancestor();
            #[cfg(test)]
            let is_independent_root_query =
                is_independent_root_query || matches!(&request.inner, RequestType::Test { .. });
            assert!(
                is_independent_root_query,
                "only an independent admitted root query can use degradable active JavaScript"
            );
        }
        request
    }

    pub fn module(&self) -> Option<CanonicalizedComponentModulePath> {
        let (function_path, initialization_module) = match &self.inner {
            RequestType::Udf { request, .. } => (
                request.path_and_args.path(),
                request
                    .path_and_args
                    .context_initialization_module(request.udf_type),
            ),
            RequestType::Action { request, .. } => (
                request.params.path_and_args.path(),
                request
                    .params
                    .path_and_args
                    .context_initialization_module(UdfType::Action),
            ),
            RequestType::HttpAction { request, .. } => (request.http_module_path.path(), None),
            RequestType::Analyze { .. }
            | RequestType::EvaluateSchema { .. }
            | RequestType::EvaluateAuthConfig { .. }
            | RequestType::EvaluateAppDefinitions { .. } => return None,
            #[cfg(test)]
            RequestType::Test { context_module, .. } => return context_module.clone(),
        };
        Some(context_cache_key(function_path, initialization_module))
    }

    pub(crate) fn reusable_context_kind(&self) -> Option<ReusableContextKind> {
        match &self.inner {
            RequestType::Udf { request, .. }
                if request.path_and_args.reuse_context(request.udf_type) =>
            {
                Some(ReusableContextKind::DatabaseUdf)
            },
            RequestType::Action { request, .. }
                if request.params.path_and_args.reuse_context(UdfType::Action) =>
            {
                Some(ReusableContextKind::Action)
            },
            RequestType::HttpAction { request, .. }
                if request.http_module_path.reuse_context(UdfType::HttpAction) =>
            {
                Some(ReusableContextKind::HttpAction)
            },
            RequestType::Udf { .. }
            | RequestType::Action { .. }
            | RequestType::HttpAction { .. }
            | RequestType::Analyze { .. }
            | RequestType::EvaluateSchema { .. }
            | RequestType::EvaluateAuthConfig { .. }
            | RequestType::EvaluateAppDefinitions { .. } => None,
            #[cfg(test)]
            RequestType::Test {
                reusable_udf_type, ..
            } => reusable_udf_type.and_then(|udf_type| {
                Some(match udf_type {
                    UdfType::Query | UdfType::Mutation => ReusableContextKind::DatabaseUdf,
                    UdfType::Init => return None,
                    UdfType::Action => ReusableContextKind::Action,
                    UdfType::HttpAction => ReusableContextKind::HttpAction,
                })
            }),
        }
    }

    fn independent_action_key(&self) -> Option<IndependentActionKey> {
        // Descendants must be able to unblock their holders even when a root
        // has filled its function's allowance. Use the resolved component path,
        // not the caller's export alias. HTTP identities use analyzed registered
        // routes, so arbitrary URL suffixes cannot create new allowances.
        if self.scheduler_dependency.unblocks_ancestor() {
            return None;
        }
        let (function, http_route) = match &self.inner {
            RequestType::Action { request, .. } => (
                request.params.path_and_args.path().clone().for_logging(),
                None,
            ),
            RequestType::HttpAction { request, .. } => (
                request.http_module_path.path().clone().for_logging(),
                request.http_route.clone(),
            ),
            RequestType::Udf { .. }
            | RequestType::Analyze { .. }
            | RequestType::EvaluateSchema { .. }
            | RequestType::EvaluateAuthConfig { .. }
            | RequestType::EvaluateAppDefinitions { .. } => return None,
            #[cfg(test)]
            RequestType::Test {
                action_function,
                http_route,
                is_isolate_action,
                ..
            } => {
                if !is_isolate_action {
                    return None;
                }
                (action_function.clone(), http_route.clone())
            },
        };
        Some(IndependentActionKey {
            client_id: self.client_id.clone(),
            function,
            http_route,
        })
    }

    fn scheduling_properties(
        &self,
        control_plane_lane_enabled: bool,
    ) -> RequestSchedulingProperties {
        let (can_block_on_descendant, is_isolate_action) = match &self.inner {
            RequestType::Udf { udf_callback, .. } => (udf_callback.is_some(), false),
            RequestType::Action { .. } | RequestType::HttpAction { .. } => (true, true),
            #[cfg(test)]
            RequestType::Test {
                can_block_on_descendant,
                is_isolate_action,
                ..
            } => (*can_block_on_descendant, *is_isolate_action),
            RequestType::Analyze { .. }
            | RequestType::EvaluateSchema { .. }
            | RequestType::EvaluateAuthConfig { .. }
            | RequestType::EvaluateAppDefinitions { .. } => (false, false),
        };
        RequestSchedulingProperties {
            unblocks_ancestor: self.scheduler_dependency.unblocks_ancestor(),
            can_block_on_descendant,
            is_isolate_action,
            is_control_plane: control_plane_lane_enabled && self.inner.is_control_plane(),
            active_javascript_class: self.active_javascript_class,
        }
    }
}

pub enum RequestType<RT: Runtime> {
    Udf {
        request: UdfRequest<RT>,
        execution_observation: Option<crate::execution_observation::ObservedTask>,
        cancellation: CancellationSignal,
        response: oneshot::Sender<anyhow::Result<(Transaction<RT>, FunctionOutcome)>>,
        queue_timer: Timer<VMHistogram>,
        rng_seed: [u8; 32],
        reactor_depth: usize,
        udf_callback: Option<IsolateClient<RT>>,
        function_started_sender: Option<oneshot::Sender<()>>,
    },
    Action {
        request: ActionRequest<RT>,
        execution_observation: Option<crate::execution_observation::ObservedTask>,
        cancellation: CancellationSignal,
        response: oneshot::Sender<anyhow::Result<ActionOutcome>>,
        queue_timer: Timer<VMHistogram>,
        action_callbacks: Arc<dyn ActionCallbacks>,
        fetch_client: Arc<dyn FetchClient>,
        log_line_sender: mpsc::UnboundedSender<LogLine>,
        function_started_sender: Option<oneshot::Sender<()>>,
        function_execution_start: Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>,
    },
    HttpAction {
        request: HttpActionRequest<RT>,
        response: oneshot::Sender<anyhow::Result<HttpActionOutcome>>,
        queue_timer: Timer<VMHistogram>,
        action_callbacks: Arc<dyn ActionCallbacks>,
        fetch_client: Arc<dyn FetchClient>,
        log_line_sender: mpsc::UnboundedSender<LogLine>,
        http_response_streamer: HttpActionResponseStreamer,
        function_started_sender: Option<oneshot::Sender<()>>,
    },
    Analyze {
        udf_config: UdfConfig,
        modules: Arc<AnalysisModuleSnapshot>,
        to_analyze: CanonicalizedModulePath,
        environment_variables: BTreeMap<EnvVarName, EnvVarValue>,
        cancellation: CancellationSignal,
        // This sender owns shared admission across queueing and execution.
        response: AnalyzeResponseSender,
    },
    EvaluateSchema {
        cancellation: CancellationSignal,
        schema_bundle: ModuleSource,
        source_map: Option<SourceMap>,
        rng_seed: [u8; 32],
        unix_timestamp: UnixTimestamp,
        response: oneshot::Sender<anyhow::Result<DatabaseSchema>>,
    },
    EvaluateAuthConfig {
        cancellation: CancellationSignal,
        auth_config_bundle: ModuleSource,
        source_map: Option<SourceMap>,
        environment_variables: BTreeMap<EnvVarName, EnvVarValue>,
        response: oneshot::Sender<anyhow::Result<AuthConfig>>,
    },
    EvaluateAppDefinitions {
        cancellation: CancellationSignal,
        app_definition: ModuleConfig,
        component_definitions: BTreeMap<ComponentDefinitionPath, ModuleConfig>,
        dependency_graph: BTreeSet<(ComponentDefinitionPath, ComponentDefinitionPath)>,
        user_environment_variables: BTreeMap<EnvVarName, EnvVarValue>,
        system_env_vars: BTreeMap<EnvVarName, EnvVarValue>,
        response: oneshot::Sender<anyhow::Result<EvaluateAppDefinitionsResult>>,
    },
    #[cfg(test)]
    Test {
        id: usize,
        action_function: CanonicalizedComponentFunctionPath,
        http_route: Option<HttpActionRoute>,
        can_block_on_descendant: bool,
        is_isolate_action: bool,
        is_control_plane: bool,
        reusable_udf_type: Option<UdfType>,
        context_module: Option<CanonicalizedComponentModulePath>,
        fail_worker: bool,
        dispatch_observer: Option<mpsc::UnboundedSender<usize>>,
        started: mpsc::UnboundedSender<usize>,
        completion: oneshot::Receiver<()>,
        response: oneshot::Sender<anyhow::Result<()>>,
    },
}

impl<RT: Runtime> RequestType<RT> {
    fn is_control_plane(&self) -> bool {
        match self {
            Self::Analyze { .. }
            | Self::EvaluateSchema { .. }
            | Self::EvaluateAuthConfig { .. }
            | Self::EvaluateAppDefinitions { .. } => true,
            Self::Udf { .. } | Self::Action { .. } | Self::HttpAction { .. } => false,
            #[cfg(test)]
            Self::Test {
                is_control_plane, ..
            } => *is_control_plane,
        }
    }

    pub(crate) fn control_plane_kind(&self) -> Option<&'static str> {
        match self {
            Self::Analyze { .. } => Some("analyze"),
            Self::EvaluateSchema { .. } => Some("evaluate_schema"),
            Self::EvaluateAuthConfig { .. } => Some("evaluate_auth_config"),
            Self::EvaluateAppDefinitions { .. } => Some("evaluate_app_definitions"),
            Self::Udf { .. } | Self::Action { .. } | Self::HttpAction { .. } => None,
            #[cfg(test)]
            Self::Test { .. } => None,
        }
    }
}

#[allow(async_fn_in_trait)]
pub trait UdfCallback<RT: Runtime> {
    /// Execute a subfunction in a new V8 context.
    /// This can either be in the same isolate (RunUdf), or another one
    /// (IsolateClient).
    async fn execute_nested_udf(
        self,
        client_id: String,
        udf_request: UdfRequest<RT>,
        rng_seed: [u8; 32],
        reactor_depth: usize,
    ) -> anyhow::Result<(Transaction<RT>, NestedUdfOutcome)>;
}

impl<RT: Runtime, T, U> UdfCallback<RT> for Either<T, U>
where
    T: UdfCallback<RT>,
    U: UdfCallback<RT>,
{
    async fn execute_nested_udf(
        self,
        client_id: String,
        udf_request: UdfRequest<RT>,
        rng_seed: [u8; 32],
        reactor_depth: usize,
    ) -> anyhow::Result<(Transaction<RT>, NestedUdfOutcome)> {
        match self {
            Either::Left(l) => {
                l.execute_nested_udf(client_id, udf_request, rng_seed, reactor_depth)
                    .await
            },
            Either::Right(r) => {
                r.execute_nested_udf(client_id, udf_request, rng_seed, reactor_depth)
                    .await
            },
        }
    }
}

impl<RT: Runtime> Request<RT> {
    fn expire(self, error: ExpiredInQueue) {
        let error = anyhow::anyhow!(error).context(rejected_before_execution_error(
            RejectedBeforeExecutionReason::ExpiredInQueue,
        ));
        self.send_error(error);
    }

    fn reject(self, reason: RejectedBeforeExecutionReason) {
        let error = rejected_before_execution_error(reason).into();
        self.send_error(error);
    }

    fn send_error(self, error: anyhow::Error) {
        match self.inner {
            RequestType::Udf { response, .. } => {
                let _ = response.send(Err(error));
            },
            RequestType::Action { response, .. } => {
                let _ = response.send(Err(error));
            },
            RequestType::HttpAction { response, .. } => {
                let _ = response.send(Err(error));
            },
            RequestType::Analyze { response, .. } => {
                response.send(Err(error));
            },
            RequestType::EvaluateSchema { response, .. } => {
                let _ = response.send(Err(error));
            },
            RequestType::EvaluateAuthConfig { response, .. } => {
                let _ = response.send(Err(error));
            },
            RequestType::EvaluateAppDefinitions { response, .. } => {
                let _ = response.send(Err(error));
            },
            #[cfg(test)]
            RequestType::Test { response, .. } => {
                let _ = response.send(Err(error));
            },
        }
    }

    fn is_response_closed(&self) -> bool {
        match &self.inner {
            RequestType::Udf { response, .. } => response.is_closed(),
            RequestType::Action { response, .. } => response.is_closed(),
            RequestType::HttpAction { response, .. } => response.is_closed(),
            RequestType::Analyze { response, .. } => response.is_closed(),
            RequestType::EvaluateSchema { response, .. } => response.is_closed(),
            RequestType::EvaluateAuthConfig { response, .. } => response.is_closed(),
            RequestType::EvaluateAppDefinitions { response, .. } => response.is_closed(),
            #[cfg(test)]
            RequestType::Test { response, .. } => response.is_closed(),
        }
    }

    async fn response_closed(&mut self) {
        match &mut self.inner {
            RequestType::Udf { response, .. } => response.closed().await,
            RequestType::Action { response, .. } => response.closed().await,
            RequestType::HttpAction { response, .. } => response.closed().await,
            RequestType::Analyze { response, .. } => response.closed().await,
            RequestType::EvaluateSchema { response, .. } => response.closed().await,
            RequestType::EvaluateAuthConfig { response, .. } => response.closed().await,
            RequestType::EvaluateAppDefinitions { response, .. } => response.closed().await,
            #[cfg(test)]
            RequestType::Test { response, .. } => response.closed().await,
        }
    }
}

impl<RT: Runtime> Clone for IsolateClient<RT> {
    fn clone(&self) -> Self {
        Self {
            rt: self.rt.clone(),
            handles: self.handles.clone(),
            scheduler: self.scheduler.clone(),
            sender: self.sender.clone(),
            internal_sender: self.internal_sender.clone(),
            pool_name: self.pool_name,
            active_workers: self.active_workers.clone(),
            max_workers: self.max_workers,
            control_plane_lane_enabled: self.control_plane_lane_enabled,
            v8_query_analysis_admission: self.v8_query_analysis_admission.clone(),
        }
    }
}

pub fn initialize_v8() {
    ensure_utc().expect("Failed to setup timezone");
    static V8_INIT: Once = Once::new();
    V8_INIT.call_once(|| {
        // `icudtl` is ICU 77 data with current IANA tzdata, 16-byte aligned as
        // V8 requires. Its major/minor version must match V8's ICU major.
        assert!(v8::icu::set_common_data_77(icudtl::ICU_DATA).is_ok());

        // Calls into `v8::platform::v8__Platform__NewUnprotectedDefaultPlatform`
        // Can configure with...
        // - thread_pool_size (default: zero): number of worker threads for background
        //   jobs, picks a reasonable default based on number of cores if set to zero
        // - idle_task_support (default: false): platform will except idle tasks and
        //   will rely on embedder calling `v8::platform::RunIdleTasks`. Idle tasks are
        //   low-priority tasks that are run with a deadline indicating how long the
        //   scheduler expects to be idle (e.g. unused remainder of a frame budget)
        // - in_process_stack_dumping (default: false)
        // - tracing_controller (default: null): if null, the platform creates a
        //   `v8::platform::TracingController` instance and uses it
        // Why "unprotected"? The "protected" default platform utilizes Memory
        // Protection Keys (PKU), which requires that all threads utilizing V8 are
        // descendents of the thread that initialized V8. Unfortunately, this is
        // not compatible with how Rust tests run and additionally, the version of V8
        // used at the time of this comment has a bug with PKU on certain Intel CPUs.
        // See https://github.com/denoland/rusty_v8/issues/1381
        let platform = v8::new_unprotected_default_platform(*V8_THREADS, false).make_shared();

        // Calls into `v8::V8::InitializePlatform`, sets global platform.
        V8::initialize_platform(platform);

        // TODO: Figure out what V8 uses entropy for and set it here.
        // V8::set_entropy_source(...);

        // Set V8 command line flags.
        // https://github.com/v8/v8/blob/master/src/flags/flag-definitions.h
        let mut argv = vec![
            "".to_owned(), // first arg is ignored
            // See https://github.com/denoland/deno/issues/2544
            "--no-wasm-async-compilation".to_string(),
            // Disable `eval` or `new Function()`.
            "--disallow-code-generation-from-strings".to_string(),
            // We ensure 4MiB of stack space on all of our threads, so
            // tell V8 it can use up to 2MiB of stack space itself. The
            // default is 1MiB. Note that the flag is in KiB (https://github.com/v8/v8/blob/master/src/flags/flag-definitions.h#L1594).
            "--stack-size=2048".to_string(),
            "--js-base-64".to_string(),
            // Planned to be phased out
            "--no-experimental-wasm-legacy-eh".to_string(),
        ];
        if let Ok(flags) = env::var("ISOLATE_V8_FLAGS") {
            argv.extend(
                flags
                    .split(" ")
                    .filter(|s| !s.is_empty())
                    .map(|s| s.to_owned()),
            );
            tracing::info!("Final V8 flags: {:?}", argv);
        }
        // v8 returns the args that were misunderstood
        let misunderstood = V8::set_flags_from_command_line(argv);
        assert_eq!(misunderstood, vec![""]);

        // Calls into `v8::V8::Initialize`
        V8::initialize();

        crate::udf_runtime::initialize();
    });
}

/// The V8 code all expects to run on a single thread, which makes it ineligible
/// for Tokio's scheduler, which wants the ability to move work across scheduler
/// threads. Instead, we'll manage our V8 threads ourselves.
///
/// [`IsolateClient`] is the "client" entry point to our V8 threads.
pub struct IsolateClient<RT: Runtime> {
    rt: RT,
    handles: Arc<Mutex<Vec<IsolateWorkerHandle>>>,
    scheduler: Arc<Mutex<Option<Box<dyn SpawnHandle>>>>,
    sender: SchedulerQueueSender<RT, Request<RT>>,
    internal_sender: mpsc::UnboundedSender<Request<RT>>,
    pool_name: &'static str,
    /// Shared with the scheduler. Tracks the total number of in-progress
    /// workers across all clients.
    active_workers: Arc<AtomicUsize>,
    max_workers: usize,
    control_plane_lane_enabled: bool,
    v8_query_analysis_admission: Option<QueryAnalysisAdmission>,
}

impl<RT: Runtime> IsolateClient<RT> {
    pub fn preflight_context_cache_capacity(max_isolate_workers: usize) -> anyhow::Result<usize> {
        // Parse the optional policy at startup instead of failing the scheduler
        // only when its first reusable miss arrives.
        let _ = *common::knobs::ISOLATE_CONTEXT_CACHE_CAPACITY_PLACEMENT;
        anyhow::ensure!(
            max_isolate_workers > 0,
            "MAX_ISOLATE_WORKERS must be greater than zero"
        );
        context_cache_capacity(
            max_isolate_workers,
            *MAX_REUSABLE_CONTEXTS_PER_ISOLATE,
            *ISOLATE_CONTEXT_CACHE_MAX_RESIDENTS,
        )
    }

    pub fn new<W: IsolateWorker<RT>>(
        rt: RT,
        max_percent_per_client: usize,
        max_isolate_workers: usize,
        isolate_worker: W,
    ) -> anyhow::Result<Self> {
        #[cfg(feature = "static-hermes-wasmtime-gate")]
        {
            crate::environment::udf::static_hermes_wasmtime_gate::initialize_route_configuration()?;
        }
        let configured_context_cache_capacity =
            Self::preflight_context_cache_capacity(max_isolate_workers)?;
        anyhow::ensure!(
            *ISOLATE_QUEUE_SIZE > 0,
            "ISOLATE_QUEUE_SIZE must be greater than zero"
        );
        anyhow::ensure!(
            *ISOLATE_DEPENDENCY_WORKER_RESERVE < max_isolate_workers,
            "ISOLATE_DEPENDENCY_WORKER_RESERVE must be smaller than MAX_ISOLATE_WORKERS"
        );
        anyhow::ensure!(
            (*ISOLATE_QUEUE_SIZE)
                .checked_add(*ISOLATE_DEPENDENCY_WORKER_RESERVE)
                .is_some(),
            "ISOLATE_QUEUE_SIZE plus ISOLATE_DEPENDENCY_WORKER_RESERVE must not overflow"
        );
        let base_worker_capacity = max_isolate_workers - *ISOLATE_DEPENDENCY_WORKER_RESERVE;
        let max_independent_actions = if *MAX_ISOLATE_ACTION_WORKERS == 0 {
            base_worker_capacity
        } else {
            *MAX_ISOLATE_ACTION_WORKERS
        };
        anyhow::ensure!(
            max_independent_actions <= base_worker_capacity,
            "MAX_ISOLATE_ACTION_WORKERS must not exceed shared base isolate worker capacity"
        );
        let max_independent_actions_per_function = if *MAX_ISOLATE_ACTION_WORKERS_PER_FUNCTION == 0
        {
            max_independent_actions
        } else {
            *MAX_ISOLATE_ACTION_WORKERS_PER_FUNCTION
        };
        anyhow::ensure!(
            max_independent_actions_per_function <= max_independent_actions,
            "MAX_ISOLATE_ACTION_WORKERS_PER_FUNCTION must not exceed MAX_ISOLATE_ACTION_WORKERS"
        );
        let mut queue_config = IsolateQueueConfig::new(
            *ISOLATE_QUEUE_DELAY_TARGET_MILLIS,
            *ISOLATE_QUEUE_DELAY_INTERVAL_MILLIS,
            *ISOLATE_QUEUE_DELAY_SHED_THRESHOLD_MILLIS,
            *ISOLATE_QUEUE_HARD_MAX_AGE_MILLIS,
            *ISOLATE_CONTROL_PLANE_HARD_MAX_AGE_MILLIS,
            *ISOLATE_CONTROL_PLANE_QUEUE_CAPACITY,
        )?;
        let control_plane_lane_enabled = *ISOLATE_CONTROL_PLANE_LANE_ENABLED;
        // Resolve latent configuration before spawning the scheduler: a parse
        // failure must fail startup, not leave a running client without a worker owner.
        let configured_control_plane_worker_reserve =
            *common::knobs::ISOLATE_CONTROL_PLANE_WORKER_RESERVE;
        let control_plane_worker_reserve = if control_plane_lane_enabled {
            configured_control_plane_worker_reserve.min(base_worker_capacity.saturating_sub(1))
        } else {
            0
        };
        validate_control_plane_lane_config(
            control_plane_lane_enabled,
            *ISOLATE_CONTROL_PLANE_QUEUE_CAPACITY,
            *ISOLATE_CONTROL_PLANE_HARD_MAX_AGE_MILLIS,
            *ISOLATE_QUEUE_SIZE,
            *ISOLATE_QUEUE_HARD_MAX_AGE_MILLIS,
            *ISOLATE_QUEUE_DELAY_CONTROL_ENABLED,
            *ANALYZE_CONCURRENCY,
        )?;
        if control_plane_lane_enabled {
            queue_config.control_plane_reserved_capacity = *ISOLATE_CONTROL_PLANE_QUEUE_CAPACITY;
        }
        let delay_control_config = (*ISOLATE_QUEUE_DELAY_CONTROL_ENABLED).then_some(queue_config);
        let heap_per_worker = ISOLATE_MAX_USER_HEAP_SIZE
            .checked_add(*ISOLATE_MAX_HEAP_EXTRA_SIZE)
            .context("isolate heap capacity overflow")?;
        let heap_pool = heap_per_worker
            .checked_mul(max_isolate_workers)
            .context("isolate heap pool capacity overflow")?;
        let array_buffer_pool = ISOLATE_MAX_ARRAY_BUFFER_TOTAL_SIZE
            .checked_mul(max_isolate_workers)
            .context("isolate ArrayBuffer pool capacity overflow")?;
        let isolate_config = isolate_worker.config();
        let context_cache_capacity = isolate_config.context_cache_budget.capacity();
        anyhow::ensure!(
            context_cache_capacity <= configured_context_cache_capacity,
            "isolate worker context cache budget must not exceed the configured capacity of \
             {configured_context_cache_capacity}"
        );
        let pool_name = isolate_config.name;
        metrics::initialize_capacity_counters(pool_name);
        metrics::initialize_control_plane_request_metrics(pool_name);
        metrics::log_control_plane_lane_enabled(pool_name, control_plane_lane_enabled);
        metrics::log_context_cache_capacity(
            pool_name,
            *MAX_REUSABLE_CONTEXTS_PER_ISOLATE,
            context_cache_capacity,
        );
        metrics::log_context_cache_owned(pool_name, 0);
        metrics::log_isolate_memory_capacity(
            pool_name,
            heap_per_worker,
            heap_pool,
            *ISOLATE_MAX_ARRAY_BUFFER_TOTAL_SIZE,
            array_buffer_pool,
        );

        initialize_v8();
        // NB: We don't call V8::Dispose or V8::ShutdownPlatform since we just assume a
        // single V8 instance per process and don't need to clean up its
        // resources.
        let (sender, receiver) = new_scheduler_queue::<_, Request<_>>(
            rt.clone(),
            pool_name,
            *ISOLATE_QUEUE_SIZE,
            *ISOLATE_DEPENDENCY_WORKER_RESERVE,
            delay_control_config,
        );
        let (internal_sender, internal_receiver) = mpsc::unbounded_channel();
        let handles = Arc::new(Mutex::new(Vec::new()));
        let handles_clone = handles.clone();
        let active_workers = Arc::new(AtomicUsize::new(0));
        let _active_workers = active_workers.clone();
        let rt_clone = rt.clone();
        #[cfg(feature = "static-hermes-wasmtime-gate")]
        crate::environment::udf::static_hermes_wasmtime_gate::initialize_memory_pressure_sampler(
            rt.clone(),
        )?;
        let v8_query_analysis_admission = common::knobs::ISOLATE_DEGRADABLE_QUERY_ANALYSIS_CAPACITY
            .map(QueryAnalysisAdmission::new);
        if let Some(admission) = &v8_query_analysis_admission {
            metrics::log_scheduler_capacity(
                pool_name,
                "degradable_query_analysis",
                admission.capacity(),
            );
        }
        let scheduler = rt.spawn("shared_isolate_scheduler", async move {
            // The scheduler thread selects a queued request and an available
            // worker, then sends the request to that worker.
            let scheduler = SharedIsolateScheduler::new(
                rt_clone,
                isolate_worker,
                max_isolate_workers,
                base_worker_capacity,
                max_independent_actions,
                max_independent_actions_per_function,
                handles_clone,
                max_percent_per_client,
                _active_workers,
                control_plane_lane_enabled,
                control_plane_worker_reserve,
            );
            scheduler.run(receiver, internal_receiver).await
        });
        Ok(Self {
            rt,
            sender,
            internal_sender,
            pool_name,
            scheduler: Arc::new(Mutex::new(Some(scheduler))),
            handles,
            active_workers,
            max_workers: max_isolate_workers,
            control_plane_lane_enabled,
            v8_query_analysis_admission,
        })
    }

    /// Returns the total number of isolate workers currently servicing a
    /// request across all clients.
    pub fn active_workers(&self) -> usize {
        self.active_workers.load(Ordering::Relaxed)
    }

    /// Returns the maximum number of isolate workers this client's scheduler
    /// is permitted to create.
    pub fn max_workers(&self) -> usize {
        self.max_workers
    }

    pub fn aggregate_heap_stats(&self) -> IsolateHeapStats {
        let mut total = IsolateHeapStats::default();
        for handle in self.handles.lock().iter() {
            total += handle.heap_stats.get();
        }
        total
    }

    #[fastrace::trace]
    #[cfg(feature = "static-hermes-wasmtime-gate")]
    pub fn resolve_static_hermes_wasmtime_route(
        udf_type: UdfType,
        path_and_args: &ValidatedPathAndArgs,
    ) -> anyhow::Result<Option<StaticHermesWasmtimeRouteHandle>> {
        crate::environment::udf::static_hermes_wasmtime_gate::resolve_route(udf_type, path_and_args)
    }

    #[fastrace::trace]
    #[cfg(feature = "static-hermes-wasmtime-gate")]
    pub async fn select_static_hermes_wasmtime_route_for_invocation(
        route: StaticHermesWasmtimeRouteHandle,
        udf_type: UdfType,
        path_and_args: &ValidatedPathAndArgs,
        transaction: &mut Transaction<RT>,
    ) -> anyhow::Result<Option<StaticHermesWasmtimeRouteHandle>> {
        crate::environment::udf::static_hermes_wasmtime_gate::select_route_for_invocation(
            route,
            udf_type,
            path_and_args,
            transaction,
        )
        .await
    }

    #[fastrace::trace]
    #[cfg(feature = "static-hermes-wasmtime-gate")]
    pub fn resolve_static_hermes_wasmtime_shadow_route(
        udf_type: UdfType,
        path_and_args: &ValidatedPathAndArgs,
    ) -> anyhow::Result<Option<StaticHermesWasmtimeRouteHandle>> {
        crate::environment::udf::static_hermes_wasmtime_gate::resolve_shadow_route(
            udf_type,
            path_and_args,
        )
    }

    #[cfg(feature = "static-hermes-wasmtime-gate")]
    pub fn active_static_hermes_query_shadow_registry(
    ) -> anyhow::Result<Option<crate::StaticHermesQueryShadowRegistry>> {
        crate::environment::udf::static_hermes_wasmtime_gate::active_query_shadow_registry()
    }

    #[cfg(feature = "static-hermes-wasmtime-gate")]
    pub fn static_hermes_generated_memory_statistics(
        udf_type: UdfType,
    ) -> anyhow::Result<Option<crate::StaticHermesGeneratedMemoryStatistics>> {
        crate::environment::udf::static_hermes_wasmtime_gate::generated_memory_statistics(udf_type)
    }

    #[cfg(feature = "static-hermes-wasmtime-gate")]
    pub fn static_hermes_memory_inspection(
        udf_type: UdfType,
        after_route: Option<&str>,
        limit: usize,
    ) -> anyhow::Result<crate::StaticHermesMemoryInspection> {
        crate::environment::udf::static_hermes_wasmtime_gate::generated_memory_inspection(
            udf_type,
            after_route,
            limit,
        )
    }

    #[cfg(feature = "static-hermes-wasmtime-gate")]
    pub async fn prepare_static_hermes_wasmtime_invocation(
        route: StaticHermesWasmtimeRouteHandle,
        udf_type: UdfType,
        path_and_args: ValidatedPathAndArgs,
        transaction: Transaction<RT>,
        mode: crate::StaticHermesWasmtimePreparationMode,
    ) -> anyhow::Result<PreparedStaticHermesWasmtimeInvocation<RT>> {
        use crate::environment::udf::static_hermes_wasmtime_gate;

        crate::environment::udf::static_hermes_wasmtime_gate::prepare_routed_invocation(
            route,
            udf_type,
            path_and_args,
            transaction,
            mode,
        )
        .await
        // No handler owns this transaction yet. A failed preparation drops it;
        // only classified engine failures may authorize ordinary V8 recovery.
        .map_err(static_hermes_wasmtime_gate::allow_disposed_wasm_primary_fallback)
    }

    #[fastrace::trace]
    #[cfg(feature = "static-hermes-wasmtime-gate")]
    pub async fn execute_static_hermes_wasmtime_gate(
        &self,
        prepared: PreparedStaticHermesWasmtimeInvocation<RT>,
        client_id: String,
        udf_type: UdfType,
        journal: QueryJournal,
        context: ExecutionContext,
        environment_data: EnvironmentData<RT>,
        rng_seed: [u8; 32],
        unix_timestamp: UnixTimestamp,
        function_started_sender: Option<oneshot::Sender<()>>,
        capture_handler_reads: bool,
        shadow_work_guard: Option<Arc<OwnedSemaphorePermit>>,
        trace_host_operations: bool,
        scheduler_dependency: SchedulerDependencyClass,
        active_javascript_class: ActiveJavascriptClass,
    ) -> anyhow::Result<(Transaction<RT>, FunctionOutcome)> {
        assert_ne!(active_javascript_class, ActiveJavascriptClass::ControlPlane);
        // A detached verifier has no ancestor to unblock. Primary requests must
        // preserve the cache's query class and runtime-derived dependency ownership.
        let active_javascript_class = if shadow_work_guard.is_some() {
            ActiveJavascriptClass::Protected
        } else {
            active_javascript_class.for_scheduler_dependency(scheduler_dependency)
        };
        assert!(
            active_javascript_class != ActiveJavascriptClass::Degradable
                || udf_type == UdfType::Query,
            "only an admitted root query can use degradable Wasm admission"
        );
        let (tx, rx) = oneshot::channel();
        let cancellation = CancellationSignal::new();
        let caller_cancellation = cancellation.clone();
        let rt = self.rt.clone();
        let nested_udf_callback = self.clone();
        let execution_observation = crate::execution_observation::current()
            .map(|observer| observer.task(crate::execution_observation::TaskKind::Runtime));
        self.rt
            .spawn_background("static_hermes_wasmtime_gate", async move {
                let result = crate::execution_observation::observe(
                    crate::environment::udf::static_hermes_wasmtime_gate::run_prepared_routed(
                        rt,
                        prepared,
                        nested_udf_callback,
                        client_id,
                        0,
                        udf_type,
                        journal,
                        context,
                        environment_data,
                        rng_seed,
                        unix_timestamp,
                        cancellation,
                        function_started_sender,
                        capture_handler_reads,
                        shadow_work_guard,
                        trace_host_operations,
                        active_javascript_class,
                    ),
                    execution_observation,
                )
                .await;
                let _ = tx.send(result);
            });

        let response = pin!(Self::receive_response(rx));
        // Match execute_udf's publication-before-receiver-drop ordering.
        let cancel_on_drop = CancelExecutionOnDrop(Some(caller_cancellation));
        let response = response.await;
        cancel_on_drop.disarm();
        response?
    }

    #[fastrace::trace]
    pub async fn execute_udf(
        &self,
        udf_type: UdfType,
        path_and_args: ValidatedPathAndArgs,
        transaction: Transaction<RT>,
        journal: QueryJournal,
        context: ExecutionContext,
        environment_data: EnvironmentData<RT>,
        rng_seed: [u8; 32],
        unix_timestamp: UnixTimestamp,
        reactor_depth: usize,
        instance_name: String,
        function_started_sender: Option<oneshot::Sender<()>>,
        subfunctions_in_same_isolate: bool,
        trace_host_operations: bool,
        #[cfg(feature = "static-hermes-wasmtime-gate")] shadow_work_guard: Option<
            Arc<OwnedSemaphorePermit>,
        >,
        scheduler_dependency: SchedulerDependencyClass,
        active_javascript_class: ActiveJavascriptClass,
    ) -> anyhow::Result<(Transaction<RT>, FunctionOutcome)> {
        let (tx, rx) = oneshot::channel();
        let cancellation = CancellationSignal::new();
        let caller_cancellation = cancellation.clone();
        let request = RequestType::Udf {
            execution_observation: crate::execution_observation::current()
                .map(|observer| observer.task(crate::execution_observation::TaskKind::Runtime)),
            request: UdfRequest {
                path_and_args,
                udf_type,
                transaction,
                unix_timestamp,
                journal,
                context,
                environment_data,
                file_downloads: FileDownloads::default(),
                trace_host_operations,
                capture_handler_reads: trace_host_operations,
                #[cfg(feature = "static-hermes-wasmtime-gate")]
                shadow_work_guard,
            },
            cancellation,
            response: tx,
            queue_timer: queue_timer(),
            rng_seed,
            reactor_depth,
            function_started_sender,
            udf_callback: if subfunctions_in_same_isolate {
                None
            } else {
                Some(self.clone())
            },
        };
        self.send_request(Request::new_with_active_javascript_class(
            instance_name,
            request,
            EncodedSpan::from_parent(),
            scheduler_dependency,
            active_javascript_class,
        ))?;
        let response = pin!(Self::receive_response(rx));
        // Declare this guard after the pinned response future so cancellation is
        // published before dropping the receiver when this task is dropped.
        let cancel_on_drop = CancelExecutionOnDrop(Some(caller_cancellation));
        let response = response.await;
        cancel_on_drop.disarm();
        let (tx, outcome) = response??;

        Ok((tx, outcome))
    }

    #[fastrace::trace]
    pub async fn execute_action(
        &self,
        path_and_args: ValidatedPathAndArgs,
        return_validation: ActionReturnValidation,
        transaction: Transaction<RT>,
        action_callbacks: Arc<dyn ActionCallbacks>,
        fetch_client: Arc<dyn FetchClient>,
        log_line_sender: mpsc::UnboundedSender<LogLine>,
        context: ExecutionContext,
        environment_data: EnvironmentData<RT>,
        instance_name: String,
        function_started_sender: Option<oneshot::Sender<()>>,
        function_execution_start: Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>,
        scheduler_dependency: SchedulerDependencyClass,
    ) -> anyhow::Result<ActionOutcome> {
        let (tx, rx) = oneshot::channel();
        let cancellation = CancellationSignal::new();
        let caller_cancellation = cancellation.clone();
        let request = RequestType::Action {
            execution_observation: crate::execution_observation::current()
                .map(|observer| observer.task(crate::execution_observation::TaskKind::Runtime)),
            request: ActionRequest {
                params: ActionRequestParams { path_and_args },
                return_validation,
                identity: transaction.identity().clone(),
                transaction,
                context,
                environment_data,
            },
            cancellation,
            response: tx,
            queue_timer: queue_timer(),
            action_callbacks,
            fetch_client,
            log_line_sender,
            function_started_sender,
            function_execution_start,
        };
        self.send_request(Request::new_with_scheduler_dependency(
            instance_name,
            request,
            EncodedSpan::from_parent(),
            scheduler_dependency,
        ))?;
        let response = pin!(Self::receive_response(rx));
        // Publish cancellation before dropping the receiver when the caller
        // abandons the action. This also prevents a completed action from
        // publishing its context after its result became unobservable.
        let cancel_on_drop = CancelExecutionOnDrop(Some(caller_cancellation));
        let response = response.await;
        cancel_on_drop.disarm();
        match response? {
            Ok(outcome) => Ok(outcome),
            Err(e) => Err(recapture_stacktrace(e).await),
        }
    }

    /// Execute an HTTP action.
    /// HTTP actions can run other UDFs, so they take in a ActionCallbacks from
    /// the application layer. This creates a transient reference cycle.
    #[fastrace::trace]
    pub async fn execute_http_action(
        &self,
        http_module_path: ValidatedHttpPath,
        routed_path: RoutedHttpPath,
        http_route: Option<HttpActionRoute>,
        http_request: udf::HttpActionRequest,
        identity: Identity,
        action_callbacks: Arc<dyn ActionCallbacks>,
        fetch_client: Arc<dyn FetchClient>,
        log_line_sender: mpsc::UnboundedSender<LogLine>,
        http_response_streamer: HttpActionResponseStreamer,
        transaction: Transaction<RT>,
        context: ExecutionContext,
        environment_data: EnvironmentData<RT>,
        instance_name: String,
        function_started_sender: Option<oneshot::Sender<()>>,
    ) -> anyhow::Result<HttpActionOutcome> {
        let (tx, rx) = oneshot::channel();
        let request = RequestType::HttpAction {
            request: HttpActionRequest {
                http_module_path,
                routed_path,
                http_route,
                http_request,
                identity,
                transaction,
                context,
                environment_data,
            },
            response: tx,
            queue_timer: queue_timer(),
            action_callbacks,
            fetch_client,
            log_line_sender,
            http_response_streamer,
            function_started_sender,
        };
        self.send_request(Request::new(
            instance_name,
            request,
            EncodedSpan::from_parent(),
        ))?;
        match Self::receive_response(rx).await? {
            Ok(outcome) => Ok(outcome),
            Err(e) => Err(recapture_stacktrace(e).await),
        }
    }

    /// Analyze a set of user-defined modules.
    #[fastrace::trace]
    pub async fn analyze(
        &self,
        udf_config: UdfConfig,
        modules: BTreeMap<CanonicalizedModulePath, ModuleConfig>,
        environment_variables: BTreeMap<EnvVarName, EnvVarValue>,
        instance_name: String,
        query_analysis_admission: Option<QueryAnalysisAdmission>,
    ) -> anyhow::Result<Result<BTreeMap<CanonicalizedModulePath, AnalyzedModule>, JsError>> {
        anyhow::ensure!(
            modules
                .values()
                .all(|m| m.environment == ModuleEnvironment::Isolate),
            "Can only analyze Isolate modules"
        );
        if query_analysis_admission.is_some() {
            metrics::initialize_analysis_reservation_metrics();
        }
        let to_analyze: Vec<_> = modules
            .keys()
            .filter(|path| !path.is_deps())
            .cloned()
            .collect();
        let modules = Arc::new(AnalysisModuleSnapshot::from(
            modules
                .into_iter()
                .map(|(path, module_config)| {
                    (
                        path,
                        Arc::new(V8ModuleSource::new(FullModuleSource {
                            source: module_config.source,
                            source_map: module_config.source_map,
                        })),
                    )
                })
                .collect::<BTreeMap<_, _>>(),
        ));
        let mut stream = pin!(stream::iter(to_analyze)
            .map(|to_analyze| async {
                let mut backoff = Backoff::new(Duration::from_millis(500), Duration::from_secs(2));
                let mut attempt = 1;
                const MAX_ATTEMPTS: u32 = 3;
                loop {
                    let response = {
                        let capacity_reservation =
                            if let Some(admission) = &query_analysis_admission {
                                let timer = metrics::analysis_capacity_wait_timer();
                                let permit = admission.acquire_analysis().await;
                                drop(timer);
                                Some(AnalysisCapacityReservation::new(permit))
                            } else {
                                None
                            };
                        let v8_capacity_reservation = match &self.v8_query_analysis_admission {
                            Some(admission) => {
                                let timer =
                                    Timer::new(&metrics::ISOLATE_ANALYSIS_V8_CAPACITY_WAIT_SECONDS);
                                let permit = admission.acquire_analysis().await;
                                drop(timer);
                                Some(permit)
                            },
                            None => None,
                        };
                        let (tx, rx) = oneshot::channel();
                        let cancellation = CancellationSignal::new();
                        let caller_cancellation = cancellation.clone();
                        metrics::ISOLATE_ANALYSIS_ATTEMPTS_TOTAL
                            .with_label_values(&[if attempt == 1 { "initial" } else { "retry" }])
                            .inc();
                        let request = RequestType::Analyze {
                            modules: modules.clone(),
                            to_analyze: to_analyze.clone(),
                            // Transfer admission to the queued request. The response
                            // returns it only after this attempt has stopped running.
                            response: AnalyzeResponseSender::new(tx, capacity_reservation),
                            udf_config: udf_config.clone(),
                            environment_variables: environment_variables.clone(),
                            cancellation,
                        };
                        let mut request = Request::new(
                            instance_name.clone(),
                            request,
                            EncodedSpan::from_parent(),
                        );
                        request.v8_capacity_reservation = v8_capacity_reservation;
                        self.send_request(request)?;
                        let response = pin!(Self::receive_response(rx));
                        // Publish cancellation before receiver closure can wake
                        // the scheduler or race with worker response delivery.
                        let cancel_on_drop = CancelExecutionOnDrop(Some(caller_cancellation));
                        let result = response.await;
                        cancel_on_drop.disarm();
                        result?.into_result()
                    };
                    match response {
                        Ok(outcome) => return Ok((to_analyze, outcome)),
                        Err(e)
                            if attempt < MAX_ATTEMPTS
                                && (e.is_rejected_before_execution() || e.is_overloaded()) =>
                        {
                            tracing::warn!("Retrying analyze after system error: {e:?}");
                            let wait = backoff.fail(&mut self.rt.rng());
                            self.rt.wait(wait).await;
                            attempt += 1;
                            continue;
                        },
                        Err(e) => return Err(recapture_stacktrace(e).await),
                    }
                }
            })
            .buffer_unordered(*ANALYZE_CONCURRENCY));
        let mut analyzed_modules = BTreeMap::new();
        while let Some((path, r)) = stream.try_next().await? {
            match r {
                Ok(analyzed_module) => analyzed_modules.insert(path, analyzed_module),
                Err(r) => return Ok(Err(r)),
            };
        }
        Ok(Ok(analyzed_modules))
    }

    #[fastrace::trace]
    pub async fn evaluate_app_definitions(
        &self,
        app_definition: ModuleConfig,
        component_definitions: BTreeMap<ComponentDefinitionPath, ModuleConfig>,
        dependency_graph: BTreeSet<(ComponentDefinitionPath, ComponentDefinitionPath)>,
        user_environment_variables: BTreeMap<EnvVarName, EnvVarValue>,
        system_env_vars: BTreeMap<EnvVarName, EnvVarValue>,
        instance_name: String,
    ) -> anyhow::Result<EvaluateAppDefinitionsResult> {
        anyhow::ensure!(
            app_definition.environment == ModuleEnvironment::Isolate,
            "Can only evaluate Isolate modules"
        );
        anyhow::ensure!(
            component_definitions
                .values()
                .all(|m| m.environment == ModuleEnvironment::Isolate),
            "Can only evaluate Isolate modules"
        );
        let mut backoff = Backoff::new(Duration::from_millis(500), Duration::from_secs(2));
        let mut attempt = 1;
        const MAX_ATTEMPTS: u32 = 3;
        loop {
            let (tx, rx) = oneshot::channel();
            let cancellation = CancellationSignal::new();
            let caller_cancellation = cancellation.clone();
            let request = RequestType::EvaluateAppDefinitions {
                cancellation,
                app_definition: app_definition.clone(),
                component_definitions: component_definitions.clone(),
                dependency_graph: dependency_graph.clone(),
                user_environment_variables: user_environment_variables.clone(),
                system_env_vars: system_env_vars.clone(),
                response: tx,
            };
            self.send_request(Request::new(
                instance_name.clone(),
                request,
                EncodedSpan::from_parent(),
            ))?;
            let response = pin!(Self::receive_response(rx));
            // Interrupt this execution before closing its response channel. The
            // worker retains the job lease through V8 environment cleanup.
            let cancel_on_drop = CancelExecutionOnDrop(Some(caller_cancellation));
            let result = response.await;
            cancel_on_drop.disarm();
            match result? {
                Ok(outcome) => return Ok(outcome),
                Err(e)
                    if attempt < MAX_ATTEMPTS
                        && (e.is_rejected_before_execution() || e.is_overloaded()) =>
                {
                    tracing::warn!("Retrying evaluate_app_definitions after system error: {e:?}");
                    let wait = backoff.fail(&mut self.rt.rng());
                    self.rt.wait(wait).await;
                    attempt += 1;
                    continue;
                },
                Err(e) => return Err(recapture_stacktrace(e).await),
            }
        }
    }

    #[fastrace::trace]
    pub async fn evaluate_schema(
        &self,
        schema_bundle: ModuleSource,
        source_map: Option<SourceMap>,
        rng_seed: [u8; 32],
        unix_timestamp: UnixTimestamp,
        instance_name: String,
    ) -> anyhow::Result<DatabaseSchema> {
        let mut backoff = Backoff::new(Duration::from_millis(500), Duration::from_secs(2));
        let mut attempt = 1;
        const MAX_ATTEMPTS: u32 = 3;
        loop {
            let (tx, rx) = oneshot::channel();
            let cancellation = CancellationSignal::new();
            let caller_cancellation = cancellation.clone();
            let request = RequestType::EvaluateSchema {
                cancellation,
                schema_bundle: schema_bundle.clone(),
                source_map: source_map.clone(),
                rng_seed,
                unix_timestamp,
                response: tx,
            };
            self.send_request(Request::new(
                instance_name.clone(),
                request,
                EncodedSpan::from_parent(),
            ))?;
            let response = pin!(Self::receive_response(rx));
            // Interrupt this execution before closing its response channel. The
            // worker retains the job lease through V8 environment cleanup.
            let cancel_on_drop = CancelExecutionOnDrop(Some(caller_cancellation));
            let result = response.await;
            cancel_on_drop.disarm();
            match result? {
                Ok(outcome) => return Ok(outcome),
                Err(e)
                    if attempt < MAX_ATTEMPTS
                        && (e.is_rejected_before_execution() || e.is_overloaded()) =>
                {
                    tracing::warn!("Retrying evaluate_schema after system error: {e:?}");
                    let wait = backoff.fail(&mut self.rt.rng());
                    self.rt.wait(wait).await;
                    attempt += 1;
                    continue;
                },
                Err(e) => return Err(recapture_stacktrace(e).await),
            }
        }
    }

    #[fastrace::trace]
    pub async fn evaluate_auth_config(
        &self,
        auth_config_bundle: ModuleSource,
        source_map: Option<SourceMap>,
        environment_variables: BTreeMap<EnvVarName, EnvVarValue>,
        explanation: &str,
        instance_name: String,
    ) -> anyhow::Result<AuthConfig> {
        let mut backoff = Backoff::new(Duration::from_millis(500), Duration::from_secs(2));
        let mut attempt = 1;
        const MAX_ATTEMPTS: u32 = 3;
        let result = loop {
            let (tx, rx) = oneshot::channel();
            let cancellation = CancellationSignal::new();
            let caller_cancellation = cancellation.clone();
            let request = RequestType::EvaluateAuthConfig {
                cancellation,
                auth_config_bundle: auth_config_bundle.clone(),
                source_map: source_map.clone(),
                environment_variables: environment_variables.clone(),
                response: tx,
            };
            self.send_request(Request::new(
                instance_name.clone(),
                request,
                EncodedSpan::from_parent(),
            ))?;
            let response = pin!(Self::receive_response(rx));
            // Interrupt this execution before closing its response channel. The
            // worker retains the job lease through V8 environment cleanup.
            let cancel_on_drop = CancelExecutionOnDrop(Some(caller_cancellation));
            let result = response.await;
            cancel_on_drop.disarm();
            match result? {
                Ok(outcome) => return Ok(outcome),
                Err(e)
                    if attempt < MAX_ATTEMPTS
                        && (e.is_rejected_before_execution() || e.is_overloaded()) =>
                {
                    tracing::warn!("Retrying evaluate_auth_config after system error: {e:?}");
                    let wait = backoff.fail(&mut self.rt.rng());
                    self.rt.wait(wait).await;
                    attempt += 1;
                    continue;
                },
                Err(e) => break e,
            }
        };
        let is_env_var_error = result
            .to_string()
            .starts_with("Uncaught Error: Environment variable");
        let err = recapture_stacktrace(result).await;
        if err.is_rejected_before_execution() {
            return Err(err);
        }
        let error = err.to_string();
        if is_env_var_error {
            // Reformatting the underlying message to be nicer
            // here. Since we lost the underlying ErrorMetadata into the JSError,
            // we do some string matching instead. CX-4531
            Err(anyhow::anyhow!(ErrorMetadata::bad_request(
                "AuthConfigMissingEnvironmentVariable",
                error.trim_start_matches("Uncaught Error: ").to_string(),
            )))
        } else {
            Err(anyhow::anyhow!(ErrorMetadata::bad_request(
                "InvalidAuthConfig",
                format!("{explanation}: {error}"),
            )))
        }
    }

    pub async fn shutdown(&self) -> anyhow::Result<()> {
        // Stop the scheduler before snapshotting worker handles. Otherwise it
        // can create a worker after the snapshot and escape this shutdown.
        let scheduler = self.scheduler.lock().take();
        if let Some(scheduler) = scheduler {
            shutdown_and_join(scheduler).await?;
        }
        {
            let handles: Vec<_> = {
                let mut handles = self.handles.lock();
                for handle in &mut *handles {
                    handle.handle.shutdown();
                }
                handles.drain(..).collect()
            };
            for handle in handles.into_iter() {
                shutdown_and_join(handle.handle).await?;
            }
        }
        Ok(())
    }

    fn send_request(&self, mut request: Request<RT>) -> anyhow::Result<()> {
        let scheduling_properties = request.scheduling_properties(self.control_plane_lane_enabled);
        if request.active_javascript_class == ActiveJavascriptClass::Degradable {
            assert!(request.v8_capacity_reservation.is_none());
            if let Some(admission) = &self.v8_query_analysis_admission {
                request.v8_capacity_reservation =
                    Some(admission.try_acquire_degradable().ok_or_else(|| {
                        metrics::log_scheduler_request_rejected(
                            self.pool_name,
                            scheduling_properties.as_label(),
                            "degradable_query_analysis_capacity",
                        );
                        ErrorMetadata::degradable_query_capacity()
                    })?);
            }
        }
        let send_result = self
            .sender
            .try_send(request, scheduling_properties.queue_lane());
        let used_reserved_capacity = send_result.map_err(|error| {
            metrics::log_scheduler_request_rejected(
                self.pool_name,
                scheduling_properties.as_label(),
                error.as_label(),
            );
            if error == IsolateQueueSendError::SchedulerClosed {
                return shutdown_error();
            }
            metrics::execute_full_error().into()
        })?;
        metrics::log_scheduler_request_enqueued(self.pool_name, scheduling_properties.as_label());
        if used_reserved_capacity {
            assert!(
                scheduling_properties.unblocks_ancestor,
                "only dependency requests may enqueue in isolate queue reserve"
            );
            metrics::log_scheduler_dependency_queue_reserve_enqueue(self.pool_name);
        }
        Ok(())
    }

    async fn receive_response<T>(rx: oneshot::Receiver<T>) -> anyhow::Result<T> {
        // The only reason a oneshot response channel wil be dropped prematurely if the
        // isolate worker is shutting down.
        rx.await.map_err(|_| shutdown_error())
    }
}

impl<RT: Runtime> UdfCallback<RT> for &IsolateClient<RT> {
    async fn execute_nested_udf(
        self,
        client_id: String,
        udf_request: UdfRequest<RT>,
        rng_seed: [u8; 32],
        reactor_depth: usize,
    ) -> anyhow::Result<(Transaction<RT>, NestedUdfOutcome)> {
        let subquery_path = udf_request.path_and_args.path().clone();
        let (tx, rx) = oneshot::channel();
        let cancellation = CancellationSignal::new();
        let caller_cancellation = cancellation.clone();
        let request = RequestType::Udf {
            execution_observation: crate::execution_observation::current()
                .map(|observer| observer.task(crate::execution_observation::TaskKind::Runtime)),
            request: udf_request,
            cancellation,
            response: tx,
            queue_timer: queue_timer(),
            rng_seed,
            reactor_depth,
            function_started_sender: None,
            udf_callback: Some(self.clone()),
        };
        let request = Request::new_with_scheduler_dependency(
            client_id,
            request,
            EncodedSpan::from_parent(),
            // A separately scheduled nested UDF unblocks a caller retaining
            // either a V8 worker or Wasm instance and memory ownership.
            SchedulerDependencyClass::UnblocksAncestor,
        );
        let scheduling_properties = request.scheduling_properties(self.control_plane_lane_enabled);
        self.internal_sender
            .send(request)
            .ok()
            .context("scheduler shut down")?;
        metrics::log_scheduler_request_enqueued(self.pool_name, scheduling_properties.as_label());
        let response = pin!(IsolateClient::<RT>::receive_response(rx));
        // Match `execute_udf`: publish child cancellation before receiver
        // closure if its parent stops waiting for this separately scheduled UDF.
        let cancel_on_drop = CancelExecutionOnDrop(Some(caller_cancellation));
        let response = response.await;
        cancel_on_drop.disarm();
        let (tx, outcome) = response??;
        let outcome = match outcome {
            FunctionOutcome::Query(outcome) | FunctionOutcome::Mutation(outcome) => {
                NestedUdfOutcome {
                    observed_identity: outcome.observed_identity,
                    observed_rng: outcome.observed_rng,
                    observed_time: outcome.observed_time,
                    log_lines: outcome.log_lines,
                    audit_log_lines: outcome.audit_log_lines,
                    journal: outcome.journal,
                    result: match outcome.result {
                        Ok(t) => Ok(t.unpack().map_err(|e| {
                            e.wrap_error_message(|msg| {
                                format!(
                                    "Subquery {} return value invalid: {msg}",
                                    subquery_path.for_logging().debug_str(),
                                )
                            })
                        })?),
                        Err(e) => Err(e),
                    },
                    host_operation_error: outcome.host_operation_error,
                    host_operation_trace: outcome.host_operation_trace,
                    syscall_trace: outcome.syscall_trace,
                }
            },
            FunctionOutcome::Action(_) | FunctionOutcome::HttpAction(_) => {
                anyhow::bail!("nested udf must be query or mutation")
            },
        };
        Ok((tx, outcome))
    }
}

pub struct SharedIsolateScheduler<RT: Runtime, W: IsolateWorker<RT>> {
    rt: RT,
    worker: W,
    /// Vec of channels for sending work to individual workers.
    worker_senders: Vec<mpsc::Sender<IsolateWorkerRequest<RT>>>,
    active_modules: HashMap<
        usize,
        (
            String,
            ReusableContextKind,
            common::components::CanonicalizedComponentModulePath,
        ),
    >,
    active_contexts: HashMap<usize, (String, Arc<CachedContexts>)>,
    /// Map from client_id to stack of workers (implemented with a deque). The
    /// most recently used worker for a given client is at the front of the
    /// deque. These workers were previously used by this client, but may
    /// safely be "stolen" for use by another client. A worker with a
    /// `last_used_ts` older than `ISOLATE_IDLE_TIMEOUT` has already been
    /// recreated and there will be no penalty for reassigning this worker to a
    /// new client.
    available_workers: HashMap<String, VecDeque<IdleWorkerState>>,
    /// Set of futures awaiting a response from an active worker.
    in_progress_workers:
        FuturesUnordered<Join<oneshot::Receiver<IdleWorkerInfo>, Ready<ActiveWorkerState>>>,
    /// Counts active request properties per client. Should only contain a key
    /// if at least one request is active for that client.
    in_progress_counts_by_client: HashMap<String, ActiveRequestCounts>,
    in_progress_counts: ActiveRequestCounts,
    /// Worker-capacity reservations for selected external class waiters and
    /// the direct internal dependency waiter while they acquire an initial
    /// active-JavaScript permit. Each reservation is released before worker
    /// assignment or terminal rejection.
    pending_permit_counts_by_client: HashMap<String, ActiveRequestCounts>,
    pending_permit_counts: ActiveRequestCounts,
    /// Externally visible active-worker accounting. The worker request owns the
    /// corresponding guard so failure paths cannot leave this count stale.
    active_workers: Arc<AtomicUsize>,
    /// The max number of workers this scheduler is permitted to create.
    max_workers: usize,
    /// Shared capacity available to every request class.
    base_worker_capacity: usize,
    control_plane_worker_reserve: usize,
    /// Maximum independent V8 and HTTP actions retaining workers.
    max_independent_actions: usize,
    max_independent_actions_per_function: usize,
    // Includes both initial-permit reservations and assigned workers. Entries
    // disappear on release, so retained keys are bounded by worker capacity.
    independent_actions_by_function: HashMap<IndependentActionKey, usize>,
    handles: Arc<Mutex<Vec<IsolateWorkerHandle>>>,
    max_workers_per_client: usize,
    base_workers_per_client: usize,
    control_plane_lane_enabled: bool,
}

pub struct IdleWorkerInfo {
    cached_contexts: Arc<CachedContexts>,
}

pub struct IsolateWorkerRequest<RT: Runtime> {
    request: Request<RT>,
    permit: ConcurrencyPermit,
    done: oneshot::Sender<IdleWorkerInfo>,
    active_request_guard: ActiveRequestGuard,
}

struct IdleWorkerState {
    worker_id: usize,
    last_used_ts: tokio::time::Instant,
    info: IdleWorkerInfo,
}
struct ActiveWorkerState {
    worker_id: usize,
    client_id: String,
    scheduling_properties: RequestSchedulingProperties,
    action_key: Option<IndependentActionKey>,
}

struct WorkerSelection {
    worker_id: usize,
    context_affinity: Option<(ReusableContextKind, SchedulerContextAffinityOutcome)>,
    cached_contexts: Option<Arc<CachedContexts>>,
    miss_placement: Option<MissWorkerSelection>,
    non_reusing_action_placement: Option<metrics::NonReusingActionPlacement>,
}

impl<RT: Runtime, W: IsolateWorker<RT>> SharedIsolateScheduler<RT, W> {
    pub fn new(
        rt: RT,
        worker: W,
        max_workers: usize,
        base_worker_capacity: usize,
        max_independent_actions: usize,
        max_independent_actions_per_function: usize,
        handles: Arc<Mutex<Vec<IsolateWorkerHandle>>>,
        max_percent_per_client: usize,
        active_workers: Arc<AtomicUsize>,
        control_plane_lane_enabled: bool,
        control_plane_worker_reserve: usize,
    ) -> Self {
        assert!(
            control_plane_worker_reserve < base_worker_capacity,
            "control-plane worker reserve must leave ordinary capacity"
        );
        assert!(
            control_plane_lane_enabled || control_plane_worker_reserve == 0,
            "worker reserve requires the control-plane queue"
        );
        let dependency_reserve = max_workers - base_worker_capacity;
        let max_workers_per_client =
            per_client_worker_capacity(max_workers, max_percent_per_client);
        // Preserve the existing percentage-derived per-client total. Carve the
        // dependency overflow out of that total just as the global policy carves
        // R out of T, while retaining one shared base slot for small clients.
        let effective_dependency_reserve =
            dependency_reserve.min(max_workers_per_client.saturating_sub(1));
        let base_workers_per_client = max_workers_per_client - effective_dependency_reserve;
        Self {
            rt,
            worker,
            worker_senders: Vec::new(),
            in_progress_workers: FuturesUnordered::new(),
            in_progress_counts_by_client: HashMap::new(),
            in_progress_counts: ActiveRequestCounts::default(),
            pending_permit_counts_by_client: HashMap::new(),
            pending_permit_counts: ActiveRequestCounts::default(),
            active_workers,
            active_modules: HashMap::new(),
            active_contexts: HashMap::new(),
            available_workers: HashMap::new(),
            max_workers,
            base_worker_capacity,
            control_plane_worker_reserve,
            max_independent_actions,
            max_independent_actions_per_function,
            independent_actions_by_function: HashMap::new(),
            handles,
            max_workers_per_client,
            base_workers_per_client,
            control_plane_lane_enabled,
        }
    }

    fn handle_completed_worker(
        &mut self,
        completed_worker: ActiveWorkerState,
        info: IdleWorkerInfo,
    ) {
        self.release_action_function(completed_worker.action_key.as_ref());
        self.active_modules.remove(&completed_worker.worker_id);
        self.active_contexts.remove(&completed_worker.worker_id);
        let new_count = match self
            .in_progress_counts_by_client
            .remove_entry(&completed_worker.client_id)
        {
            Some((client_id, mut counts)) => {
                counts.decrement(completed_worker.scheduling_properties);
                let new_count = counts.total;
                if !counts.is_empty() {
                    self.in_progress_counts_by_client.insert(client_id, counts);
                }
                new_count
            },
            _ => panic!(
                "Inconsistent state in `in_progress_counts_by_client` map; the count of active \
                 workers for client {} must be >= 1",
                completed_worker.client_id
            ),
        };
        self.in_progress_counts
            .decrement(completed_worker.scheduling_properties);
        log_pool_running_count(
            self.worker.config().name,
            new_count,
            &completed_worker.client_id,
        );

        self.available_workers
            .entry(completed_worker.client_id)
            .or_default()
            .push_front(IdleWorkerState {
                worker_id: completed_worker.worker_id,
                last_used_ts: self.rt.monotonic_now(),
                info,
            });
    }

    fn state_snapshot(&self) -> SchedulerStateSnapshot {
        let mut counts_by_client = self.in_progress_counts_by_client.clone();
        for (client_id, pending) in &self.pending_permit_counts_by_client {
            counts_by_client
                .entry(client_id.clone())
                .or_default()
                .add_assign(*pending);
        }
        let mut active_counts = self.in_progress_counts;
        active_counts.add_assign(self.pending_permit_counts);
        SchedulerStateSnapshot {
            in_progress_counts_by_client: counts_by_client,
            active_counts,
            max_workers: self.max_workers,
            base_worker_capacity: self.base_worker_capacity,
            control_plane_worker_reserve: self.control_plane_worker_reserve,
            max_independent_actions: self.max_independent_actions,
            max_independent_actions_per_function: self.max_independent_actions_per_function,
            independent_actions_by_function: self.independent_actions_by_function.clone(),
            max_workers_per_client: self.max_workers_per_client,
            base_workers_per_client: self.base_workers_per_client,
        }
    }

    fn reserve_action_function(&mut self, key: Option<IndependentActionKey>) {
        if let Some(key) = key {
            let count = self.independent_actions_by_function.entry(key).or_default();
            assert!(*count < self.max_independent_actions_per_function);
            *count += 1;
        }
    }

    fn release_action_function(&mut self, key: Option<&IndependentActionKey>) {
        if let Some(key) = key {
            let count = self
                .independent_actions_by_function
                .get_mut(key)
                .expect("independent action missing its function reservation");
            *count = count
                .checked_sub(1)
                .expect("independent action function count underflow");
            if *count == 0 {
                self.independent_actions_by_function.remove(key);
            }
        }
    }

    fn reserve_pending_permit(&mut self, request: &Request<RT>) {
        let properties = request.scheduling_properties(self.control_plane_lane_enabled);
        assert!(
            self.state_snapshot().can_start_request(
                properties,
                &request.client_id,
                request.independent_action_key().as_ref()
            ),
            "selected active-JavaScript waiter cannot reserve worker capacity"
        );
        // Reserve before waiting, and transfer synchronously to worker ownership
        // on dispatch. See patches/dependency_capacity/README.md, "Action cap".
        self.reserve_action_function(request.independent_action_key());
        self.pending_permit_counts.increment(properties);
        self.pending_permit_counts_by_client
            .entry(request.client_id.clone())
            .or_default()
            .increment(properties);
    }

    fn release_pending_permit(&mut self, request: &Request<RT>) {
        self.release_action_function(request.independent_action_key().as_ref());
        let properties = request.scheduling_properties(self.control_plane_lane_enabled);
        self.pending_permit_counts.decrement(properties);
        let (client_id, mut counts) = self
            .pending_permit_counts_by_client
            .remove_entry(&request.client_id)
            .expect("pending active-JavaScript request missing its client reservation");
        counts.decrement(properties);
        if !counts.is_empty() {
            self.pending_permit_counts_by_client
                .insert(client_id, counts);
        }
    }

    pub(crate) async fn run(
        mut self,
        receiver: SchedulerQueueReceiver<RT, Request<RT>>,
        mut internal_receiver: mpsc::UnboundedReceiver<Request<RT>>,
    ) {
        log_pool_max(self.worker.config().name, self.max_workers);
        metrics::log_scheduler_capacity(self.worker.config().name, "physical", self.max_workers);
        metrics::log_scheduler_capacity(
            self.worker.config().name,
            "base",
            self.base_worker_capacity,
        );
        metrics::log_scheduler_capacity(
            self.worker.config().name,
            "independent_action",
            self.max_independent_actions,
        );
        metrics::log_scheduler_capacity(
            self.worker.config().name,
            "independent_action_per_function",
            self.max_independent_actions_per_function,
        );
        let mut report_stats = self.rt.wait(*HEAP_WORKER_REPORT_INTERVAL_SECONDS);
        let queue_metrics_reporter = receiver.metrics_reporter();
        // Active-permit waits leave the queue, so the expiry companion continues
        // to enforce deadlines for entries that remain queued.
        let mut external_expired_receiver = receiver.expired_receiver();
        let scheduler_state = Arc::new(Mutex::new(self.state_snapshot()));
        let control_plane_lane_enabled = self.control_plane_lane_enabled;
        let active_limiter = self.worker.config().limiter.clone();
        let selection_limiter = active_limiter.clone();
        let selection_state = scheduler_state.clone();
        let pending_external_classes = Arc::new(Mutex::new([false; 5]));
        let selection_pending_classes = pending_external_classes.clone();
        let external_request_stream = stream::unfold(receiver, move |mut receiver| {
            let selection_state = selection_state.clone();
            let pending_classes = selection_pending_classes.clone();
            let active_limiter = selection_limiter.clone();
            async move {
                let output = receiver
                    .recv_next_selecting(|request| {
                        let properties = request.scheduling_properties(control_plane_lane_enabled);
                        let mut eligibility = selection_state.lock().request_eligibility(
                            properties,
                            &request.client_id,
                            request.independent_action_key().as_ref(),
                        );
                        // Expose at most one initial waiter from each service
                        // class to the active limiter. Without this fence, a
                        // wave from one class can be removed from the queue and
                        // hide demand from the other class behind permit waits.
                        eligibility.active_javascript_class_pending = pending_classes.lock()
                            [active_javascript_class_index(
                                active_limiter.effective_class(properties.active_javascript_class),
                            )];
                        eligibility
                    })
                    .await?;
                Some((output, receiver))
            }
        });
        let internal_selection_state = scheduler_state.clone();
        let mut pending_internal: VecDeque<Request<RT>> = VecDeque::new();
        let internal_request_stream = stream::poll_fn(move |cx| {
            loop {
                // Internal admission is intentionally unbounded, but one client at
                // its per-client total must not hide an eligible callback for
                // another client. Discard abandoned callbacks and otherwise keep
                // FIFO order among requests eligible in the current snapshot.
                pending_internal.retain(|request| !request.is_response_closed());
                let selected = {
                    let state = internal_selection_state.lock();
                    pending_internal.iter().position(|request| {
                        state.can_start_request(
                            request.scheduling_properties(control_plane_lane_enabled),
                            &request.client_id,
                            request.independent_action_key().as_ref(),
                        )
                    })
                };
                if let Some(index) = selected {
                    return Poll::Ready(Some(
                        pending_internal
                            .remove(index)
                            .expect("selected internal request must still be buffered"),
                    ));
                }
                match internal_receiver.poll_recv(cx) {
                    Poll::Ready(Some(request)) => pending_internal.push_back(request),
                    Poll::Ready(None) if pending_internal.is_empty() => {
                        return Poll::Ready(None);
                    },
                    Poll::Ready(None) => return Poll::Pending,
                    Poll::Pending => return Poll::Pending,
                }
            }
        });
        let mut internal_request_stream = pin!(internal_request_stream);
        let mut external_request_stream = pin!(external_request_stream);
        let mut pending_internal_permits = FuturesUnordered::new();
        let mut pending_external_permits = FuturesUnordered::new();
        let expiration_selection_state = scheduler_state.clone();
        let expiration_pending_classes = pending_external_classes.clone();
        let mut external_expiration_receiver_open = true;
        let mut report_queue_metrics = if queue_metrics_reporter.is_some() {
            Either::Left(self.rt.wait(ISOLATE_QUEUE_METRICS_LOG_FREQUENCY))
        } else {
            // Do not even construct the periodic runtime timer on the legacy
            // path; the opt-in policy must not add default scheduler wakeups.
            Either::Right(future::pending())
        };
        let mut internal_request_stream_open = true;
        let mut external_request_stream_open = true;
        loop {
            *scheduler_state.lock() = self.state_snapshot();
            if !internal_request_stream_open
                && !external_request_stream_open
                && pending_internal_permits.is_empty()
                && pending_external_permits.is_empty()
                && self.in_progress_workers.is_empty()
            {
                return;
            }
            let has_pending_internal = !pending_internal_permits.is_empty();
            let has_pending_external = !pending_external_permits.is_empty();
            tokio::select! {
                biased;
                completed_worker = self.in_progress_workers.next(),
                if !self.in_progress_workers.is_empty() => {
                    let Some((Ok(info), completed_worker)) = completed_worker
                    else {
                        tracing::warn!(
                            "Worker has shut down uncleanly. Shutting down {} scheduler.",
                            self.worker.config().name
                        );
                        return;
                    };
                    self.handle_completed_worker(completed_worker, info);
                },
                _ = &mut report_queue_metrics, if queue_metrics_reporter.is_some() => {
                    queue_metrics_reporter
                        .as_ref()
                        .expect("lane queue metrics reporter must exist when enabled")
                        .report();
                    report_queue_metrics =
                        Either::Left(self.rt.wait(ISOLATE_QUEUE_METRICS_LOG_FREQUENCY));
                },
                pending = pending_internal_permits.next(), if has_pending_internal => {
                    let Some(PendingInternalPermit { request, outcome }) = pending else {
                        unreachable!("nonempty internal active-permit set ended")
                    };
                    self.release_pending_permit(&request);
                    let properties =
                        request.scheduling_properties(self.control_plane_lane_enabled);
                    match outcome {
                        InternalPermitWaitOutcome::Acquired(permit) => {
                            if matches!(
                                self.dispatch_request(request, permit, None),
                                SchedulerDispatchOutcome::Shutdown
                            ) {
                                return;
                            }
                        },
                        InternalPermitWaitOutcome::CallerDropped => {
                            log_scheduler_caller_dropped(
                                self.worker.config().name,
                                properties,
                            );
                        },
                    }
                },
                // Complete resource-owning waits before selecting fresh work.
                // An acquired outcome may already own both an active permit
                // and a worker reservation; biased fresh ingress must not
                // indefinitely delay its dispatch or cancellation cleanup.
                pending = pending_external_permits.next(), if has_pending_external => {
                    let Some(PendingExternalPermit {
                        request,
                        outcome,
                        dispatch_sojourn,
                    }) = pending else {
                        unreachable!("nonempty external active-permit set ended")
                    };
                    self.release_pending_permit(&request);
                    let properties =
                        request.scheduling_properties(self.control_plane_lane_enabled);
                    let class_index = active_javascript_class_index(
                        active_limiter.effective_class(properties.active_javascript_class),
                    );
                    let was_pending = mem::replace(
                        &mut pending_external_classes.lock()[class_index],
                        false,
                    );
                    assert!(was_pending, "external active-JavaScript class was not pending");
                    match outcome {
                        ExternalPermitWaitOutcome::Acquired(permit) => {
                            if matches!(
                                self.dispatch_request(request, permit, dispatch_sojourn),
                                SchedulerDispatchOutcome::Shutdown
                            ) {
                                return;
                            }
                        },
                        ExternalPermitWaitOutcome::CallerDropped => {
                            log_scheduler_caller_dropped(
                                self.worker.config().name,
                                properties,
                            );
                        },
                        ExternalPermitWaitOutcome::DeadlineElapsed => {
                            metrics::log_scheduler_request_expired(
                                self.worker.config().name,
                                properties.as_label(),
                            );
                            request.reject(RejectedBeforeExecutionReason::InitialPermitTimeout);
                        },
                    }
                },
                request = internal_request_stream.next(),
                if internal_request_stream_open && !has_pending_internal => {
                    let Some(request) = request else {
                        internal_request_stream_open = false;
                        continue;
                    };
                    // Keep one internal dependency visible to the active gate.
                    // Its worker reservation prevents concurrent external
                    // permit waits from consuming the slot needed to release
                    // its isolate-holding ancestor.
                    self.reserve_pending_permit(&request);
                    pending_internal_permits.push(wait_for_internal_permit(
                        self.worker.config().limiter.clone(),
                        request,
                    ));
                },
                output = external_request_stream.next(), if external_request_stream_open => {
                    let Some(IsolateQueueOutput {
                        item: request,
                        rejection,
                        permit_deadline,
                        dispatch_sojourn,
                    }) = output else {
                        external_request_stream_open = false;
                        continue;
                    };
                    let properties =
                        request.scheduling_properties(self.control_plane_lane_enabled);
                    if let Some(rejection) = rejection {
                        reject_queued_request(
                            request,
                            rejection,
                            self.worker.config().name,
                            self.control_plane_lane_enabled,
                        );
                        continue;
                    }
                    if request.is_response_closed() {
                        log_scheduler_caller_dropped(self.worker.config().name, properties);
                        continue;
                    }
                    let permit_deadline = permit_deadline
                        .expect("non-rejected external request must retain its queue deadline");
                    let class_index = active_javascript_class_index(
                        active_limiter.effective_class(properties.active_javascript_class),
                    );
                    let mut pending_classes = pending_external_classes.lock();
                    assert!(
                        !pending_classes[class_index],
                        "selected a second external active-JavaScript waiter for one class"
                    );
                    pending_classes[class_index] = true;
                    drop(pending_classes);
                    // Reserve worker eligibility while this request waits for
                    // CPU admission. The reservation prevents another class's
                    // concurrent permit wait from overcommitting the worker or
                    // per-client limits before either request is dispatched.
                    self.reserve_pending_permit(&request);
                    pending_external_permits.push(wait_for_external_permit(
                        self.rt.clone(),
                        self.worker.config().limiter.clone(),
                        request,
                        permit_deadline,
                        dispatch_sojourn,
                    ));
                },
                // Preserve the established internal-ingress priority instead
                // of draining a bounded batch of expired external entries
                // ahead of a ready nested callback. The consuming external
                // receiver itself still checks hard expiry before selection.
                expired = external_expired_receiver.recv_next_expired(|request| {
                    let properties = request.scheduling_properties(control_plane_lane_enabled);
                    let mut eligibility = expiration_selection_state.lock().request_eligibility(
                        properties,
                        &request.client_id,
                        request.independent_action_key().as_ref(),
                    );
                    let class_index = active_javascript_class_index(
                        active_limiter.effective_class(properties.active_javascript_class),
                    );
                    eligibility.active_javascript_class_pending =
                        expiration_pending_classes.lock()[class_index];
                    eligibility
                }), if external_expiration_receiver_open => {
                    match expired {
                        Some(IsolateQueueOutput {
                            item: request,
                            rejection: Some(rejection @ IsolateQueueRejection::HardExpired),
                            permit_deadline: None,
                            dispatch_sojourn: None,
                        }) => reject_queued_request(
                            request,
                            rejection,
                            self.worker.config().name,
                            self.control_plane_lane_enabled,
                        ),
                        Some(_) => unreachable!(
                            "isolate expiry companion returned a non-expiration output"
                        ),
                        // A selected request may still be waiting for its permit
                        // after the queue itself closes, so companion closure is
                        // not a scheduler-shutdown signal.
                        None => external_expiration_receiver_open = false,
                    }
                },
                _ = &mut report_stats => {
                    let heap_stats = self.aggregate_heap_stats();
                    log_aggregated_heap_stats(&heap_stats);
                    metrics::log_context_cache_owned(
                        self.worker.config().name,
                        self.worker.config().context_cache_budget.owned_contexts(),
                    );
                    report_stats = self.rt.wait(*HEAP_WORKER_REPORT_INTERVAL_SECONDS);
                },
            }
        }
    }

    fn dispatch_request(
        &mut self,
        mut request: Request<RT>,
        permit: ConcurrencyPermit,
        dispatch_sojourn: Option<(IsolateQueueLane, Duration)>,
    ) -> SchedulerDispatchOutcome {
        let scheduling_properties = request.scheduling_properties(self.control_plane_lane_enabled);
        if request.is_response_closed() {
            log_scheduler_caller_dropped(self.worker.config().name, scheduling_properties);
            return SchedulerDispatchOutcome::Continue;
        }
        #[cfg(test)]
        if let RequestType::Test {
            id,
            dispatch_observer: Some(dispatch_observer),
            ..
        } = &request.inner
        {
            dispatch_observer
                .send(*id)
                .expect("scheduler dispatch observer dropped early");
        }
        let dependency_reserve_dispatch = scheduling_properties.unblocks_ancestor
            && self.state_snapshot().dependency_dispatch_uses_reserve();
        let WorkerSelection {
            worker_id,
            context_affinity,
            cached_contexts,
            miss_placement,
            non_reusing_action_placement,
        } = self.get_worker(&request);
        let (done_sender, done_receiver) = oneshot::channel();
        let client_id = request.client_id.clone();
        let action_key = request.independent_action_key();
        let st = ActiveWorkerState {
            action_key: action_key.clone(),
            client_id: client_id.clone(),
            worker_id,
            scheduling_properties,
        };
        let active_request_guard = ActiveRequestGuard::new(
            self.active_workers.clone(),
            self.worker.config().name,
            scheduling_properties,
            request.v8_capacity_reservation.take(),
        );
        #[cfg(feature = "static-hermes-wasmtime-gate")]
        let active_request_guard = {
            let mut guard = active_request_guard;
            if let RequestType::Udf {
                request,
                reactor_depth: 0,
                ..
            } = &request.inner
                && request.shadow_work_guard.is_none()
            {
                // A worker and CPU permit are assigned now. Keep observation
                // through awaits, dirty-isolate destruction and preparation of
                // the next context, until `ready` releases the worker.
                guard._primary_demand =
                    observe_v8_primary_demand(request.udf_type, &request.path_and_args);
            }
            guard
        };
        let active_module = context_affinity.and_then(|(kind, _)| {
            request
                .module()
                .map(|module| (request.client_id.clone(), kind, module))
        });
        // Busy-cache scans only explain eligible misses. Exact hits and fresh
        // requests must not contend on every active worker's mirror lock.
        let miss_observation = context_affinity
            .filter(|(_, outcome)| *outcome != SchedulerContextAffinityOutcome::Hit)
            .map(|(kind, _)| {
                let module_in_flight = active_module
                    .as_ref()
                    .is_some_and(|key| self.active_modules.values().any(|active| active == key));
                let resident_on_busy_worker =
                    self.active_contexts.values().any(|(client, cache)| {
                        client == &request.client_id && cache.can_serve_request(&request)
                    });
                (kind, module_in_flight, resident_on_busy_worker)
            });
        if self.worker_senders[worker_id]
            .try_send(IsolateWorkerRequest {
                request,
                permit,
                done: done_sender,
                active_request_guard,
            })
            .is_err()
        {
            // An available worker has an empty channel, so failure means that
            // worker has shut down and the scheduler cannot continue safely.
            tracing::warn!(
                "Worker died or dropped channel. Shutting down {} scheduler.",
                self.worker.config().name
            );
            return SchedulerDispatchOutcome::Shutdown;
        }
        if let Some(key) = active_module {
            assert!(
                self.active_modules.insert(worker_id, key).is_none(),
                "idle worker still has active module affinity"
            );
        }
        if let Some(cache) = cached_contexts {
            assert!(
                self.active_contexts
                    .insert(worker_id, (client_id.clone(), cache))
                    .is_none(),
                "idle worker still has active cache metadata"
            );
        }
        if let Some((context_kind, module_in_flight, resident_on_busy_worker)) = miss_observation {
            metrics::log_scheduler_context_miss(
                self.worker.config().name,
                context_kind,
                module_in_flight,
                resident_on_busy_worker,
            );
        }
        if let Some((context_kind, outcome)) = context_affinity {
            metrics::log_scheduler_context_affinity(
                self.worker.config().name,
                context_kind,
                outcome,
            );
            if let Some(placement) = miss_placement {
                metrics::log_scheduler_context_miss_placement(
                    self.worker.config().name,
                    context_kind,
                    placement,
                );
            }
        }
        if let Some(placement) = non_reusing_action_placement {
            metrics::log_scheduler_non_reusing_action_placement(
                self.worker.config().name,
                placement,
            );
        }
        if let Some((lane, sojourn)) = dispatch_sojourn {
            metrics::log_isolate_queue_sojourn(self.worker.config().name, lane.as_label(), sojourn);
        }
        // Record scheduler-owned state only after the worker accepted the
        // request. The worker message owns externally visible active accounting
        // and clears the count on every drop path.
        self.reserve_action_function(action_key);
        self.in_progress_workers
            .push(future::join(done_receiver, future::ready(st)));
        let entry = self
            .in_progress_counts_by_client
            .entry(client_id.clone())
            .or_default();
        entry.increment(scheduling_properties);
        let client_running_count = entry.total;
        self.in_progress_counts.increment(scheduling_properties);
        log_pool_running_count(self.worker.config().name, client_running_count, &client_id);
        metrics::log_scheduler_request_dispatched(
            self.worker.config().name,
            scheduling_properties.as_label(),
        );
        if dependency_reserve_dispatch {
            metrics::log_scheduler_dependency_reserve_dispatch(self.worker.config().name);
        }
        SchedulerDispatchOutcome::Continue
    }

    /// Find a worker for the request's client.
    /// Note that the selected worker is removed from the
    /// `self.available_workers` state, so the caller is responsible for using
    /// the worker and returning it back to `self.available_workers` after it is
    /// done.
    fn get_worker(&mut self, request: &Request<RT>) -> WorkerSelection {
        let client_id = request.client_id.as_str();
        // The scheduler removed this request's reservation immediately before
        // calling us, without an intervening await. Do not rerun class-sensitive
        // eligibility here: a later dependency may have reserved overflow and
        // dispatched first, but it cannot invalidate this request's earlier
        // shared-base reservation.
        let reusable_context_kind = request.reusable_context_kind();
        // Try to find an existing worker for this client.
        if let Some((client_id, mut workers)) = self.available_workers.remove_entry(client_id) {
            let mut miss_placement = None;
            let mut non_reusing_action_placement = None;
            // Affinity improves hit rate, but an unrelated resident is no longer a
            // reason to allocate another isolate. The bounded cache and independent
            // fresh context let any idle same-client worker absorb the miss, so new
            // workers continue to represent request concurrency rather than key
            // diversity.
            let (worker, outcome) = reusable_context_kind
                .and_then(|_| {
                    workers
                        .extract_if(.., |worker| {
                            worker.info.cached_contexts.can_serve_request(request)
                        })
                        .next()
                        .map(|worker| (worker, SchedulerContextAffinityOutcome::Hit))
                })
                .or_else(|| {
                    if reusable_context_kind.is_none() {
                        if !request
                            .scheduling_properties(self.control_plane_lane_enabled)
                            .is_isolate_action
                        {
                            return None;
                        }
                        // A separate fresh context prevents an action from overwriting
                        // residents, but they remain unavailable while its worker is busy.
                        // Keep actions on the MRU empty cache when possible. Restrict this
                        // search to existing same-client idle workers and fall back below:
                        // cache diversity must never create workers or wait for a busy cache.
                        let position = workers
                            .iter()
                            .position(|worker| !worker.info.cached_contexts.has_saved_contexts());
                        non_reusing_action_placement = Some(match position {
                            Some(0) => metrics::NonReusingActionPlacement::MruEmpty,
                            Some(_) => metrics::NonReusingActionPlacement::PreferredEmpty,
                            None => metrics::NonReusingActionPlacement::MruFallback,
                        });
                        return position.map(|position| {
                            (
                                workers
                                    .remove(position)
                                    .expect("selected idle worker disappeared"),
                                SchedulerContextAffinityOutcome::SameClientWorker,
                            )
                        });
                    }
                    let config = self.worker.config();
                    let pressure = config.memory_pressure.is_active();
                    let placement = CachedContexts::select_miss_worker(
                        workers.iter().enumerate().map(|(position, worker)| {
                            (position, worker.info.cached_contexts.as_ref())
                        }),
                        &config.context_cache_budget,
                        pressure,
                        *common::knobs::ISOLATE_CONTEXT_CACHE_CAPACITY_PLACEMENT,
                    )?;
                    let outcome = if placement.capacity_placement
                        && placement.selected_retention != MissRetention::Unavailable
                    {
                        SchedulerContextAffinityOutcome::RetentionCapacity
                    } else {
                        SchedulerContextAffinityOutcome::SameClientWorker
                    };
                    miss_placement = Some(placement);
                    Some((
                        workers
                            .remove(placement.position)
                            .expect("selected idle worker disappeared"),
                        outcome,
                    ))
                })
                .unwrap_or_else(|| {
                    let worker = workers
                        .pop_front()
                        .expect("available worker map contained an empty same-client list");
                    (worker, SchedulerContextAffinityOutcome::SameClientWorker)
                });
            if !workers.is_empty() {
                self.available_workers.insert(client_id, workers);
            }
            return WorkerSelection {
                worker_id: worker.worker_id,
                context_affinity: reusable_context_kind.map(|context_kind| (context_kind, outcome)),
                cached_contexts: Some(worker.info.cached_contexts),
                miss_placement,
                non_reusing_action_placement,
            };
        }
        // If we've recently started up and haven't yet created `max_workers` threads,
        // create a new worker instead of "stealing" some other client's worker.
        if self.worker_senders.len() < self.max_workers {
            let new_worker = self.worker.clone();
            let heap_stats = SharedIsolateHeapStats::new();
            let heap_stats_ = heap_stats.clone();
            let (work_sender, work_receiver) = mpsc::channel(1);
            let handle = self.rt.spawn_thread("isolate", move || {
                new_worker.service_requests(work_receiver, heap_stats_)
            });
            self.worker_senders.push(work_sender);
            self.handles
                .lock()
                .push(IsolateWorkerHandle { handle, heap_stats });
            tracing::info!(
                "Created {} isolate worker {}",
                self.worker.config().name,
                self.worker_senders.len() - 1
            );
            return WorkerSelection {
                worker_id: self.worker_senders.len() - 1,
                cached_contexts: None,
                miss_placement: None,
                non_reusing_action_placement: None,
                context_affinity: reusable_context_kind
                    .map(|context_kind| (context_kind, SchedulerContextAffinityOutcome::NewWorker)),
            };
        }
        // No existing worker for this client and we've already started the max number
        // of workers -- just grab the least recently used worker. This worker is least
        // likely to be reused by its' previous client.
        let Some((key, workers)) = self
            .available_workers
            .iter_mut()
            .min_by_key(|(_, workers)| {
                workers
                    .back()
                    .expect("Available worker map should never contain an empty list")
                    .last_used_ts
            })
        else {
            panic!("worker-capacity reservation has no available isolate worker");
        };
        let worker = workers
            .pop_back()
            .expect("Available worker map should never contain an empty list");
        log_worker_stolen(worker.last_used_ts.elapsed());
        let context_affinity = reusable_context_kind
            .map(|context_kind| (context_kind, SchedulerContextAffinityOutcome::StolenWorker));
        if workers.is_empty() {
            // This variable shadowing drops the mutable reference to
            // `self.available_workers`.
            let key = key.clone();
            self.available_workers.remove(&key);
        }
        WorkerSelection {
            worker_id: worker.worker_id,
            context_affinity,
            // A reassigned isolate discards the prior client's contexts.
            cached_contexts: None,
            miss_placement: None,
            non_reusing_action_placement: None,
        }
    }

    fn aggregate_heap_stats(&self) -> IsolateHeapStats {
        let mut total = IsolateHeapStats::default();
        for handle in self.handles.lock().iter() {
            total += handle.heap_stats.get();
        }
        total
    }
}

pub struct IsolateWorkerHandle {
    pub handle: Box<dyn SpawnHandle>,
    heap_stats: SharedIsolateHeapStats,
}

#[derive(Clone)]
pub struct SharedIsolateHeapStats(Arc<Mutex<IsolateHeapStats>>);

impl SharedIsolateHeapStats {
    pub(crate) fn new() -> Self {
        Self(Arc::new(Mutex::new(IsolateHeapStats::default())))
    }

    pub(crate) fn get(&self) -> IsolateHeapStats {
        *self.0.lock()
    }

    pub fn store(&self, stats: IsolateHeapStats) {
        *self.0.lock() = stats;
    }
}

#[async_trait(?Send)]
pub trait IsolateWorker<RT: Runtime>: Clone + Send + 'static {
    async fn service_requests(
        self,
        reqs: mpsc::Receiver<IsolateWorkerRequest<RT>>,
        heap_stats: SharedIsolateHeapStats,
    ) {
        let IsolateConfig {
            max_user_timeout, ..
        } = self.config();
        let mut reqs = std::pin::pin!(ReceiverStream::new(reqs).peekable());
        let mut memory_pressure = self.config().memory_pressure.subscribe();
        let mut ready: Option<(oneshot::Sender<_>, ActiveRequestGuard)> = None;
        'recreate_isolate: loop {
            let mut last_client_id: Option<String> = None;
            let mut last_request: Option<String> = None;
            let mut isolate = Isolate::new(
                self.rt().clone(),
                *max_user_timeout,
                *ISOLATE_MAX_USER_HEAP_SIZE,
            );
            isolate.set_heap_stats_handle(heap_stats.clone());
            // Rust drops locals in reverse declaration order. Declare the cache
            // after the isolate so its mirror and V8 globals are cleared first.
            let mut context_cache = ContextCache::with_budget(
                self.config().context_cache_budget.clone(),
                self.config().memory_pressure.clone(),
            );
            heap_stats.store(isolate.heap_stats());
            loop {
                isolate.set_cgroup_memory_pressure(&mut context_cache, *memory_pressure.borrow());
                context_cache.prepare(isolate.isolate());
                // Check again whether the isolate has enough free heap memory
                // before starting the next request
                if let Some(debug_str) = &last_request
                    && should_recreate_isolate(&mut isolate, &mut context_cache, debug_str)
                {
                    continue 'recreate_isolate;
                }
                heap_stats.store(isolate.heap_stats());
                if let Some((done, active_request_guard)) = ready.take() {
                    // Inform the scheduler that this thread is ready to accept a new request.
                    // Clear externally visible activity before exposing the
                    // reusable worker to the scheduler.
                    drop(active_request_guard);
                    let _ = done.send(IdleWorkerInfo {
                        cached_contexts: context_cache.cached_contexts().clone(),
                    });
                }
                tokio::select! {
                    biased;
                    pressure = memory_pressure.changed() => {
                        pressure.expect("memory-pressure controller dropped while isolate worker is running");
                        isolate.set_cgroup_memory_pressure(
                            &mut context_cache,
                            *memory_pressure.borrow(),
                        );
                        heap_stats.store(isolate.heap_stats());
                    },
                    // If the isolate isn't "tainted", no need to wait for the idle timeout.
                    _ = self.rt().wait(*ISOLATE_IDLE_TIMEOUT), if last_client_id.is_some() => {
                        tracing::debug!("Restarting isolate for {last_client_id:?} due to idle timeout");
                        metrics::log_recreate_isolate("idle_timeout");
                        continue 'recreate_isolate;
                    },
                    // First peek the request to decide if we need to make a new isolate.
                    req = reqs.as_mut().peek() => {
                        let Some(req) = req else {
                            return;
                        };
                        let req = &req.request;
                        let reused = last_client_id.is_some();
                        // If we receive a request from a different client (i.e. a different instance),
                        // recreate the isolate. We don't allow an isolate to be reused
                        // across clients for security isolation.
                        if last_client_id.get_or_insert_with(|| {
                            req.client_id.clone()
                        }) != &req.client_id {
                            let pause_client = self.rt().pause_client();
                            pause_client.wait(PAUSE_RECREATE_CLIENT).await;
                            tracing::debug!("Restarting isolate due to client change, previous: {:?}, new: {:?}", last_client_id, req.client_id);
                            metrics::log_recreate_isolate("client_id_changed");
                            continue 'recreate_isolate;
                        } else if reused {
                            tracing::debug!("Reusing isolate for client {}", req.client_id);
                        }
                        // Ok, we're ready to accept the request for real.
                        let Some(IsolateWorkerRequest {
                            request: req,
                            permit,
                            done,
                            active_request_guard,
                        }) = reqs.next().await else { return };
                        // Note that we won't reply to `done` until
                        // `context_cache` has been prepared. This improves
                        // latency in the common case since requests will be
                        // routed to a thread that has a context ready to go.
                        ready = Some((done, active_request_guard));
                        let root = initialize_root_from_parent(
                            func_path!(),
                            req.parent_trace.clone(),
                        );
                        root.add_property(|| ("reused_isolate", reused.as_label()));
                        let (debug_str, isolate_clean) = self
                            .handle_request(
                                &mut isolate,
                                &mut context_cache,
                                req,
                                permit,
                            )
                            .in_span(root)
                            .await;
                        if !isolate_clean {
                            continue 'recreate_isolate;
                        }
                        last_request = Some(debug_str);
                    }
                }
            }
        }
    }

    #[fastrace::trace]
    async fn handle_request(
        &self,
        isolate: &mut Isolate<RT>,
        context_cache: &mut ContextCache,
        request: Request<RT>,
        permit: ConcurrencyPermit,
    ) -> (String, bool) {
        let pause_client = self.rt().pause_client();
        pause_client.wait(PAUSE_REQUEST).await;
        let client_id = &request.client_id;
        // Set the scope to be tagged with the client_id just for the duration of
        // handling the request. It would be nice to get sentry::with_scope to work, but
        // it uses a synchronous callback and we need `report_error` in the future to
        // have the client_id tag.
        sentry::configure_scope(|scope| scope.set_tag("client_id", client_id));
        // Also add the tag to tracing so it shows up in DataDog logs.
        let span = tracing::info_span!("isolate_worker_handle_request", instance_name = client_id);
        let result = self
            .handle_request_inner(isolate, context_cache, request, permit)
            .instrument(span)
            .await;
        sentry::configure_scope(|scope| scope.remove_tag("client_id"));
        result
    }

    async fn handle_request_inner(
        &self,
        isolate: &mut Isolate<RT>,
        context_cache: &mut ContextCache,
        request: Request<RT>,
        permit: ConcurrencyPermit,
    ) -> (String, bool);

    fn config(&self) -> &IsolateConfig;
    fn rt(&self) -> &RT;
}

pub fn should_recreate_isolate<RT: Runtime>(
    isolate: &mut Isolate<RT>,
    context_cache: &mut ContextCache,
    last_executed: &str,
) -> bool {
    if !*REUSE_ISOLATES {
        metrics::log_recreate_isolate("env_disabled");
        return true;
    }
    if let Err(e) = isolate.check_isolate_clean(context_cache) {
        tracing::debug!(
            "Restarting Isolate {}: {e:?}, last request: {last_executed:?}",
            e.reason()
        );
        metrics::log_recreate_isolate(e.reason());
        LocalSpan::add_event(
            Event::new("isolate_unclean")
                .with_property(|| ("reason", e.reason()))
                .with_property(|| ("last_executed", last_executed.to_owned())),
        );
        return true;
    }

    if isolate.created().elapsed() > *ISOLATE_MAX_LIFETIME {
        metrics::log_recreate_isolate("max_lifetime");
        return true;
    }

    false
}
#[cfg(test)]
mod tests {
    use std::{
        collections::{
            BTreeMap,
            HashMap,
            VecDeque,
        },
        future::Future,
        pin::Pin,
        sync::{
            atomic::{
                AtomicUsize,
                Ordering,
            },
            Arc,
        },
        time::{
            Duration,
            SystemTime,
        },
    };

    use ::metrics::IntoLabel as _;
    use common::{
        components::{
            CanonicalizedComponentFunctionPath,
            CanonicalizedComponentModulePath,
            ComponentId,
        },
        errors::JsError,
        fastrace_helpers::EncodedSpan,
        knobs::CODEL_QUEUE_IDLE_EXPIRATION_MILLIS,
        pause::PauseClient,
        query_analysis_admission::QueryAnalysisAdmission,
        runtime::{
            shutdown_and_join,
            Runtime,
            SpawnHandle,
            UnixTimestamp,
        },
        types::{
            ActiveJavascriptClass,
            HttpActionRoute,
            ModuleEnvironment,
            RoutableMethod,
            SchedulerDependencyClass,
            UdfType,
        },
    };
    use errors::ErrorMetadataAnyhowExt as _;
    use futures::future::FusedFuture;
    use model::{
        config::types::ModuleConfig,
        modules::module_versions::{
            AnalyzedModule,
            ModuleSource,
        },
        udf_config::types::UdfConfig,
    };
    use parking_lot::Mutex;
    use runtime::prod::ProdRuntime;
    use semver::Version;
    use sync_types::{
        CanonicalizedModulePath,
        ModulePath,
    };
    use tokio::sync::{
        mpsc,
        oneshot,
    };

    use super::{
        context_cache_capacity,
        new_scheduler_queue,
        per_client_worker_capacity,
        validate_control_plane_lane_config,
        wait_for_external_permit,
        ActiveRequestCounts,
        AnalysisModuleSnapshot,
        AnalyzeResponseSender,
        CancelExecutionOnDrop,
        CancellationSignal,
        ConcurrencyPermitPhase,
        ExternalPermitWaitOutcome,
        IdleWorkerInfo,
        IdleWorkerState,
        IndependentActionKey,
        IsolateClient,
        IsolateConfig,
        IsolateWorker,
        IsolateWorkerHandle,
        IsolateWorkerRequest,
        PendingExternalPermit,
        Request,
        RequestSchedulingProperties,
        RequestType,
        SchedulerQueueReceiver,
        SchedulerQueueSender,
        SchedulerStateSnapshot,
        SharedIsolateHeapStats,
        SharedIsolateScheduler,
    };
    use crate::{
        context_cache::{
            CachedContexts,
            ContextCache,
            ReusableContextKind,
        },
        isolate::Isolate,
        isolate_queue::{
            IsolateQueueConfig,
            IsolateQueueLane,
        },
        metrics::{
            NonReusingActionPlacement,
            SchedulerContextAffinityOutcome,
        },
        ConcurrencyLimiter,
        ConcurrencyPermit,
    };

    const SCHEDULER_TEST_TIMEOUT: Duration = Duration::from_secs(5);

    type AnalyzeTestResult = anyhow::Result<Result<AnalyzedModule, JsError>>;

    #[derive(Clone)]
    struct SchedulerTestRuntime {
        inner: ProdRuntime,
        now: Arc<Mutex<tokio::time::Instant>>,
    }

    impl SchedulerTestRuntime {
        fn new(inner: ProdRuntime) -> Self {
            Self {
                inner,
                now: Arc::new(Mutex::new(tokio::time::Instant::now())),
            }
        }

        fn advance(&self, duration: Duration) {
            let mut now = self.now.lock();
            *now += duration;
        }
    }

    impl Runtime for SchedulerTestRuntime {
        fn wait(
            &self,
            duration: Duration,
        ) -> Pin<Box<dyn FusedFuture<Output = ()> + Send + 'static>> {
            self.inner.wait(duration)
        }

        fn spawn(
            &self,
            name: &'static str,
            future: impl Future<Output = ()> + Send + 'static,
        ) -> Box<dyn SpawnHandle> {
            self.inner.spawn(name, future)
        }

        fn spawn_thread<Fut: Future<Output = ()>, F: FnOnce() -> Fut + Send + 'static>(
            &self,
            name: &str,
            f: F,
        ) -> Box<dyn SpawnHandle> {
            self.inner.spawn_thread(name, f)
        }

        fn system_time(&self) -> SystemTime {
            self.inner.system_time()
        }

        fn monotonic_now(&self) -> tokio::time::Instant {
            *self.now.lock()
        }

        fn rng(&self) -> Box<dyn rand::RngCore> {
            self.inner.rng()
        }

        fn pause_client(&self) -> PauseClient {
            self.inner.pause_client()
        }
    }

    #[derive(Clone)]
    struct AnalyzeTestControl {
        started: mpsc::UnboundedSender<CanonicalizedModulePath>,
        completions:
            Arc<Mutex<BTreeMap<CanonicalizedModulePath, oneshot::Receiver<AnalyzeTestResult>>>>,
    }

    #[derive(Clone)]
    struct TestIsolateWorker {
        rt: SchedulerTestRuntime,
        config: IsolateConfig,
        analyze_test_control: Option<AnalyzeTestControl>,
    }

    #[async_trait::async_trait(?Send)]
    impl IsolateWorker<SchedulerTestRuntime> for TestIsolateWorker {
        async fn service_requests(
            self,
            mut requests: mpsc::Receiver<IsolateWorkerRequest<SchedulerTestRuntime>>,
            _heap_stats: SharedIsolateHeapStats,
        ) {
            let cached_contexts = ContextCache::new().cached_contexts().clone();
            while let Some(IsolateWorkerRequest {
                request,
                permit,
                done,
                active_request_guard,
            }) = requests.recv().await
            {
                match request.inner {
                    RequestType::Test {
                        id,
                        action_function: _,
                        http_route: _,
                        can_block_on_descendant: _,
                        is_isolate_action: _,
                        is_control_plane: _,
                        reusable_udf_type: _,
                        context_module: _,
                        fail_worker,
                        dispatch_observer: _,
                        started,
                        completion,
                        response,
                    } => {
                        let _ = started.send(id);
                        if fail_worker {
                            return;
                        }
                        let _ = completion.await;
                        let _ = response.send(Ok(()));
                    },
                    RequestType::Analyze {
                        to_analyze,
                        response,
                        ..
                    } => {
                        let control = self
                            .analyze_test_control
                            .as_ref()
                            .expect("fake worker received an unconfigured analysis request");
                        control
                            .started
                            .send(to_analyze.clone())
                            .expect("analysis test stopped before worker dispatch");
                        let completion = control
                            .completions
                            .lock()
                            .remove(&to_analyze)
                            .expect("analysis test did not configure this module");
                        let result = completion
                            .await
                            .expect("analysis test dropped terminal result");
                        response.send(result);
                    },
                    _ => panic!("fake worker received a production request"),
                }
                drop(permit);
                drop(active_request_guard);
                if done
                    .send(IdleWorkerInfo {
                        cached_contexts: cached_contexts.clone(),
                    })
                    .is_err()
                {
                    return;
                }
            }
        }

        async fn handle_request_inner(
            &self,
            _isolate: &mut Isolate<SchedulerTestRuntime>,
            _context_cache: &mut ContextCache,
            _req: Request<SchedulerTestRuntime>,
            _permit: ConcurrencyPermit,
        ) -> (String, bool) {
            unreachable!("fake worker overrides service_requests")
        }

        fn config(&self) -> &IsolateConfig {
            &self.config
        }

        fn rt(&self) -> &SchedulerTestRuntime {
            &self.rt
        }
    }

    fn analysis_test_client(
        rt: SchedulerTestRuntime,
        max_workers: usize,
        completions: BTreeMap<CanonicalizedModulePath, oneshot::Receiver<AnalyzeTestResult>>,
    ) -> (
        IsolateClient<SchedulerTestRuntime>,
        mpsc::UnboundedReceiver<CanonicalizedModulePath>,
    ) {
        let (started_sender, started) = mpsc::unbounded_channel();
        let worker = TestIsolateWorker {
            rt: rt.clone(),
            config: IsolateConfig::new(
                "analysis_reservation_test",
                ConcurrencyLimiter::unlimited(),
            ),
            analyze_test_control: Some(AnalyzeTestControl {
                started: started_sender,
                completions: Arc::new(Mutex::new(completions)),
            }),
        };
        let client = IsolateClient::new(rt, 100, max_workers, worker)
            .expect("failed to construct analysis test client");
        (client, started)
    }

    fn analysis_module(path: &str) -> (CanonicalizedModulePath, ModuleConfig) {
        let path = path
            .parse::<ModulePath>()
            .expect("invalid test module path");
        (
            path.clone().canonicalize(),
            ModuleConfig {
                path,
                source: ModuleSource::new(""),
                source_map: None,
                environment: ModuleEnvironment::Isolate,
                node_pool: None,
            },
        )
    }

    fn analysis_udf_config() -> UdfConfig {
        UdfConfig {
            server_version: Version::new(1, 0, 0),
            import_phase_rng_seed: [0; 32],
            import_phase_unix_timestamp: UnixTimestamp::from_nanos(0),
        }
    }

    #[derive(Clone, Copy)]
    enum TestRequestKind {
        Dependency,
        DependencyHolder,
        Degradable,
        Independent,
        Action,
        ControlPlane,
        WorkerFailure,
    }

    struct PendingTestRequest {
        request: Request<SchedulerTestRuntime>,
        completion: oneshot::Sender<()>,
        response: oneshot::Receiver<anyhow::Result<()>>,
    }

    impl PendingTestRequest {
        fn with_dispatch_observer(mut self, observer: mpsc::UnboundedSender<usize>) -> Self {
            let RequestType::Test {
                dispatch_observer, ..
            } = &mut self.request.inner
            else {
                unreachable!("test request helper constructed a non-test request")
            };
            *dispatch_observer = Some(observer);
            self
        }
    }

    struct InFlightTestRequest {
        completion: oneshot::Sender<()>,
        response: oneshot::Receiver<anyhow::Result<()>>,
    }

    impl InFlightTestRequest {
        async fn complete(self) {
            self.completion.send(()).expect("fake worker stopped early");
            self.response
                .await
                .expect("fake worker response dropped")
                .expect("fake request failed");
        }

        async fn expect_dropped(self) {
            drop(self.completion);
            assert!(
                self.response.await.is_err(),
                "failed scheduler request unexpectedly returned a response"
            );
        }

        async fn expect_expired(self) {
            drop(self.completion);
            let error = self
                .response
                .await
                .expect("expired request response dropped")
                .expect_err("expired scheduler request unexpectedly succeeded");
            assert!(error.is_rejected_before_execution());
            assert_eq!(error.short_msg(), "ExpiredInQueue");
        }
    }

    fn test_request(
        id: usize,
        kind: TestRequestKind,
        started: mpsc::UnboundedSender<usize>,
    ) -> PendingTestRequest {
        let (completion, completion_receiver) = oneshot::channel();
        let (response_sender, response) = oneshot::channel();
        let inner = RequestType::Test {
            id,
            action_function: CanonicalizedComponentFunctionPath {
                component: common::components::ComponentPath::root(),
                udf_path: "test:action".parse().unwrap(),
            },
            http_route: None,
            can_block_on_descendant: matches!(
                kind,
                TestRequestKind::DependencyHolder | TestRequestKind::Action
            ),
            is_isolate_action: matches!(kind, TestRequestKind::Action),
            is_control_plane: matches!(kind, TestRequestKind::ControlPlane),
            reusable_udf_type: None,
            context_module: None,
            fail_worker: matches!(kind, TestRequestKind::WorkerFailure),
            dispatch_observer: None,
            started,
            completion: completion_receiver,
            response: response_sender,
        };
        let request = match kind {
            TestRequestKind::Dependency | TestRequestKind::DependencyHolder => {
                Request::new_with_scheduler_dependency(
                    "deployment".to_string(),
                    inner,
                    EncodedSpan::empty(),
                    SchedulerDependencyClass::UnblocksAncestor,
                )
            },
            TestRequestKind::Independent
            | TestRequestKind::Degradable
            | TestRequestKind::Action
            | TestRequestKind::ControlPlane
            | TestRequestKind::WorkerFailure => {
                if matches!(kind, TestRequestKind::Degradable) {
                    Request::new_with_active_javascript_class(
                        "deployment".to_string(),
                        inner,
                        EncodedSpan::empty(),
                        SchedulerDependencyClass::Independent,
                        ActiveJavascriptClass::Degradable,
                    )
                } else {
                    Request::new("deployment".to_string(), inner, EncodedSpan::empty())
                }
            },
        };
        PendingTestRequest {
            request,
            completion,
            response,
        }
    }

    fn control_plane_request_types() -> Vec<RequestType<SchedulerTestRuntime>> {
        let udf_config = model::udf_config::types::UdfConfig {
            server_version: Version::new(1, 0, 0),
            import_phase_rng_seed: [0; 32],
            import_phase_unix_timestamp: UnixTimestamp::from_nanos(0),
        };
        let module_config = model::config::types::ModuleConfig {
            path: "test.js".parse::<ModulePath>().unwrap(),
            source: model::modules::module_versions::ModuleSource::new(""),
            source_map: None,
            environment: ModuleEnvironment::Isolate,
            node_pool: None,
        };
        let module_path = "test.js".parse::<CanonicalizedModulePath>().unwrap();

        let (analyze_response, analyze_receiver) = oneshot::channel();
        drop(analyze_receiver);
        let (schema_response, schema_receiver) = oneshot::channel();
        drop(schema_receiver);
        let (auth_response, auth_receiver) = oneshot::channel();
        drop(auth_receiver);
        let (app_definitions_response, app_definitions_receiver) = oneshot::channel();
        drop(app_definitions_receiver);

        vec![
            RequestType::Analyze {
                udf_config,
                modules: Arc::new(AnalysisModuleSnapshot::from(BTreeMap::new())),
                to_analyze: module_path,
                environment_variables: BTreeMap::new(),
                cancellation: CancellationSignal::new(),
                response: AnalyzeResponseSender::new(analyze_response, None),
            },
            RequestType::EvaluateSchema {
                cancellation: CancellationSignal::new(),
                schema_bundle: model::modules::module_versions::ModuleSource::new(""),
                source_map: None,
                rng_seed: [0; 32],
                unix_timestamp: UnixTimestamp::from_nanos(0),
                response: schema_response,
            },
            RequestType::EvaluateAuthConfig {
                cancellation: CancellationSignal::new(),
                auth_config_bundle: model::modules::module_versions::ModuleSource::new(""),
                source_map: None,
                environment_variables: BTreeMap::new(),
                response: auth_response,
            },
            RequestType::EvaluateAppDefinitions {
                cancellation: CancellationSignal::new(),
                app_definition: module_config.clone(),
                component_definitions: BTreeMap::new(),
                dependency_graph: Default::default(),
                user_environment_variables: BTreeMap::new(),
                system_env_vars: BTreeMap::new(),
                response: app_definitions_response,
            },
        ]
    }

    struct SchedulerHarness {
        sender: SchedulerQueueSender<SchedulerTestRuntime, Request<SchedulerTestRuntime>>,
        started_sender: mpsc::UnboundedSender<usize>,
        started: mpsc::UnboundedReceiver<usize>,
        pending_scheduler: Option<(
            SchedulerTestRuntime,
            SharedIsolateScheduler<SchedulerTestRuntime, TestIsolateWorker>,
            SchedulerQueueReceiver<SchedulerTestRuntime, Request<SchedulerTestRuntime>>,
            mpsc::UnboundedReceiver<Request<SchedulerTestRuntime>>,
        )>,
        internal_sender: mpsc::UnboundedSender<Request<SchedulerTestRuntime>>,
        scheduler: Option<Box<dyn SpawnHandle>>,
        worker_handles: Arc<Mutex<Vec<IsolateWorkerHandle>>>,
        active_workers: Arc<AtomicUsize>,
        control_plane_lane_enabled: bool,
    }

    impl SchedulerHarness {
        fn new(
            rt: SchedulerTestRuntime,
            max_workers: usize,
            base_worker_capacity: usize,
            max_independent_actions: usize,
            max_percent_per_client: usize,
            queue_capacity: usize,
        ) -> Self {
            Self::new_with_policy(
                rt,
                "scheduler_test",
                max_workers,
                base_worker_capacity,
                max_independent_actions,
                max_percent_per_client,
                queue_capacity,
                None,
                false,
            )
        }

        fn new_control_plane(
            rt: SchedulerTestRuntime,
            max_workers: usize,
            base_worker_capacity: usize,
            max_independent_actions: usize,
            max_percent_per_client: usize,
            queue_capacity: usize,
        ) -> Self {
            let queue_config = IsolateQueueConfig::new(
                Duration::from_millis(10),
                Duration::from_millis(100),
                Duration::from_millis(20),
                Duration::from_secs(1),
                Duration::from_secs(30),
                queue_capacity,
            )
            .unwrap();
            Self::new_with_policy(
                rt,
                "scheduler_test",
                max_workers,
                base_worker_capacity,
                max_independent_actions,
                max_percent_per_client,
                queue_capacity,
                Some(queue_config),
                true,
            )
        }

        #[allow(clippy::too_many_arguments)]
        fn new_with_policy(
            rt: SchedulerTestRuntime,
            pool_name: &'static str,
            max_workers: usize,
            base_worker_capacity: usize,
            max_independent_actions: usize,
            max_percent_per_client: usize,
            queue_capacity: usize,
            queue_config: Option<IsolateQueueConfig>,
            control_plane_lane_enabled: bool,
        ) -> Self {
            let (sender, receiver) = new_scheduler_queue::<_, Request<_>>(
                rt.clone(),
                pool_name,
                queue_capacity,
                max_workers - base_worker_capacity,
                queue_config,
            );
            let (started_sender, started) = mpsc::unbounded_channel();
            let (internal_sender, internal_receiver) = mpsc::unbounded_channel();
            let worker_handles = Arc::new(Mutex::new(Vec::new()));
            let active_workers = Arc::new(AtomicUsize::new(0));
            let scheduler = SharedIsolateScheduler::new(
                rt.clone(),
                TestIsolateWorker {
                    rt: rt.clone(),
                    config: IsolateConfig::new(pool_name, ConcurrencyLimiter::unlimited()),
                    analyze_test_control: None,
                },
                max_workers,
                base_worker_capacity,
                max_independent_actions,
                max_independent_actions,
                worker_handles.clone(),
                max_percent_per_client,
                active_workers.clone(),
                control_plane_lane_enabled,
                0,
            );
            Self {
                sender,
                started_sender,
                started,
                pending_scheduler: Some((rt, scheduler, receiver, internal_receiver)),
                internal_sender,
                scheduler: None,
                worker_handles,
                active_workers,
                control_plane_lane_enabled,
            }
        }

        fn start(&mut self) {
            let (rt, scheduler, receiver, internal_receiver) = self
                .pending_scheduler
                .take()
                .expect("test scheduler started twice");
            self.scheduler =
                Some(rt.spawn("scheduler_test", scheduler.run(receiver, internal_receiver)));
        }

        fn set_concurrency_limiter(&mut self, limiter: ConcurrencyLimiter) {
            self.pending_scheduler
                .as_mut()
                .expect("test scheduler already started")
                .1
                .worker
                .config
                .limiter = limiter;
        }

        fn enqueue(&self, request: Request<SchedulerTestRuntime>) {
            let properties = request.scheduling_properties(self.control_plane_lane_enabled);
            self.sender
                .try_send(request, properties.queue_lane())
                .expect("test queue including dependency reserve is full");
        }

        fn lane_queue_len(&self) -> usize {
            match &self.sender {
                SchedulerQueueSender::LaneDelayControl(sender) => sender.len(),
                SchedulerQueueSender::Legacy(_) => {
                    panic!("lane queue depth requested for legacy scheduler")
                },
            }
        }

        fn enqueue_test(&self, id: usize, kind: TestRequestKind) -> InFlightTestRequest {
            self.enqueue_test_for_client(id, kind, "deployment")
        }

        fn enqueue_internal_test(&self, id: usize) -> InFlightTestRequest {
            self.enqueue_internal_test_for_client(id, "deployment")
        }

        fn enqueue_internal_test_for_client(
            &self,
            id: usize,
            client_id: &str,
        ) -> InFlightTestRequest {
            let PendingTestRequest {
                mut request,
                completion,
                response,
            } = test_request(id, TestRequestKind::Dependency, self.started_sender.clone());
            request.client_id = client_id.to_string();
            self.internal_sender
                .send(request)
                .expect("test internal scheduler queue is closed");
            InFlightTestRequest {
                completion,
                response,
            }
        }

        fn enqueue_test_for_client(
            &self,
            id: usize,
            kind: TestRequestKind,
            client_id: &str,
        ) -> InFlightTestRequest {
            let PendingTestRequest {
                mut request,
                completion,
                response,
            } = test_request(id, kind, self.started_sender.clone());
            request.client_id = client_id.to_string();
            self.enqueue(request);
            InFlightTestRequest {
                completion,
                response,
            }
        }

        async fn next_started(&mut self) -> usize {
            tokio::time::timeout(SCHEDULER_TEST_TIMEOUT, self.started.recv())
                .await
                .expect("scheduler made no progress")
                .expect("fake worker start channel closed")
        }

        async fn shutdown(self) {
            let Self {
                sender,
                internal_sender,
                started_sender,
                started: _,
                pending_scheduler,
                scheduler,
                worker_handles,
                active_workers: _,
                control_plane_lane_enabled: _,
            } = self;
            assert!(
                pending_scheduler.is_none(),
                "test scheduler was never started"
            );
            drop(sender);
            drop(internal_sender);
            drop(started_sender);
            tokio::time::timeout(
                SCHEDULER_TEST_TIMEOUT,
                scheduler.expect("test scheduler was never started").join(),
            )
            .await
            .expect("scheduler did not shut down")
            .expect("scheduler task failed");
            let handles = std::mem::take(&mut *worker_handles.lock());
            for handle in handles {
                tokio::time::timeout(SCHEDULER_TEST_TIMEOUT, shutdown_and_join(handle.handle))
                    .await
                    .expect("fake worker did not shut down")
                    .expect("fake worker task failed");
            }
        }
    }

    fn properties(
        unblocks_ancestor: bool,
        can_block_on_descendant: bool,
        is_isolate_action: bool,
    ) -> RequestSchedulingProperties {
        RequestSchedulingProperties {
            unblocks_ancestor,
            can_block_on_descendant,
            is_isolate_action,
            is_control_plane: false,
            active_javascript_class: if unblocks_ancestor {
                ActiveJavascriptClass::Dependency
            } else {
                ActiveJavascriptClass::Protected
            },
        }
    }

    fn snapshot(
        global_active: ActiveRequestCounts,
        client_active: ActiveRequestCounts,
    ) -> SchedulerStateSnapshot {
        SchedulerStateSnapshot {
            in_progress_counts_by_client: HashMap::from([(
                "deployment".to_string(),
                client_active,
            )]),
            active_counts: global_active,
            max_workers: 6,
            base_worker_capacity: 5,
            control_plane_worker_reserve: 0,
            max_independent_actions: 3,
            max_independent_actions_per_function: 3,
            independent_actions_by_function: HashMap::new(),
            max_workers_per_client: 6,
            base_workers_per_client: 5,
        }
    }

    #[test]
    fn caller_drop_signal_is_shared_and_guard_can_be_disarmed() {
        let signal = CancellationSignal::new();
        let nested_signal = signal.clone();

        CancelExecutionOnDrop(Some(signal.clone())).disarm();
        assert!(!signal.is_cancelled());
        assert!(!nested_signal.is_cancelled());

        drop(CancelExecutionOnDrop(Some(signal.clone())));
        assert!(signal.is_cancelled());
        assert!(nested_signal.is_cancelled());
    }

    #[test]
    fn analysis_cancellation_survives_binding_and_stops_at_unbinding() {
        let early = CancellationSignal::new();
        early.cancel();
        let handle = crate::termination::ExecutionHandle::cooperative();
        let context = handle.push_context(false);
        let registration = early.bind_analysis_execution(handle.clone(), context);
        assert!(handle.check_terminated().is_err());
        drop(registration);

        let late = CancellationSignal::new();
        let handle = crate::termination::ExecutionHandle::cooperative();
        let context = handle.push_context(false);
        let registration = late.bind_analysis_execution(handle.clone(), context.clone());
        drop(registration);
        handle.pop_context(context).unwrap().unwrap();
        handle.push_context(false);
        late.cancel();
        handle.check_terminated().unwrap();
    }

    #[test]
    fn analysis_reservation_outlives_post_dispatch_caller_drop() {
        let tokio = ProdRuntime::init_tokio().expect("failed to create Tokio runtime");
        let rt = ProdRuntime::new(&tokio);
        let scheduler_rt = SchedulerTestRuntime::new(rt.clone());
        rt.block_on("analysis_reservation_caller_drop_test", async move {
            let (path, module) = analysis_module("cancel.js");
            let (completion, completion_receiver) = oneshot::channel();
            let (mut client, mut started) = analysis_test_client(
                scheduler_rt,
                4,
                BTreeMap::from([(path.clone(), completion_receiver)]),
            );
            let admission = QueryAnalysisAdmission::new(1);
            let v8_admission = QueryAnalysisAdmission::new(1);
            client.v8_query_analysis_admission = Some(v8_admission.clone());
            let analyze_client = client.clone();
            let analyze_admission = admission.clone();
            let analyze_task = tokio::spawn(async move {
                analyze_client
                    .analyze(
                        analysis_udf_config(),
                        BTreeMap::from([(path.clone(), module)]),
                        BTreeMap::new(),
                        "deployment".to_string(),
                        Some(analyze_admission),
                    )
                    .await
            });

            tokio::time::timeout(SCHEDULER_TEST_TIMEOUT, started.recv())
                .await
                .expect("analysis request did not reach the worker")
                .expect("analysis worker start channel closed");
            analyze_task.abort();
            assert!(analyze_task
                .await
                .expect_err("canceled analysis task unexpectedly completed")
                .is_cancelled());
            assert!(
                admission.try_acquire_degradable().is_none(),
                "caller cancellation released capacity while analysis was still running"
            );
            assert!(
                v8_admission.try_acquire_degradable().is_none(),
                "caller cancellation released V8 capacity while analysis was still running"
            );

            completion
                .send(Ok(Ok(AnalyzedModule::default())))
                .expect("analysis worker stopped before completion");
            let restored = tokio::time::timeout(SCHEDULER_TEST_TIMEOUT, async {
                loop {
                    if let Some(permit) = admission.try_acquire_degradable() {
                        break permit;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("analysis completion did not restore shared capacity");
            drop(restored);
            drop(
                tokio::time::timeout(SCHEDULER_TEST_TIMEOUT, v8_admission.acquire_analysis())
                    .await
                    .expect("analysis completion did not restore V8 capacity"),
            );
            client
                .shutdown()
                .await
                .expect("analysis client shutdown failed");
        });
    }

    #[test]
    fn v8_degradable_dispatch_retains_capacity_after_caller_drop_and_exempts_dependencies() {
        let tokio = ProdRuntime::init_tokio().unwrap();
        let rt = ProdRuntime::new(&tokio);
        let scheduler_rt = SchedulerTestRuntime::new(rt.clone());
        rt.block_on("v8_dispatch_capacity_test", async move {
            let (mut client, _) = analysis_test_client(scheduler_rt, 4, BTreeMap::new());
            let v8_admission = QueryAnalysisAdmission::new(1);
            client.v8_query_analysis_admission = Some(v8_admission.clone());
            let (started, mut starts) = mpsc::unbounded_channel();
            let PendingTestRequest {
                request,
                completion,
                response,
            } = test_request(1, TestRequestKind::Degradable, started.clone());
            client.send_request(request).unwrap();
            assert_eq!(
                tokio::time::timeout(SCHEDULER_TEST_TIMEOUT, starts.recv())
                    .await
                    .unwrap(),
                Some(1)
            );
            drop(response);

            let rejected = test_request(2, TestRequestKind::Degradable, started.clone());
            let error = client.send_request(rejected.request).unwrap_err();
            assert!(error.is_degradable_query_capacity());
            assert!(v8_admission.try_acquire_degradable().is_none());

            let dependency = test_request(3, TestRequestKind::Dependency, started);
            client.send_request(dependency.request).unwrap();
            assert_eq!(
                tokio::time::timeout(SCHEDULER_TEST_TIMEOUT, starts.recv())
                    .await
                    .unwrap(),
                Some(3)
            );
            dependency.completion.send(()).unwrap();
            dependency.response.await.unwrap().unwrap();

            let mut analysis = Box::pin(v8_admission.acquire_analysis());
            assert!(futures::poll!(&mut analysis).is_pending());
            completion.send(()).unwrap();
            let analysis = tokio::time::timeout(SCHEDULER_TEST_TIMEOUT, analysis)
                .await
                .unwrap();
            assert!(v8_admission.try_acquire_degradable().is_none());
            drop(analysis);
            assert!(v8_admission.try_acquire_degradable().is_some());
            client.shutdown().await.unwrap();
        });
    }

    #[test]
    fn sibling_analysis_reservation_survives_developer_error_cancellation() {
        let tokio = ProdRuntime::init_tokio().expect("failed to create Tokio runtime");
        let rt = ProdRuntime::new(&tokio);
        let scheduler_rt = SchedulerTestRuntime::new(rt.clone());
        rt.block_on(
            "analysis_reservation_sibling_cancellation_test",
            async move {
                let (error_path, error_module) = analysis_module("error.js");
                let (slow_path, slow_module) = analysis_module("slow.js");
                let (error_completion, error_receiver) = oneshot::channel();
                let (slow_completion, slow_receiver) = oneshot::channel();
                let (client, mut started) = analysis_test_client(
                    scheduler_rt,
                    4,
                    BTreeMap::from([
                        (error_path.clone(), error_receiver),
                        (slow_path.clone(), slow_receiver),
                    ]),
                );
                let admission = QueryAnalysisAdmission::new(2);
                let analyze_client = client.clone();
                let analyze_admission = admission.clone();
                let task_error_path = error_path.clone();
                let task_slow_path = slow_path.clone();
                let analyze_task = tokio::spawn(async move {
                    analyze_client
                        .analyze(
                            analysis_udf_config(),
                            BTreeMap::from([
                                (task_error_path, error_module),
                                (task_slow_path, slow_module),
                            ]),
                            BTreeMap::new(),
                            "deployment".to_string(),
                            Some(analyze_admission),
                        )
                        .await
                });

                let mut started_paths = Vec::new();
                for _ in 0..2 {
                    started_paths.push(
                        tokio::time::timeout(SCHEDULER_TEST_TIMEOUT, started.recv())
                            .await
                            .expect("analysis request did not reach the worker")
                            .expect("analysis worker start channel closed"),
                    );
                }
                assert!(started_paths.contains(&error_path));
                assert!(started_paths.contains(&slow_path));

                error_completion
                    .send(Ok(Err(JsError::from_message(
                        "expected analysis failure".to_string(),
                    ))))
                    .expect("error analysis worker stopped before completion");
                let result = analyze_task
                    .await
                    .expect("analysis task failed")
                    .expect("analysis returned a system error");
                assert!(
                    result.is_err(),
                    "analysis unexpectedly ignored developer error"
                );

                let replacement = admission
                    .try_acquire_degradable()
                    .expect("completed error attempt did not restore its capacity");
                assert!(
                    admission.try_acquire_degradable().is_none(),
                    "sibling cancellation released capacity while its worker was still running"
                );

                slow_completion
                    .send(Ok(Ok(AnalyzedModule::default())))
                    .expect("slow analysis worker stopped before completion");
                let restored = tokio::time::timeout(SCHEDULER_TEST_TIMEOUT, async {
                    loop {
                        if let Some(permit) = admission.try_acquire_degradable() {
                            break permit;
                        }
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("canceled sibling completion did not restore shared capacity");
                drop(restored);
                drop(replacement);
                client
                    .shutdown()
                    .await
                    .expect("analysis client shutdown failed");
            },
        );
    }

    #[test]
    fn dependency_and_descendant_capability_are_independent() {
        assert_eq!(properties(false, false, false).as_label(), "independent");
        assert_eq!(
            properties(false, true, false).as_label(),
            "descendant_holder"
        );
        assert_eq!(properties(true, false, false).as_label(), "dependency");
        assert_eq!(
            properties(true, true, false).as_label(),
            "dependency_descendant_holder"
        );
    }

    #[test]
    fn exact_backend_control_plane_variants_use_the_lane_only_when_enabled() {
        let requests = control_plane_request_types();
        assert_eq!(requests.len(), 5);
        for inner in requests {
            assert!(inner.is_control_plane());
            let request = Request::new("deployment".to_string(), inner, EncodedSpan::empty());
            assert!(request.is_response_closed());
            let enabled = request.scheduling_properties(true);
            assert_eq!(
                enabled.active_javascript_class,
                ActiveJavascriptClass::ControlPlane
            );
            assert_eq!(enabled.queue_lane(), IsolateQueueLane::ControlPlane);
            assert_eq!(enabled.as_label(), "control_plane");
            assert!(!enabled.can_block_on_descendant);
            assert!(!enabled.is_isolate_action);

            let disabled = request.scheduling_properties(false);
            assert_eq!(disabled.queue_lane(), IsolateQueueLane::Ordinary);
            assert_eq!(disabled.as_label(), "independent");
        }
    }

    #[test]
    #[should_panic(expected = "control-plane isolate requests must not unblock an ancestor")]
    fn control_plane_request_rejects_dependency_ancestry() {
        let inner = control_plane_request_types()
            .pop()
            .expect("control-plane request fixture must not be empty");
        let _ = Request::new_with_scheduler_dependency(
            "deployment".to_string(),
            inner,
            EncodedSpan::empty(),
            SchedulerDependencyClass::UnblocksAncestor,
        );
    }

    #[test]
    fn enabled_control_plane_configuration_requires_lane_policy_and_bounded_values() {
        let valid = || {
            validate_control_plane_lane_config(
                true,
                16,
                Duration::from_secs(30),
                2000,
                Duration::from_secs(5),
                true,
                4,
            )
        };
        assert!(valid().is_ok());
        assert!(validate_control_plane_lane_config(
            true,
            16,
            Duration::from_secs(30),
            16,
            Duration::from_secs(5),
            true,
            4,
        )
        .is_err());
        assert!(validate_control_plane_lane_config(
            false,
            1,
            Duration::from_millis(1),
            1,
            Duration::from_secs(5),
            false,
            4,
        )
        .is_ok());
        assert!(validate_control_plane_lane_config(
            false,
            1,
            Duration::from_millis(1),
            1,
            Duration::from_secs(5),
            false,
            0,
        )
        .is_err());
        assert!(validate_control_plane_lane_config(
            true,
            16,
            Duration::from_secs(30),
            2000,
            Duration::from_secs(5),
            false,
            4,
        )
        .is_err());
        assert!(validate_control_plane_lane_config(
            true,
            3,
            Duration::from_secs(30),
            2000,
            Duration::from_secs(5),
            true,
            4,
        )
        .is_err());
        assert!(validate_control_plane_lane_config(
            true,
            2001,
            Duration::from_secs(30),
            2000,
            Duration::from_secs(5),
            true,
            4,
        )
        .is_err());
        assert!(validate_control_plane_lane_config(
            true,
            16,
            Duration::from_secs(5),
            2000,
            Duration::from_secs(5),
            true,
            4,
        )
        .is_err());
    }

    #[test]
    fn external_permit_notification_at_deadline_is_rejected() {
        let tokio = ProdRuntime::init_tokio().expect("failed to create Tokio runtime");
        let rt = ProdRuntime::new(&tokio);
        rt.clone()
            .block_on("external_permit_deadline_tie_test", async move {
                let clock = SchedulerTestRuntime::new(rt);
                let limiter = ConcurrencyLimiter::new(1);
                let held = limiter.acquire(Arc::new("active".to_owned()), false).await;
                let deadline = clock.monotonic_now() + Duration::from_secs(60);
                let (started, _started_receiver) = mpsc::unbounded_channel();
                let PendingTestRequest {
                    request,
                    completion: _completion,
                    response: _response,
                } = test_request(1, TestRequestKind::Independent, started);
                let mut wait = Box::pin(wait_for_external_permit(
                    clock.clone(),
                    limiter.clone(),
                    request,
                    deadline,
                    None,
                ));
                assert!(futures::poll!(wait.as_mut()).is_pending());

                clock.advance(Duration::from_secs(60));
                drop(held);
                assert!(matches!(
                    futures::poll!(wait.as_mut()),
                    std::task::Poll::Ready(PendingExternalPermit {
                        outcome: ExternalPermitWaitOutcome::DeadlineElapsed,
                        ..
                    })
                ));
                assert_eq!(limiter.active_permits(), 0);
            });
    }

    #[test]
    fn control_plane_uses_shared_base_and_not_action_or_dependency_reserve() {
        let active = ActiveRequestCounts {
            total: 5,
            independent_actions: 3,
            control_plane: 0,
        };
        let state = snapshot(active, active);
        let control_plane = RequestSchedulingProperties {
            unblocks_ancestor: false,
            can_block_on_descendant: false,
            is_isolate_action: false,
            is_control_plane: true,
            active_javascript_class: ActiveJavascriptClass::Protected,
        };
        assert_eq!(control_plane.queue_lane(), IsolateQueueLane::ControlPlane);
        assert!(!state.can_start_request(control_plane, "deployment", None));
        assert!(state.can_start_request(properties(true, false, false), "deployment", None));

        let mut counts = ActiveRequestCounts::default();
        counts.increment(control_plane);
        assert_eq!(counts.total, 1);
        assert_eq!(counts.independent_actions, 0);
    }

    #[test]
    fn total_base_occupancy_preserves_dependency_overflow() {
        // Four dependencies and one root occupy all five shared base slots.
        let active = ActiveRequestCounts {
            total: 5,
            independent_actions: 0,
            control_plane: 0,
        };
        let state = snapshot(active, active);
        assert!(!state.can_start_request(properties(false, false, false), "deployment", None));
        assert!(state.can_start_request(properties(true, false, false), "deployment", None));
        assert!(state.dependency_dispatch_uses_reserve());
    }

    #[test]
    fn dependencies_use_base_before_overflow() {
        let active = ActiveRequestCounts {
            total: 4,
            independent_actions: 0,
            control_plane: 0,
        };
        let state = snapshot(active, active);
        assert!(state.can_start_request(properties(false, false, false), "deployment", None));
        assert!(state.can_start_request(properties(true, false, false), "deployment", None));
        assert!(!state.dependency_dispatch_uses_reserve());
    }

    #[test]
    fn total_capacity_blocks_every_request_class() {
        let active = ActiveRequestCounts {
            total: 6,
            independent_actions: 0,
            control_plane: 0,
        };
        let state = snapshot(active, active);
        assert!(!state.can_start_request(properties(false, false, false), "deployment", None));
        assert!(!state.can_start_request(properties(true, false, false), "deployment", None));
    }

    #[test]
    fn deployment_worker_reserve_preserves_ordinary_and_dependency_limits() {
        let counts = ActiveRequestCounts {
            total: 4,
            independent_actions: 0,
            control_plane: 0,
        };
        let mut state = snapshot(counts, counts);
        state.control_plane_worker_reserve = 1;
        let ordinary = properties(false, false, false);
        let mut deployment = ordinary;
        deployment.is_control_plane = true;
        assert!(!state.can_start_request(ordinary, "deployment", None));
        assert!(state.can_start_request(deployment, "deployment", None));
        // An occupied deployment reserve must not leave another slot idle.
        state.active_counts.control_plane = 1;
        state
            .in_progress_counts_by_client
            .get_mut("deployment")
            .unwrap()
            .control_plane = 1;
        assert!(state.can_start_request(ordinary, "deployment", None));
        state.active_counts.total = state.base_worker_capacity;
        assert!(!state.can_start_request(deployment, "deployment", None));
        assert!(state.can_start_request(properties(true, false, false), "deployment", None));
        state.active_counts.total = state.max_workers;
        assert!(!state.can_start_request(properties(true, false, false), "deployment", None));
    }

    #[test]
    fn per_client_capacity_handles_large_worker_totals_without_overflow() {
        assert_eq!(
            per_client_worker_capacity(usize::MAX, 50),
            usize::MAX.div_ceil(2)
        );
        assert_eq!(per_client_worker_capacity(usize::MAX, 100), usize::MAX);
        assert_eq!(
            per_client_worker_capacity(usize::MAX, usize::MAX),
            usize::MAX
        );
    }

    #[test]
    fn context_cache_capacity_is_bounded_by_worker_structure() {
        assert_eq!(context_cache_capacity(56, 6, None).unwrap(), 336);
        assert_eq!(context_cache_capacity(56, 8, None).unwrap(), 448);
        assert_eq!(context_cache_capacity(56, 8, Some(224)).unwrap(), 224);
        assert!(context_cache_capacity(56, 8, Some(0)).is_err());
        assert!(context_cache_capacity(56, 8, Some(449)).is_err());
        assert!(context_cache_capacity(usize::MAX, 8, None).is_err());
    }

    #[test]
    fn per_client_capacity_uses_total_occupancy() {
        let global = ActiveRequestCounts {
            total: 4,
            independent_actions: 0,
            control_plane: 0,
        };
        let client = ActiveRequestCounts {
            total: 2,
            independent_actions: 0,
            control_plane: 0,
        };
        let mut state = snapshot(global, client);
        state.base_workers_per_client = 2;
        state.max_workers_per_client = 3;
        assert!(!state.can_start_request(properties(false, false, false), "deployment", None));
        assert!(state.can_start_request(properties(true, false, false), "deployment", None));
        assert!(!state.dependency_dispatch_uses_reserve());

        let client_at_total = ActiveRequestCounts {
            total: 3,
            independent_actions: 0,
            control_plane: 0,
        };
        let mut state = snapshot(global, client_at_total);
        state.base_workers_per_client = 2;
        state.max_workers_per_client = 3;
        assert!(!state.can_start_request(properties(false, false, false), "deployment", None));
        assert!(!state.can_start_request(properties(true, false, false), "deployment", None));
    }

    #[test]
    fn reusable_request_prefers_exact_affinity_and_uses_idle_workers_on_misses() {
        for udf_type in [
            UdfType::Query,
            UdfType::Mutation,
            UdfType::Action,
            UdfType::HttpAction,
        ] {
            let tokio = ProdRuntime::init_tokio().expect("failed to create Tokio runtime");
            let rt = ProdRuntime::new(&tokio);
            let scheduler_rt = SchedulerTestRuntime::new(rt);
            let worker_handles = Arc::new(Mutex::new(Vec::new()));
            let mut scheduler = SharedIsolateScheduler::new(
                scheduler_rt.clone(),
                TestIsolateWorker {
                    rt: scheduler_rt.clone(),
                    config: IsolateConfig::new("scheduler_test", ConcurrencyLimiter::unlimited()),
                    analyze_test_control: None,
                },
                2,
                2,
                1,
                1,
                worker_handles,
                100,
                Arc::new(AtomicUsize::new(0)),
                false,
                0,
            );
            let (worker_sender, _worker_receiver) = mpsc::channel(1);
            scheduler.worker_senders.push(worker_sender);
            let (second_sender, _second_receiver) = mpsc::channel(1);
            scheduler.worker_senders.push(second_sender);
            let cached_contexts = CachedContexts::new_for_test([(
                ReusableContextKind::DatabaseUdf,
                CanonicalizedComponentModulePath {
                    component: ComponentId::Root,
                    module_path: "unrelated.js".parse().expect("invalid test module path"),
                },
            )]);
            scheduler.available_workers.insert(
                "deployment".to_string(),
                VecDeque::from([IdleWorkerState {
                    worker_id: 0,
                    last_used_ts: scheduler_rt.monotonic_now(),
                    info: IdleWorkerInfo { cached_contexts },
                }]),
            );
            let module = CanonicalizedComponentModulePath {
                component: ComponentId::Root,
                module_path: "matching.js".parse().unwrap(),
            };
            let PendingTestRequest { mut request, .. } = test_request(
                1,
                if matches!(udf_type, UdfType::Action | UdfType::HttpAction) {
                    TestRequestKind::Action
                } else {
                    TestRequestKind::Independent
                },
                mpsc::unbounded_channel().0,
            );
            let RequestType::Test {
                reusable_udf_type,
                context_module,
                ..
            } = &mut request.inner
            else {
                unreachable!()
            };
            *reusable_udf_type = Some(udf_type);
            *context_module = Some(module.clone());
            let context_kind = request.reusable_context_kind().unwrap();

            let selection = scheduler.get_worker(&request);
            assert_eq!(selection.worker_id, 0);
            assert_eq!(
                selection.context_affinity,
                Some((
                    context_kind,
                    if *common::knobs::ISOLATE_CONTEXT_CACHE_CAPACITY_PLACEMENT {
                        SchedulerContextAffinityOutcome::RetentionCapacity
                    } else {
                        SchedulerContextAffinityOutcome::SameClientWorker
                    },
                ))
            );
            assert!(selection.miss_placement.is_some());
            assert!(selection.non_reusing_action_placement.is_none());

            scheduler.available_workers.insert(
                "deployment".to_string(),
                VecDeque::from([
                    IdleWorkerState {
                        worker_id: 0,
                        last_used_ts: scheduler_rt.monotonic_now(),
                        info: IdleWorkerInfo {
                            cached_contexts: CachedContexts::new_for_test([]),
                        },
                    },
                    IdleWorkerState {
                        worker_id: 1,
                        last_used_ts: scheduler_rt.monotonic_now(),
                        info: IdleWorkerInfo {
                            cached_contexts: CachedContexts::new_for_test([(context_kind, module)]),
                        },
                    },
                ]),
            );
            let selection = scheduler.get_worker(&request);
            assert_eq!(selection.worker_id, 1);
            assert_eq!(
                selection.context_affinity,
                Some((context_kind, SchedulerContextAffinityOutcome::Hit))
            );
            assert!(selection.miss_placement.is_none());
            assert!(selection.non_reusing_action_placement.is_none());
            assert_eq!(
                scheduler.available_workers["deployment"]
                    .front()
                    .unwrap()
                    .worker_id,
                0
            );
        }
    }

    #[test]
    fn non_reusing_action_placement_preserves_warm_workers_and_mru_fallback() {
        let tokio = ProdRuntime::init_tokio().expect("failed to create Tokio runtime");
        let rt = ProdRuntime::new(&tokio);
        for (populated, action_worker, placement) in [
            (
                [true, false, false],
                1,
                NonReusingActionPlacement::PreferredEmpty,
            ),
            ([false, true, false], 0, NonReusingActionPlacement::MruEmpty),
            (
                [true, true, true],
                0,
                NonReusingActionPlacement::MruFallback,
            ),
        ] {
            for kind in [
                TestRequestKind::Action,
                TestRequestKind::Independent,
                TestRequestKind::ControlPlane,
            ] {
                for dependency in [false, true] {
                    if dependency && !matches!(kind, TestRequestKind::Action) {
                        continue;
                    }
                    let scheduler_rt = SchedulerTestRuntime::new(rt.clone());
                    let mut harness = SchedulerHarness::new(scheduler_rt.clone(), 6, 5, 2, 100, 64);
                    let (_, mut scheduler, ..) = harness.pending_scheduler.take().unwrap();
                    let module = CanonicalizedComponentModulePath {
                        component: ComponentId::Root,
                        module_path: "matching.js".parse().unwrap(),
                    };
                    let mut receivers = Vec::new();
                    for worker_id in 0..5 {
                        let (sender, receiver) = mpsc::channel(1);
                        scheduler.worker_senders.push(sender);
                        receivers.push(receiver);
                        let cache = CachedContexts::new_for_test(
                            [
                                ReusableContextKind::DatabaseUdf,
                                ReusableContextKind::Action,
                                ReusableContextKind::HttpAction,
                            ]
                            .into_iter()
                            .enumerate()
                            .filter(|(position, _)| {
                                worker_id < 3 && populated[worker_id] && *position == worker_id
                            })
                            .map(|(_, kind)| (kind, module.clone())),
                        );
                        if worker_id == 4 {
                            // An empty mirror on a busy worker is not a placement candidate.
                            scheduler
                                .active_contexts
                                .insert(worker_id, ("deployment".into(), cache));
                            continue;
                        }
                        scheduler
                            .available_workers
                            .entry(
                                if worker_id == 3 {
                                    "other_client"
                                } else {
                                    "deployment"
                                }
                                .into(),
                            )
                            .or_default()
                            .push_back(IdleWorkerState {
                                worker_id,
                                last_used_ts: scheduler_rt.monotonic_now(),
                                info: IdleWorkerInfo {
                                    cached_contexts: cache,
                                },
                            });
                    }
                    let PendingTestRequest { mut request, .. } =
                        test_request(1, kind, mpsc::unbounded_channel().0);
                    if dependency {
                        request = Request::new_with_scheduler_dependency(
                            request.client_id,
                            request.inner,
                            request.parent_trace,
                            SchedulerDependencyClass::UnblocksAncestor,
                        );
                    }
                    let selection = scheduler.get_worker(&request);
                    let is_action = matches!(kind, TestRequestKind::Action);
                    let expected_worker = if is_action { action_worker } else { 0 };
                    assert_eq!(selection.worker_id, expected_worker);
                    assert_eq!(
                        scheduler.worker_senders.len(),
                        5,
                        "idle fallback created a worker"
                    );
                    assert!(harness.worker_handles.lock().is_empty());
                    assert!(selection.context_affinity.is_none());
                    assert!(selection.miss_placement.is_none());
                    assert_eq!(
                        selection.non_reusing_action_placement,
                        is_action.then_some(placement)
                    );
                    assert_eq!(
                        scheduler.available_workers["deployment"]
                            .iter()
                            .map(|worker| worker.worker_id)
                            .collect::<Vec<_>>(),
                        (0..3)
                            .filter(|worker| *worker != expected_worker)
                            .collect::<Vec<_>>()
                    );
                    assert_eq!(
                        scheduler.available_workers["other_client"]
                            .front()
                            .unwrap()
                            .worker_id,
                        3
                    );

                    if is_action && populated == [true, false, false] {
                        // The action remains on its selected worker while a query can still
                        // use the only warm copy, even with an empty worker also available.
                        let PendingTestRequest { mut request, .. } = test_request(
                            2,
                            TestRequestKind::Independent,
                            mpsc::unbounded_channel().0,
                        );
                        let RequestType::Test {
                            reusable_udf_type,
                            context_module,
                            ..
                        } = &mut request.inner
                        else {
                            unreachable!()
                        };
                        *reusable_udf_type = Some(UdfType::Query);
                        *context_module = Some(module);
                        let query = scheduler.get_worker(&request);
                        assert_eq!(query.worker_id, 0);
                        assert_eq!(
                            query.context_affinity,
                            Some((
                                ReusableContextKind::DatabaseUdf,
                                SchedulerContextAffinityOutcome::Hit
                            ))
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn action_cap_does_not_cap_queries_or_dependency_actions() {
        let active = ActiveRequestCounts {
            total: 3,
            independent_actions: 3,
            control_plane: 0,
        };
        let state = snapshot(active, active);
        assert!(!state.can_start_request(properties(false, true, true), "deployment", None));
        assert!(state.can_start_request(properties(false, true, false), "deployment", None));
        assert!(state.can_start_request(properties(true, true, true), "deployment", None));
    }

    #[test]
    fn action_function_cap_counts_pending_starts_and_isolates_components_and_clients() {
        let tokio = ProdRuntime::init_tokio().unwrap();
        let rt = SchedulerTestRuntime::new(ProdRuntime::new(&tokio));
        let mut harness = SchedulerHarness::new(rt, 8, 7, 6, 100, 8);
        let scheduler = &mut harness.pending_scheduler.as_mut().unwrap().1;
        scheduler.max_independent_actions_per_function = 1;
        let mut first = test_request(1, TestRequestKind::Action, harness.started_sender.clone());
        let key = first.request.independent_action_key().unwrap();
        scheduler.reserve_pending_permit(&first.request);
        let state = scheduler.state_snapshot();
        let properties = first.request.scheduling_properties(false);
        assert!(
            state
                .request_eligibility(properties, "deployment", Some(&key))
                .independent_action_function_cap
        );
        assert!(
            !state
                .request_eligibility(properties, "deployment", Some(&key))
                .independent_action_cap
        );
        for other in [
            IndependentActionKey {
                client_id: "other".into(),
                ..key.clone()
            },
            IndependentActionKey {
                function: CanonicalizedComponentFunctionPath {
                    component: "child".parse().unwrap(),
                    ..key.function.clone()
                },
                ..key.clone()
            },
            IndependentActionKey {
                function: CanonicalizedComponentFunctionPath {
                    udf_path: "test:other".parse().unwrap(),
                    ..key.function.clone()
                },
                ..key.clone()
            },
        ] {
            assert!(state.can_start_request(properties, &other.client_id, Some(&other)));
        }
        scheduler.release_pending_permit(&first.request);
        assert!(scheduler.independent_actions_by_function.is_empty());
        // Dependency status, not function name, grants the exemption.
        first.request.scheduler_dependency = SchedulerDependencyClass::UnblocksAncestor;
        assert!(first.request.independent_action_key().is_none());
    }

    #[test]
    fn action_function_cap_isolates_http_routes_within_the_global_cap() {
        let tokio = ProdRuntime::init_tokio().unwrap();
        let rt = SchedulerTestRuntime::new(ProdRuntime::new(&tokio));
        let mut harness = SchedulerHarness::new(rt, 4, 3, 2, 100, 8);
        let started = harness.started_sender.clone();
        let http_request = |id, route| {
            let mut pending = test_request(id, TestRequestKind::Action, started.clone());
            let RequestType::Test {
                action_function,
                http_route,
                ..
            } = &mut pending.request.inner
            else {
                unreachable!()
            };
            action_function.udf_path = "http:default".parse().unwrap();
            *http_route = route;
            pending
        };
        let bulk_route = HttpActionRoute {
            method: RoutableMethod::Get,
            path: "/bulk/*".into(),
            matched: true,
        };
        let bulk = http_request(1, Some(bulk_route.clone()));
        let same_route = http_request(2, Some(bulk_route.clone()));
        let auth = http_request(
            3,
            Some(HttpActionRoute {
                path: "/session/*".into(),
                ..bulk_route.clone()
            }),
        );
        let other_method = http_request(
            4,
            Some(HttpActionRoute {
                method: RoutableMethod::Post,
                ..bulk_route
            }),
        );
        let unmatched = http_request(5, None);
        let another_unmatched = http_request(6, None);
        let scheduler = &mut harness.pending_scheduler.as_mut().unwrap().1;
        scheduler.max_independent_actions_per_function = 1;
        let properties = bulk.request.scheduling_properties(false);
        let eligible = |state: &SchedulerStateSnapshot, pending: &PendingTestRequest| {
            state.can_start_request(
                properties,
                "deployment",
                pending.request.independent_action_key().as_ref(),
            )
        };

        scheduler.reserve_pending_permit(&bulk.request);
        let state = scheduler.state_snapshot();
        assert!(!eligible(&state, &same_route));
        assert!(eligible(&state, &auth));
        assert!(eligible(&state, &other_method));
        assert!(eligible(&state, &unmatched));

        scheduler.reserve_pending_permit(&auth.request);
        assert!(!eligible(&scheduler.state_snapshot(), &other_method));
        scheduler.release_pending_permit(&bulk.request);
        assert!(eligible(&scheduler.state_snapshot(), &same_route));
        scheduler.release_pending_permit(&auth.request);

        scheduler.reserve_pending_permit(&unmatched.request);
        let state = scheduler.state_snapshot();
        assert!(!eligible(&state, &another_unmatched));
        assert!(eligible(&state, &auth));
        scheduler.release_pending_permit(&unmatched.request);
        assert!(scheduler.independent_actions_by_function.is_empty());
    }

    #[test]
    fn action_function_cap_skips_blocked_work_and_releases_completed_workers() {
        for (lane_aware, http_routes) in
            [(false, false), (true, false), (false, true), (true, true)]
        {
            let tokio = ProdRuntime::init_tokio().unwrap();
            let rt = ProdRuntime::new(&tokio);
            let scheduler_rt = SchedulerTestRuntime::new(rt.clone());
            rt.block_on("action_function_cap", async move {
                let queue_config = lane_aware.then(|| {
                    IsolateQueueConfig::new(
                        Duration::from_secs(1),
                        Duration::from_secs(1),
                        Duration::from_secs(2),
                        Duration::from_secs(30),
                        Duration::from_secs(60),
                        1,
                    )
                    .unwrap()
                });
                let mut harness = SchedulerHarness::new_with_policy(
                    scheduler_rt,
                    "scheduler_test",
                    5,
                    4,
                    3,
                    100,
                    8,
                    queue_config,
                    false,
                );
                harness
                    .pending_scheduler
                    .as_mut()
                    .unwrap()
                    .1
                    .max_independent_actions_per_function = 1;
                harness.start();
                let enqueue_action = |harness: &SchedulerHarness, id, name: &str| {
                    let PendingTestRequest {
                        mut request,
                        completion,
                        response,
                    } = test_request(id, TestRequestKind::Action, harness.started_sender.clone());
                    let RequestType::Test {
                        action_function,
                        http_route,
                        ..
                    } = &mut request.inner
                    else {
                        unreachable!()
                    };
                    if http_routes {
                        action_function.udf_path = "http:default".parse().unwrap();
                        *http_route = Some(HttpActionRoute {
                            method: RoutableMethod::Get,
                            path: format!("/{name}/*"),
                            matched: true,
                        });
                    } else {
                        action_function.udf_path = format!("test:{name}").parse().unwrap();
                    }
                    harness.enqueue(request);
                    InFlightTestRequest {
                        completion,
                        response,
                    }
                };
                let first = enqueue_action(&harness, 1, "action");
                assert_eq!(harness.next_started().await, 1);
                let blocked = enqueue_action(&harness, 2, "action");
                let other = enqueue_action(&harness, 3, "other");
                assert_eq!(harness.next_started().await, 3);
                let query = harness.enqueue_test(4, TestRequestKind::Independent);
                assert_eq!(harness.next_started().await, 4);
                let PendingTestRequest {
                    mut request,
                    completion,
                    response,
                } = test_request(5, TestRequestKind::Action, harness.started_sender.clone());
                request.scheduler_dependency = SchedulerDependencyClass::UnblocksAncestor;
                request.active_javascript_class = ActiveJavascriptClass::Dependency;
                harness.enqueue(request);
                let dependency = InFlightTestRequest {
                    completion,
                    response,
                };
                assert_eq!(harness.next_started().await, 5);
                dependency.complete().await;
                query.complete().await;
                other.complete().await;
                first.complete().await;
                assert_eq!(harness.next_started().await, 2);
                blocked.complete().await;
                harness.shutdown().await;
            });
        }
    }

    #[test]
    fn action_function_cap_releases_canceled_and_expired_permit_waits() {
        for lane_aware in [false, true] {
            for cancel in [false, true] {
                let tokio = ProdRuntime::init_tokio().unwrap();
                let rt = ProdRuntime::new(&tokio);
                let clock = SchedulerTestRuntime::new(rt.clone());
                rt.block_on("action_function_cap_permit_cleanup", async move {
                    let limiter = ConcurrencyLimiter::new(1);
                    let held = limiter.acquire(Arc::new("active".to_owned()), false).await;
                    let hard_max_age = Duration::from_secs(30);
                    let queue_config = lane_aware.then(|| {
                        IsolateQueueConfig::new(
                            Duration::from_secs(1),
                            Duration::from_secs(1),
                            Duration::from_secs(2),
                            hard_max_age,
                            Duration::from_secs(60),
                            1,
                        )
                        .unwrap()
                    });
                    let mut harness = SchedulerHarness::new_with_policy(
                        clock.clone(),
                        "scheduler_test",
                        4,
                        3,
                        2,
                        100,
                        8,
                        queue_config,
                        false,
                    );
                    harness.set_concurrency_limiter(limiter.clone());
                    harness
                        .pending_scheduler
                        .as_mut()
                        .unwrap()
                        .1
                        .max_independent_actions_per_function = 1;
                    let InFlightTestRequest {
                        mut completion,
                        response,
                    } = harness.enqueue_test(1, TestRequestKind::Action);
                    let (scheduler_rt, scheduler, receiver, internal_receiver) =
                        harness.pending_scheduler.take().unwrap();
                    let mut scheduler_run = Box::pin(scheduler.run(receiver, internal_receiver));
                    assert!(futures::poll!(scheduler_run.as_mut()).is_pending());
                    assert_eq!(
                        limiter.waiting_permits(
                            ActiveJavascriptClass::Protected,
                            ConcurrencyPermitPhase::Initial,
                        ),
                        1,
                    );

                    if cancel {
                        drop(response);
                        assert!(futures::poll!(scheduler_run.as_mut()).is_pending());
                        tokio::time::timeout(SCHEDULER_TEST_TIMEOUT, completion.closed())
                            .await
                            .expect("canceled action retained its pending reservation");
                        drop(held);
                    } else {
                        // Wake acquisition after the absolute deadline. The pending
                        // action must release both its grant and function reservation.
                        clock.advance(
                            hard_max_age.max(*CODEL_QUEUE_IDLE_EXPIRATION_MILLIS)
                                + Duration::from_millis(1),
                        );
                        drop(held);
                        assert!(futures::poll!(scheduler_run.as_mut()).is_pending());
                        let error = tokio::time::timeout(SCHEDULER_TEST_TIMEOUT, response)
                            .await
                            .expect("action permit wait did not expire")
                            .expect("expired action response dropped")
                            .expect_err("expired action unexpectedly succeeded");
                        assert!(error.is_rejected_before_execution());
                        assert_eq!(error.short_msg(), "InitialPermitTimeoutError");
                    }
                    assert_eq!(limiter.active_permits(), 0);

                    let next = harness.enqueue_test(2, TestRequestKind::Action);
                    harness.scheduler = Some(scheduler_rt.spawn("scheduler_test", scheduler_run));
                    assert_eq!(harness.next_started().await, 2);
                    next.complete().await;
                    harness.shutdown().await;
                    assert_eq!(limiter.active_permits(), 0);
                });
            }
        }
    }

    #[test]
    fn zero_workers_are_rejected_at_construction() {
        let tokio = ProdRuntime::init_tokio().expect("failed to create Tokio runtime");
        let rt = ProdRuntime::new(&tokio);
        let isolate_worker = crate::isolate_worker::FunctionRunnerIsolateWorker::new(
            rt.clone(),
            IsolateConfig::new("zero_worker_test", ConcurrencyLimiter::unlimited()),
        );
        let Err(error) = super::IsolateClient::new(rt, 100, 0, isolate_worker) else {
            panic!("zero-worker isolate client unexpectedly succeeded")
        };
        assert!(error.to_string().contains("greater than zero"));
    }

    #[test]
    fn worker_allocation_starts_empty_and_tracks_worker_creation() {
        let tokio = ProdRuntime::init_tokio().expect("failed to create Tokio runtime");
        let rt = ProdRuntime::new(&tokio);
        let scheduler_rt = SchedulerTestRuntime::new(rt.clone());
        rt.block_on("worker_allocation_test", async move {
            let mut harness = SchedulerHarness::new_with_policy(
                scheduler_rt,
                "worker_allocation_test",
                2,
                2,
                2,
                100,
                64,
                None,
                false,
            );
            assert!(harness.worker_handles.lock().is_empty());
            harness.start();

            let first = harness.enqueue_test(1, TestRequestKind::Independent);
            assert_eq!(harness.next_started().await, 1);
            assert_eq!(harness.worker_handles.lock().len(), 1);

            let second = harness.enqueue_test(2, TestRequestKind::Independent);
            assert_eq!(harness.next_started().await, 2);
            assert_eq!(harness.worker_handles.lock().len(), 2);

            first.complete().await;
            second.complete().await;
            harness.shutdown().await;
        });
    }

    #[test]
    fn congested_scheduler_preserves_worker_and_queue_dependency_reserves() {
        let tokio = ProdRuntime::init_tokio().expect("failed to create Tokio runtime");
        let rt = ProdRuntime::new(&tokio);
        let scheduler_rt = SchedulerTestRuntime::new(rt.clone());
        rt.block_on("scheduler_congested_reserve_test", async move {
            let mut harness = SchedulerHarness::new(scheduler_rt, 3, 2, 1, 100, 2);
            let action = harness.enqueue_test(1, TestRequestKind::Action);
            let occupying_independent = harness.enqueue_test(2, TestRequestKind::Independent);
            harness.start();
            let mut initially_started =
                [harness.next_started().await, harness.next_started().await];
            initially_started.sort_unstable();
            assert_eq!(initially_started, [1, 2]);

            let older_independent = harness.enqueue_test(3, TestRequestKind::Independent);
            let newer_independent = harness.enqueue_test(4, TestRequestKind::Independent);
            let dependency = harness.enqueue_test(5, TestRequestKind::DependencyHolder);

            // Both shared base worker slots and both base queue slots are full.
            // The dependency uses the extra queue and worker capacities.
            assert_eq!(harness.next_started().await, 5);
            dependency.complete().await;
            action.complete().await;
            let next = harness.next_started().await;
            if next == 3 {
                older_independent.complete().await;
                assert_eq!(harness.next_started().await, 4);
                newer_independent.complete().await;
            } else {
                assert_eq!(next, 4);
                newer_independent.complete().await;
                assert_eq!(harness.next_started().await, 3);
                older_independent.complete().await;
            }
            occupying_independent.complete().await;

            harness.shutdown().await;
        });
    }

    #[test]
    fn dependencies_use_shared_base_capacity() {
        let tokio = ProdRuntime::init_tokio().expect("failed to create Tokio runtime");
        let rt = ProdRuntime::new(&tokio);
        let scheduler_rt = SchedulerTestRuntime::new(rt.clone());
        rt.block_on("scheduler_dependency_borrow_test", async move {
            let mut harness = SchedulerHarness::new(scheduler_rt, 3, 2, 2, 100, 64);
            let first = harness.enqueue_test(1, TestRequestKind::Dependency);
            let second = harness.enqueue_test(2, TestRequestKind::Dependency);
            let third = harness.enqueue_test(3, TestRequestKind::Dependency);
            harness.start();

            // This test checks that all three requests are admitted before any
            // completes. Separate worker threads can report their starts in any order.
            let mut started = [
                harness.next_started().await,
                harness.next_started().await,
                harness.next_started().await,
            ];
            started.sort_unstable();
            assert_eq!(started, [1, 2, 3]);

            first.complete().await;
            second.complete().await;
            third.complete().await;
            harness.shutdown().await;
        });
    }

    #[test]
    fn internal_nested_callback_uses_physical_reserve() {
        let tokio = ProdRuntime::init_tokio().expect("failed to create Tokio runtime");
        let rt = ProdRuntime::new(&tokio);
        let scheduler_rt = SchedulerTestRuntime::new(rt.clone());
        rt.block_on("scheduler_internal_reserve_test", async move {
            let mut harness = SchedulerHarness::new(scheduler_rt, 2, 1, 1, 100, 64);
            let parent = harness.enqueue_test(1, TestRequestKind::Action);
            harness.start();
            assert_eq!(harness.next_started().await, 1);

            // Internal nested UDF callbacks use upstream's priority queue, but
            // consume the same physical reserve as externally propagated
            // dependency callbacks.
            let dependency = harness.enqueue_internal_test(2);
            assert_eq!(harness.next_started().await, 2);

            dependency.complete().await;
            parent.complete().await;
            harness.shutdown().await;
        });
    }

    #[test]
    fn internal_callbacks_skip_canceled_and_per_client_ineligible_entries() {
        let tokio = ProdRuntime::init_tokio().expect("failed to create Tokio runtime");
        let rt = ProdRuntime::new(&tokio);
        let scheduler_rt = SchedulerTestRuntime::new(rt.clone());
        rt.block_on("scheduler_internal_eligibility_test", async move {
            // T=4 and 50% give each client a total of two and a shared base
            // of one. Client A starts at its total while one physical reserve
            // slot remains usable by a Client B descendant.
            let mut harness = SchedulerHarness::new(scheduler_rt, 4, 3, 3, 50, 64);
            let client_a_root =
                harness.enqueue_test_for_client(1, TestRequestKind::Independent, "deployment_a");
            let client_a_dependency =
                harness.enqueue_test_for_client(2, TestRequestKind::Dependency, "deployment_a");
            let client_b_root =
                harness.enqueue_test_for_client(3, TestRequestKind::Independent, "deployment_b");
            harness.start();

            let mut initially_started = [
                harness.next_started().await,
                harness.next_started().await,
                harness.next_started().await,
            ];
            initially_started.sort_unstable();
            assert_eq!(initially_started, [1, 2, 3]);

            let InFlightTestRequest {
                completion: canceled_completion,
                response: canceled_response,
            } = harness.enqueue_internal_test_for_client(4, "deployment_a");
            drop(canceled_response);
            let client_a_waiting = harness.enqueue_internal_test_for_client(5, "deployment_a");
            let client_b_dependency = harness.enqueue_internal_test_for_client(6, "deployment_b");

            // Canceled work is removed, and the live but per-client-ineligible
            // A request cannot hide B's eligible callback behind it.
            assert_eq!(harness.next_started().await, 6);
            assert!(
                canceled_completion.send(()).is_err(),
                "canceled internal callback unexpectedly reached a worker"
            );

            client_a_dependency.complete().await;
            assert_eq!(harness.next_started().await, 5);

            client_a_waiting.complete().await;
            client_b_dependency.complete().await;
            client_a_root.complete().await;
            client_b_root.complete().await;
            harness.shutdown().await;
        });
    }

    #[test]
    fn canceled_internal_permit_wait_does_not_retain_the_request_or_permit() {
        let tokio = ProdRuntime::init_tokio().expect("failed to create Tokio runtime");
        let rt = ProdRuntime::new(&tokio);
        let scheduler_rt = SchedulerTestRuntime::new(rt.clone());
        rt.block_on("scheduler_internal_permit_cancellation_test", async move {
            let limiter = ConcurrencyLimiter::new(1);
            let mut harness = SchedulerHarness::new(scheduler_rt, 2, 1, 1, 100, 64);
            harness.set_concurrency_limiter(limiter.clone());
            let parent = harness.enqueue_test(1, TestRequestKind::Action);
            harness.start();
            assert_eq!(harness.next_started().await, 1);

            let InFlightTestRequest {
                mut completion,
                response,
            } = harness.enqueue_internal_test(2);
            drop(response);
            tokio::time::timeout(SCHEDULER_TEST_TIMEOUT, completion.closed())
                .await
                .expect("canceled internal request remained in its permit wait");

            let next = harness.enqueue_internal_test(3);
            parent.complete().await;
            assert_eq!(harness.next_started().await, 3);
            next.complete().await;
            harness.shutdown().await;
            assert_eq!(limiter.active_permits(), 0);
        });
    }

    #[test]
    fn canceled_external_permit_wait_does_not_retain_the_request_or_permit() {
        let tokio = ProdRuntime::init_tokio().expect("failed to create Tokio runtime");
        let rt = ProdRuntime::new(&tokio);
        let scheduler_rt = SchedulerTestRuntime::new(rt.clone());
        rt.block_on("scheduler_external_permit_cancellation_test", async move {
            let limiter = ConcurrencyLimiter::new(1);
            let mut harness = SchedulerHarness::new(scheduler_rt, 2, 2, 2, 100, 64);
            harness.set_concurrency_limiter(limiter.clone());
            let active = harness.enqueue_test(1, TestRequestKind::Independent);
            harness.start();
            assert_eq!(harness.next_started().await, 1);

            let InFlightTestRequest {
                mut completion,
                response,
            } = harness.enqueue_test(2, TestRequestKind::Independent);
            drop(response);
            tokio::time::timeout(SCHEDULER_TEST_TIMEOUT, completion.closed())
                .await
                .expect("canceled external request remained in its permit wait");

            let next = harness.enqueue_test(3, TestRequestKind::Independent);
            active.complete().await;
            assert_eq!(harness.next_started().await, 3);
            next.complete().await;
            harness.shutdown().await;
            assert_eq!(limiter.active_permits(), 0);
        });
    }

    #[test]
    fn scheduler_preserves_one_external_permit_wait_without_class_minimums() {
        let tokio = ProdRuntime::init_tokio().expect("failed to create Tokio runtime");
        let rt = ProdRuntime::new(&tokio);
        let scheduler_rt = SchedulerTestRuntime::new(rt.clone());
        rt.block_on("scheduler_phase_only_permit_wait_test", async move {
            let limiter = ConcurrencyLimiter::new(1);
            let held = limiter.acquire(Arc::new("held".to_owned()), false).await;
            let mut harness = SchedulerHarness::new(scheduler_rt, 2, 2, 2, 100, 64);
            harness.set_concurrency_limiter(limiter.clone());
            let degradable = harness.enqueue_test(1, TestRequestKind::Degradable);
            let protected = harness.enqueue_test(2, TestRequestKind::Independent);
            harness.start();

            tokio::time::timeout(SCHEDULER_TEST_TIMEOUT, async {
                while limiter.waiting_permits(
                    ActiveJavascriptClass::Protected,
                    ConcurrencyPermitPhase::Initial,
                ) != 1
                {
                    tokio::task::yield_now().await;
                }
                // Let the scheduler poll the second request after establishing
                // the first wait. Compatibility mode must leave it queued.
                for _ in 0..64 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("scheduler did not establish the phase-only permit wait");
            assert_eq!(
                limiter.waiting_permits(
                    ActiveJavascriptClass::Protected,
                    ConcurrencyPermitPhase::Initial,
                ),
                1
            );
            assert_eq!(
                limiter.waiting_permits(
                    ActiveJavascriptClass::Degradable,
                    ConcurrencyPermitPhase::Initial,
                ),
                0
            );

            drop(held);
            assert_eq!(harness.next_started().await, 1);
            degradable.complete().await;
            assert_eq!(harness.next_started().await, 2);
            protected.complete().await;
            harness.shutdown().await;
            assert_eq!(limiter.active_permits(), 0);
        });
    }

    #[test]
    fn deployment_progresses_through_saturated_queue_workers_and_javascript() {
        let tokio = ProdRuntime::init_tokio().unwrap();
        let rt = ProdRuntime::new(&tokio);
        let clock = SchedulerTestRuntime::new(rt.clone());
        rt.block_on("deployment_admission_saturation", async move {
            let limiter = ConcurrencyLimiter::new_with_class_minimums(1, 0, 0, true);
            let mut config = IsolateQueueConfig::new(
                Duration::from_millis(10),
                Duration::from_millis(100),
                Duration::from_millis(20),
                Duration::from_secs(1),
                Duration::from_secs(30),
                2,
            )
            .unwrap();
            config.control_plane_reserved_capacity = 2;
            let mut harness = SchedulerHarness::new_with_policy(
                clock,
                "deployment_admission_test",
                3,
                2,
                2,
                100,
                4,
                Some(config),
                true,
            );
            harness
                .pending_scheduler
                .as_mut()
                .unwrap()
                .1
                .control_plane_worker_reserve = 1;
            harness.set_concurrency_limiter(limiter.clone());
            let active = harness.enqueue_test(1, TestRequestKind::Independent);
            harness.start();
            assert_eq!(harness.next_started().await, 1);
            let mut remaining = BTreeMap::from([
                (2, harness.enqueue_test(2, TestRequestKind::Independent)),
                (3, harness.enqueue_test(3, TestRequestKind::Independent)),
                (4, harness.enqueue_test(4, TestRequestKind::ControlPlane)),
                (5, harness.enqueue_test(5, TestRequestKind::ControlPlane)),
            ]);
            // Establish the deployment's base reservation first. A dependency
            // selected first may consume that base slot, which correctly keeps
            // deployment queued until the dependency returns capacity.
            tokio::time::timeout(SCHEDULER_TEST_TIMEOUT, async {
                while limiter.waiting_permits(
                    ActiveJavascriptClass::ControlPlane,
                    ConcurrencyPermitPhase::Initial,
                ) != 1
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("deployment did not reserve the remaining shared-base worker");
            let dependency = harness.enqueue_internal_test(6);
            tokio::time::timeout(SCHEDULER_TEST_TIMEOUT, async {
                while limiter.waiting_permits(
                    ActiveJavascriptClass::ControlPlane,
                    ConcurrencyPermitPhase::Initial,
                ) != 1
                    || limiter.waiting_permits(
                        ActiveJavascriptClass::Dependency,
                        ConcurrencyPermitPhase::Initial,
                    ) != 1
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("reserved workers did not expose both dependency and deployment demand");
            active.complete().await;
            assert_eq!(harness.next_started().await, 6);
            dependency.complete().await;
            assert_eq!(harness.next_started().await, 4);
            remaining.remove(&4).unwrap().complete().await;
            for _ in 0..3 {
                let id = harness.next_started().await;
                remaining
                    .remove(&id)
                    .expect("request started twice")
                    .complete()
                    .await;
            }
            assert!(remaining.is_empty());
            harness.shutdown().await;
            assert_eq!(limiter.active_permits(), 0);
        });
    }

    #[test]
    fn scheduler_exposes_initial_demand_from_both_active_classes() {
        let tokio = ProdRuntime::init_tokio().expect("failed to create Tokio runtime");
        let rt = ProdRuntime::new(&tokio);
        let scheduler_rt = SchedulerTestRuntime::new(rt.clone());
        rt.block_on("scheduler_active_class_demand_test", async move {
            let limiter = ConcurrencyLimiter::new_with_class_minimums(2, 1, 1, false);
            let protected_held = limiter
                .acquire_with_class(
                    Arc::new("protected-held".to_owned()),
                    ActiveJavascriptClass::Protected,
                    ConcurrencyPermitPhase::Initial,
                )
                .await;
            let degradable_held = limiter
                .acquire_with_class(
                    Arc::new("degradable-held".to_owned()),
                    ActiveJavascriptClass::Degradable,
                    ConcurrencyPermitPhase::Initial,
                )
                .await;
            let mut harness = SchedulerHarness::new(scheduler_rt, 2, 2, 2, 100, 64);
            harness.set_concurrency_limiter(limiter.clone());
            let degradable = harness.enqueue_test(1, TestRequestKind::Degradable);
            let protected = harness.enqueue_test(2, TestRequestKind::Independent);
            harness.start();

            tokio::time::timeout(SCHEDULER_TEST_TIMEOUT, async {
                loop {
                    if limiter.waiting_permits(
                        ActiveJavascriptClass::Degradable,
                        ConcurrencyPermitPhase::Initial,
                    ) == 1
                        && limiter.waiting_permits(
                            ActiveJavascriptClass::Protected,
                            ConcurrencyPermitPhase::Initial,
                        ) == 1
                    {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("scheduler hid one active class behind the other permit wait");

            drop(protected_held);
            drop(degradable_held);
            let mut started = [harness.next_started().await, harness.next_started().await];
            started.sort();
            assert_eq!(started, [1, 2]);
            degradable.complete().await;
            protected.complete().await;
            harness.shutdown().await;
            assert_eq!(limiter.active_permits(), 0);
        });
    }

    #[test]
    fn dependency_dispatch_preserves_earlier_shared_base_reservation() {
        let tokio = ProdRuntime::init_tokio().expect("failed to create Tokio runtime");
        let rt = ProdRuntime::new(&tokio);
        let scheduler_rt = SchedulerTestRuntime::new(rt.clone());
        rt.block_on("scheduler_reservation_dispatch_order_test", async move {
            let limiter = ConcurrencyLimiter::new(2);
            let first_held = limiter
                .acquire(Arc::new("first-held".to_owned()), false)
                .await;
            let second_held = limiter
                .acquire(Arc::new("second-held".to_owned()), false)
                .await;
            let mut harness = SchedulerHarness::new(scheduler_rt, 2, 1, 1, 100, 64);
            harness.set_concurrency_limiter(limiter.clone());
            let ordinary = harness.enqueue_test(1, TestRequestKind::Independent);
            harness.start();

            tokio::time::timeout(SCHEDULER_TEST_TIMEOUT, async {
                while limiter.waiting_permits(
                    ActiveJavascriptClass::Protected,
                    ConcurrencyPermitPhase::Initial,
                ) != 1
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("ordinary request did not reserve shared-base worker capacity");

            let dependency = harness.enqueue_internal_test(2);
            tokio::time::timeout(SCHEDULER_TEST_TIMEOUT, async {
                while limiter.waiting_permits(
                    ActiveJavascriptClass::Protected,
                    ConcurrencyPermitPhase::Resume,
                ) != 1
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("dependency did not reserve worker overflow");

            drop(first_held);
            assert_eq!(harness.next_started().await, 2);
            drop(second_held);
            assert_eq!(harness.next_started().await, 1);

            dependency.complete().await;
            ordinary.complete().await;
            harness.shutdown().await;
            assert_eq!(limiter.active_permits(), 0);
        });
    }

    #[test]
    fn completed_external_permit_precedes_fresh_internal_selection() {
        let tokio = ProdRuntime::init_tokio().expect("failed to create Tokio runtime");
        let rt = ProdRuntime::new(&tokio);
        let scheduler_rt = SchedulerTestRuntime::new(rt.clone());
        rt.block_on("scheduler_completed_permit_order_test", async move {
            let limiter = ConcurrencyLimiter::new(3);
            let held_permits = futures::future::join_all(
                (0..3).map(|index| limiter.acquire(Arc::new(format!("held-{index}")), false)),
            )
            .await;
            let mut harness = SchedulerHarness::new(scheduler_rt, 3, 1, 1, 100, 64);
            harness.set_concurrency_limiter(limiter.clone());
            let (dispatch_observer, mut dispatched) = mpsc::unbounded_channel();

            let PendingTestRequest {
                request,
                completion,
                response,
            } = test_request(
                1,
                TestRequestKind::Independent,
                harness.started_sender.clone(),
            )
            .with_dispatch_observer(dispatch_observer.clone());
            harness.enqueue(request);
            let external = InFlightTestRequest {
                completion,
                response,
            };
            // Drive admission locally until both waiters exist. Spawning first
            // would let the scheduler admit fresh work between individual permit
            // drops, before the external grant this test intends to exercise.
            let (scheduler_rt, scheduler, receiver, internal_receiver) =
                harness.pending_scheduler.take().unwrap();
            let mut scheduler_run = Box::pin(scheduler.run(receiver, internal_receiver));
            assert!(futures::poll!(scheduler_run.as_mut()).is_pending());
            assert_eq!(
                limiter.waiting_permits(
                    ActiveJavascriptClass::Protected,
                    ConcurrencyPermitPhase::Initial,
                ),
                1,
            );

            let PendingTestRequest {
                request,
                completion,
                response,
            } = test_request(
                2,
                TestRequestKind::Dependency,
                harness.started_sender.clone(),
            )
            .with_dispatch_observer(dispatch_observer.clone());
            harness
                .internal_sender
                .send(request)
                .expect("test internal scheduler queue is closed");
            let first_dependency = InFlightTestRequest {
                completion,
                response,
            };
            assert!(futures::poll!(scheduler_run.as_mut()).is_pending());
            assert_eq!(
                limiter.waiting_permits(
                    ActiveJavascriptClass::Protected,
                    ConcurrencyPermitPhase::Resume,
                ),
                1,
            );

            let PendingTestRequest {
                request,
                completion,
                response,
            } = test_request(
                3,
                TestRequestKind::Dependency,
                harness.started_sender.clone(),
            )
            .with_dispatch_observer(dispatch_observer);
            harness
                .internal_sender
                .send(request)
                .expect("test internal scheduler queue is closed");
            let fresh_dependency = InFlightTestRequest {
                completion,
                response,
            };

            drop(held_permits);
            harness.scheduler = Some(scheduler_rt.spawn("scheduler_test", scheduler_run));
            assert_eq!(dispatched.recv().await, Some(2));
            assert_eq!(
                dispatched.recv().await,
                Some(1),
                "fresh internal work overtook a resource-owning external wait"
            );
            assert_eq!(dispatched.recv().await, Some(3));

            first_dependency.complete().await;
            external.complete().await;
            fresh_dependency.complete().await;
            harness.shutdown().await;
            assert_eq!(limiter.active_permits(), 0);
        });
    }

    #[test]
    fn pending_permit_reservations_apply_worker_and_client_limits() {
        let tokio = ProdRuntime::init_tokio().expect("failed to create Tokio runtime");
        let rt = ProdRuntime::new(&tokio);
        let scheduler_rt = SchedulerTestRuntime::new(rt);

        let mut global_harness = SchedulerHarness::new(scheduler_rt.clone(), 2, 1, 1, 100, 4);
        let PendingTestRequest {
            request: global_pending,
            ..
        } = test_request(
            1,
            TestRequestKind::Degradable,
            global_harness.started_sender.clone(),
        );
        let PendingTestRequest {
            request: global_dependency,
            ..
        } = test_request(
            2,
            TestRequestKind::Dependency,
            global_harness.started_sender.clone(),
        );
        let global_scheduler = &mut global_harness
            .pending_scheduler
            .as_mut()
            .expect("test scheduler must not be started")
            .1;
        global_scheduler.reserve_pending_permit(&global_pending);
        let global_state = global_scheduler.state_snapshot();
        let candidate = properties(false, false, false);
        let dependency_candidate = properties(true, false, false);
        assert!(
            !global_state
                .request_eligibility(candidate, "another_deployment", None)
                .physical_total
        );
        assert!(
            global_state
                .request_eligibility(candidate, "another_deployment", None)
                .shared_base
        );
        assert!(global_state
            .request_eligibility(dependency_candidate, &global_dependency.client_id, None)
            .is_eligible());
        global_scheduler.reserve_pending_permit(&global_dependency);
        let global_state = global_scheduler.state_snapshot();
        assert!(
            global_state
                .request_eligibility(candidate, "another_deployment", None)
                .physical_total
        );
        assert!(
            global_state
                .request_eligibility(dependency_candidate, "another_deployment", None)
                .physical_total
        );
        global_scheduler.release_pending_permit(&global_dependency);
        global_scheduler.release_pending_permit(&global_pending);
        assert!(global_scheduler
            .state_snapshot()
            .request_eligibility(candidate, "another_deployment", None)
            .is_eligible());

        let mut client_harness = SchedulerHarness::new(scheduler_rt, 4, 3, 3, 50, 4);
        let PendingTestRequest {
            request: client_pending,
            ..
        } = test_request(
            3,
            TestRequestKind::Degradable,
            client_harness.started_sender.clone(),
        );
        let PendingTestRequest {
            request: client_dependency,
            ..
        } = test_request(
            4,
            TestRequestKind::Dependency,
            client_harness.started_sender.clone(),
        );
        let client_scheduler = &mut client_harness
            .pending_scheduler
            .as_mut()
            .expect("test scheduler must not be started")
            .1;
        client_scheduler.reserve_pending_permit(&client_pending);
        let client_state = client_scheduler.state_snapshot();
        let client_eligibility =
            client_state.request_eligibility(candidate, &client_pending.client_id, None);
        assert!(!client_eligibility.physical_total);
        assert!(client_eligibility.per_client_base);
        assert!(client_state
            .request_eligibility(dependency_candidate, &client_dependency.client_id, None)
            .is_eligible());
        client_scheduler.reserve_pending_permit(&client_dependency);
        let client_state = client_scheduler.state_snapshot();
        let client_eligibility = client_state.request_eligibility(
            dependency_candidate,
            &client_dependency.client_id,
            None,
        );
        assert!(!client_eligibility.physical_total);
        assert!(client_eligibility.per_client_total);
        assert!(client_state
            .request_eligibility(candidate, "another_deployment", None)
            .is_eligible());
        client_scheduler.release_pending_permit(&client_dependency);
        client_scheduler.release_pending_permit(&client_pending);
        assert!(client_scheduler
            .state_snapshot()
            .request_eligibility(candidate, &client_pending.client_id, None)
            .is_eligible());
    }

    #[test]
    fn queued_dependency_expires_while_selected_control_plane_waits_for_permit() {
        let tokio = ProdRuntime::init_tokio().expect("failed to create Tokio runtime");
        let rt = ProdRuntime::new(&tokio);
        let scheduler_rt = SchedulerTestRuntime::new(rt.clone());
        let clock = scheduler_rt.clone();
        rt.block_on(
            "scheduler_queued_expiry_during_permit_wait_test",
            async move {
                let limiter = ConcurrencyLimiter::new(1);
                let queue_config = IsolateQueueConfig::new(
                    Duration::from_millis(1),
                    Duration::from_millis(10),
                    Duration::from_millis(2),
                    Duration::from_millis(50),
                    Duration::from_secs(2),
                    64,
                )
                .unwrap();
                // T=2 with a 50% per-client limit lets client B's control-plane
                // request leave the queue while client A's dependency remains
                // ineligible behind A's active request.
                let mut harness = SchedulerHarness::new_with_policy(
                    scheduler_rt,
                    "scheduler_test",
                    2,
                    2,
                    2,
                    50,
                    64,
                    Some(queue_config),
                    true,
                );
                harness.set_concurrency_limiter(limiter.clone());
                let active_workers = harness.active_workers.clone();
                let active = harness.enqueue_test_for_client(
                    1,
                    TestRequestKind::Independent,
                    "deployment_a",
                );
                harness.start();
                assert_eq!(harness.next_started().await, 1);

                let dependency =
                    harness.enqueue_test_for_client(2, TestRequestKind::Dependency, "deployment_a");
                let InFlightTestRequest {
                    completion: mut control_plane_completion,
                    response: control_plane_response,
                } = harness.enqueue_test_for_client(
                    3,
                    TestRequestKind::ControlPlane,
                    "deployment_b",
                );
                tokio::time::timeout(SCHEDULER_TEST_TIMEOUT, async {
                    while harness.lane_queue_len() != 1 {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("control-plane request never entered its active-permit wait");

                clock.advance(Duration::from_millis(51));
                tokio::time::timeout(Duration::from_secs(1), dependency.expect_expired())
                    .await
                    .expect(
                        "dependency outlived its deadline behind another request's permit wait",
                    );

                drop(control_plane_response);
                tokio::time::timeout(SCHEDULER_TEST_TIMEOUT, control_plane_completion.closed())
                    .await
                    .expect("canceled control-plane request remained in its permit wait");
                active.complete().await;
                harness.shutdown().await;
                assert_eq!(limiter.active_permits(), 0);
                assert_eq!(active_workers.load(Ordering::Relaxed), 0);
            },
        );
    }

    #[test]
    fn per_client_overflow_stays_within_percentage_derived_total() {
        let tokio = ProdRuntime::init_tokio().expect("failed to create Tokio runtime");
        let rt = ProdRuntime::new(&tokio);
        let scheduler_rt = SchedulerTestRuntime::new(rt.clone());
        rt.block_on("scheduler_per_client_reserve_test", async move {
            // T=4 at 50% preserves the old per-client total of two. Its
            // dependency overflow is carved out of that total, so B_client=1.
            let mut harness = SchedulerHarness::new(scheduler_rt, 4, 3, 3, 50, 64);
            let client_a_root =
                harness.enqueue_test_for_client(1, TestRequestKind::Independent, "deployment_a");
            harness.start();
            assert_eq!(harness.next_started().await, 1);

            let client_a_ordinary =
                harness.enqueue_test_for_client(2, TestRequestKind::Independent, "deployment_a");
            let client_a_dependency =
                harness.enqueue_test_for_client(3, TestRequestKind::Dependency, "deployment_a");
            assert_eq!(harness.next_started().await, 3);

            let client_a_waiting_dependency =
                harness.enqueue_test_for_client(4, TestRequestKind::Dependency, "deployment_a");
            let client_b_root =
                harness.enqueue_test_for_client(5, TestRequestKind::Independent, "deployment_b");
            assert_eq!(harness.next_started().await, 5);

            client_a_dependency.complete().await;
            assert_eq!(harness.next_started().await, 4);
            client_a_root.complete().await;
            client_a_waiting_dependency.complete().await;
            assert_eq!(harness.next_started().await, 2);

            client_a_ordinary.complete().await;
            client_b_root.complete().await;
            harness.shutdown().await;
        });
    }

    #[test]
    fn one_worker_dependency_expires_instead_of_hanging() {
        let tokio = ProdRuntime::init_tokio().expect("failed to create Tokio runtime");
        let rt = ProdRuntime::new(&tokio);
        let scheduler_rt = SchedulerTestRuntime::new(rt.clone());
        let clock = scheduler_rt.clone();
        rt.block_on("scheduler_one_worker_expiry_test", async move {
            let mut harness = SchedulerHarness::new(scheduler_rt, 1, 1, 1, 100, 64);
            let parent = harness.enqueue_test(1, TestRequestKind::Action);
            harness.start();
            assert_eq!(harness.next_started().await, 1);

            let dependency = harness.enqueue_test(2, TestRequestKind::Dependency);
            clock.advance(*CODEL_QUEUE_IDLE_EXPIRATION_MILLIS + Duration::from_millis(1));
            // Sending another request wakes the busy scheduler so it observes
            // the manually advanced CoDel deadline without a wall-clock wait.
            let wake = harness.enqueue_test(3, TestRequestKind::Dependency);
            dependency.expect_expired().await;

            parent.complete().await;
            assert_eq!(harness.next_started().await, 3);
            wake.complete().await;
            harness.shutdown().await;
        });
    }

    #[test]
    fn worker_failure_closes_queue_and_clears_active_accounting() {
        let tokio = ProdRuntime::init_tokio().expect("failed to create Tokio runtime");
        let rt = ProdRuntime::new(&tokio);
        let scheduler_rt = SchedulerTestRuntime::new(rt.clone());
        rt.block_on("scheduler_worker_failure_test", async move {
            let mut harness = SchedulerHarness::new(scheduler_rt, 1, 1, 1, 100, 64);
            let active_workers = harness.active_workers.clone();
            let failed = harness.enqueue_test(1, TestRequestKind::WorkerFailure);
            let queued = harness.enqueue_test(2, TestRequestKind::Independent);

            harness.start();
            assert_eq!(harness.next_started().await, 1);
            failed.expect_dropped().await;
            queued.expect_dropped().await;
            harness.shutdown().await;

            assert_eq!(active_workers.load(Ordering::Relaxed), 0);
        });
    }

    #[test]
    fn canceled_queued_request_does_not_leak_active_accounting() {
        let tokio = ProdRuntime::init_tokio().expect("failed to create Tokio runtime");
        let rt = ProdRuntime::new(&tokio);
        let scheduler_rt = SchedulerTestRuntime::new(rt.clone());
        rt.block_on("scheduler_canceled_request_test", async move {
            let mut harness = SchedulerHarness::new(scheduler_rt, 1, 1, 1, 100, 64);
            let active_workers = harness.active_workers.clone();
            let active = harness.enqueue_test(1, TestRequestKind::Independent);
            harness.start();
            assert_eq!(harness.next_started().await, 1);

            let InFlightTestRequest {
                completion,
                response,
            } = harness.enqueue_test(2, TestRequestKind::Independent);
            drop(response);

            active.complete().await;
            let next = harness.enqueue_test(3, TestRequestKind::Independent);
            assert_eq!(harness.next_started().await, 3);
            assert!(
                completion.send(()).is_err(),
                "caller-canceled request unexpectedly reached a worker"
            );
            next.complete().await;
            harness.shutdown().await;

            assert_eq!(active_workers.load(Ordering::Relaxed), 0);
        });
    }

    #[test]
    fn canceled_control_plane_request_is_discarded_before_worker_assignment() {
        let tokio = ProdRuntime::init_tokio().expect("failed to create Tokio runtime");
        let rt = ProdRuntime::new(&tokio);
        let scheduler_rt = SchedulerTestRuntime::new(rt.clone());
        rt.block_on("scheduler_control_plane_cancellation_test", async move {
            let mut harness = SchedulerHarness::new_control_plane(scheduler_rt, 1, 1, 1, 100, 64);
            let active_workers = harness.active_workers.clone();
            let active = harness.enqueue_test(1, TestRequestKind::Independent);
            harness.start();
            assert_eq!(harness.next_started().await, 1);

            let InFlightTestRequest {
                completion: canceled_completion,
                response: canceled_response,
            } = harness.enqueue_test(2, TestRequestKind::ControlPlane);
            drop(canceled_response);
            let follow_up = harness.enqueue_test(3, TestRequestKind::Independent);

            active.complete().await;
            assert_eq!(harness.next_started().await, 3);
            follow_up.complete().await;
            drop(canceled_completion);
            harness.shutdown().await;

            assert_eq!(active_workers.load(Ordering::Relaxed), 0);
        });
    }

    #[test]
    fn control_plane_waits_in_shared_base_while_dependency_uses_reserves() {
        let tokio = ProdRuntime::init_tokio().expect("failed to create Tokio runtime");
        let rt = ProdRuntime::new(&tokio);
        let scheduler_rt = SchedulerTestRuntime::new(rt.clone());
        rt.block_on("scheduler_control_plane_reserve_test", async move {
            // One request occupies the only shared-base worker. The older
            // control-plane request also fills the shared queue entry, so only
            // the newer dependency may use both overflow capacities.
            let mut harness = SchedulerHarness::new_control_plane(scheduler_rt, 2, 1, 1, 100, 1);
            let base = harness.enqueue_test(1, TestRequestKind::Independent);
            harness.start();
            assert_eq!(harness.next_started().await, 1);

            let control_plane = harness.enqueue_test(2, TestRequestKind::ControlPlane);
            let dependency = harness.enqueue_test(3, TestRequestKind::Dependency);
            assert_eq!(harness.next_started().await, 3);

            dependency.complete().await;
            base.complete().await;
            assert_eq!(harness.next_started().await, 2);
            control_plane.complete().await;
            harness.shutdown().await;
        });
    }

    #[test]
    fn scheduler_admits_all_classes_below_base_capacity() {
        let tokio = ProdRuntime::init_tokio().expect("failed to create Tokio runtime");
        let rt = ProdRuntime::new(&tokio);
        let scheduler_rt = SchedulerTestRuntime::new(rt.clone());
        rt.block_on("scheduler_fairness_test", async move {
            let mut harness = SchedulerHarness::new(scheduler_rt, 3, 2, 2, 100, 64);
            let independent = harness.enqueue_test(0, TestRequestKind::Independent);
            let first_dependency = harness.enqueue_test(1, TestRequestKind::Dependency);
            let second_dependency = harness.enqueue_test(2, TestRequestKind::Dependency);
            harness.start();

            // Separate worker threads can report starts in any order after the
            // scheduler dispatches all three requests.
            let mut started = [
                harness.next_started().await,
                harness.next_started().await,
                harness.next_started().await,
            ];
            started.sort_unstable();
            assert_eq!(started, [0, 1, 2]);
            first_dependency.complete().await;
            independent.complete().await;
            second_dependency.complete().await;

            harness.shutdown().await;
        });
    }
}
