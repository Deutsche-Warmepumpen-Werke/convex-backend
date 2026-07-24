use std::{
    collections::{
        BTreeMap,
        BTreeSet,
    },
    fmt::Debug,
    sync::Arc,
};

use anyhow::Context;
use async_trait::async_trait;
use common::{
    auth::AuthConfig,
    components::{
        ComponentDefinitionPath,
        ResolvedComponentFunctionPath,
    },
    document::udf_unix_timestamp,
    errors::JsError,
    execution_context::{
        ExecutionContext,
        ExecutionId,
    },
    http::{
        fetch::FetchClient,
        RoutedHttpPath,
    },
    knobs::{
        INIT_MAX_NUM_SCHEDULED,
        INIT_MAX_NUM_USER_WRITES,
        INIT_MAX_READ_SET_INTERVALS,
        INIT_MAX_READ_SIZE_BYTES,
        INIT_MAX_READ_SIZE_ROWS,
        INIT_MAX_SCHEDULED_TOTAL_ARGUMENT_SIZE_BYTES,
        INIT_MAX_USER_WRITE_SIZE_BYTES,
        MAX_ISOLATE_WORKERS,
    },
    log_lines::LogLine,
    persistence::RetentionValidator,
    query_analysis_admission::QueryAnalysisAdmission,
    query_journal::QueryJournal,
    runtime::{
        Runtime,
        UnixTimestamp,
    },
    schemas::DatabaseSchema,
    types::{
        ActiveJavascriptClass,
        ConvexOrigin,
        DeploymentMetadata,
        HttpActionRoute,
        IndexId,
        ModuleEnvironment,
        SchedulerDependencyClass,
        UdfRuntime,
        UdfType,
    },
};
use database::{
    BootstrapMetadata,
    TableCountSnapshot,
    Transaction,
    TransactionLimits,
    TransactionTextSnapshot,
};
use file_storage::TransactionalFileStorage;
use futures::FutureExt;
use indexing::index_reader::IndexReader;
use isolate::{
    client::{
        EnvironmentData,
        IsolateWorker,
    },
    IsolateClient,
};
use keybroker::{
    FunctionRunnerKeyBroker,
    Identity,
};
use model::{
    components::auth::propagate_component_auth,
    config::types::ModuleConfig,
    environment_variables::types::{
        EnvVarName,
        EnvVarValue,
    },
    modules::module_versions::{
        AnalyzedModule,
        ModuleSource,
        SourceMap,
    },
    source_packages::{
        types::SourcePackage,
        upload_download::download_package,
    },
    udf_config::types::UdfConfig,
};
use rand::Rng;
use storage::{
    Storage,
    StorageUseCase,
};
use sync_types::{
    CanonicalizedModulePath,
    Timestamp,
};
use tokio::sync::{
    mpsc,
    oneshot,
};
use udf::{
    metrics::is_developer_ok,
    validation::{
        ActionReturnValidation,
        ValidatedHttpPath,
        ValidatedPathAndArgs,
    },
    ActionCallbacks,
    EvaluateAppDefinitionsResult,
    FunctionOutcome,
    HttpActionRequest as HttpActionRequestInner,
    HttpActionResponseStreamer,
};
use usage_tracking::{
    FunctionUsageStats,
    FunctionUsageTracker,
};

use super::in_memory_indexes::InMemoryIndexCache;
use crate::{
    module_cache::{
        CodeCache,
        FunctionRunnerModuleLoader,
        ModuleCache,
    },
    FunctionFinalTransaction,
    FunctionWrites,
};

/// Scheduler-side ownership of a function execution start barrier.
///
/// The paired [`FunctionExecutionStartGate`] is passed down with an action and
/// signals after that action reaches its environment-specific admission
/// boundary. Dropping this controller before `start` cancels the prepared
/// execution.
pub struct FunctionExecutionStartController {
    ready_receiver: oneshot::Receiver<()>,
    start_sender: oneshot::Sender<()>,
}

impl FunctionExecutionStartController {
    pub async fn wait_until_ready(&mut self) -> anyhow::Result<()> {
        (&mut self.ready_receiver)
            .await
            .context("Function execution ended before reaching its start barrier")
    }

    pub fn start(self) -> anyhow::Result<()> {
        self.start_sender
            .send(())
            .map_err(|_| anyhow::anyhow!("Function execution ended before its start was released"))
    }
}

/// Runtime-side ownership of a function execution start barrier.
pub struct FunctionExecutionStartGate {
    ready_sender: oneshot::Sender<()>,
    start_receiver: oneshot::Receiver<()>,
}

impl FunctionExecutionStartGate {
    pub async fn wait(self) -> anyhow::Result<()> {
        self.ready_sender.send(()).map_err(|_| {
            anyhow::anyhow!("Function execution start controller was dropped before admission")
        })?;
        self.start_receiver
            .await
            .context("Function execution start controller was dropped before release")
    }

    fn into_channels(self) -> (oneshot::Sender<()>, oneshot::Receiver<()>) {
        (self.ready_sender, self.start_receiver)
    }
}

pub fn function_execution_start_barrier(
) -> (FunctionExecutionStartController, FunctionExecutionStartGate) {
    let (ready_sender, ready_receiver) = oneshot::channel();
    let (start_sender, start_receiver) = oneshot::channel();
    (
        FunctionExecutionStartController {
            ready_receiver,
            start_sender,
        },
        FunctionExecutionStartGate {
            ready_sender,
            start_receiver,
        },
    )
}

pub struct RunRequestArgs {
    pub key_broker: FunctionRunnerKeyBroker,
    pub index_reader: Arc<dyn IndexReader>,
    pub convex_origin: ConvexOrigin,
    pub bootstrap_metadata: BootstrapMetadata,
    pub table_count_snapshot: Arc<dyn TableCountSnapshot>,
    pub text_index_snapshot: Arc<dyn TransactionTextSnapshot>,
    pub action_callbacks: Arc<dyn ActionCallbacks>,
    pub fetch_client: Arc<dyn FetchClient>,
    pub log_line_sender: Option<mpsc::UnboundedSender<LogLine>>,
    pub function_started_sender: Option<oneshot::Sender<()>>,
    pub function_execution_start: Option<FunctionExecutionStartGate>,
    pub udf_type: UdfType,
    pub udf_runtime: Option<UdfRuntime>,
    pub identity: Identity,
    pub existing_writes: FunctionWrites,
    pub default_system_env_vars: BTreeMap<EnvVarName, EnvVarValue>,
    pub in_memory_index_last_modified: BTreeMap<IndexId, Timestamp>,
    pub context: ExecutionContext,
    pub scheduler_dependency: SchedulerDependencyClass,
    pub subfunctions_in_same_isolate: bool,
    pub deployment: DeploymentMetadata,
}

#[derive(Clone)]
pub enum FunctionMetadata {
    Query {
        path_and_args: ValidatedPathAndArgs,
        journal: QueryJournal,
        active_javascript_class: ActiveJavascriptClass,
    },
    Mutation {
        path_and_args: ValidatedPathAndArgs,
        journal: QueryJournal,
    },
    Action {
        path_and_args: ValidatedPathAndArgs,
        return_validation: ActionReturnValidation,
    },
}

pub struct HttpActionMetadata {
    pub http_response_streamer: HttpActionResponseStreamer,
    pub http_module_path: ValidatedHttpPath,
    pub routed_path: RoutedHttpPath,
    // From analyzed routing metadata, not the concrete request URL. Unmatched
    // requests share one admission allowance within their component router.
    pub http_route: Option<HttpActionRoute>,
    pub http_request: HttpActionRequestInner,
}

#[async_trait]
pub trait StorageForDeployment<RT: Runtime>: Debug + Clone + Send + Sync + 'static {
    /// Gets a storage impl for a deployment. Agnostic to what kind of storage -
    /// local or s3, or how it was loaded (e.g. passed directly within backend,
    /// loaded from a transaction created in Funrun)
    async fn storage_for_deployment(
        &self,
        transaction: &mut Transaction<RT>,
        use_case: StorageUseCase,
    ) -> anyhow::Result<Arc<dyn Storage>>;

    /// Reads a source package's modules out of `modules_storage`.
    async fn download_package(
        &self,
        modules_storage: Arc<dyn Storage>,
        source_package: &SourcePackage,
    ) -> anyhow::Result<BTreeMap<CanonicalizedModulePath, ModuleConfig>> {
        download_package(modules_storage, source_package).await
    }
}

#[derive(Clone, Debug)]
pub struct DeploymentStorage {
    pub files_storage: Arc<dyn Storage>,
    pub modules_storage: Arc<dyn Storage>,
}

#[async_trait]
impl<RT: Runtime> StorageForDeployment<RT> for DeploymentStorage {
    async fn storage_for_deployment(
        &self,
        _transaction: &mut Transaction<RT>,
        use_case: StorageUseCase,
    ) -> anyhow::Result<Arc<dyn Storage>> {
        match use_case {
            StorageUseCase::Files => Ok(self.files_storage.clone()),
            StorageUseCase::Modules => Ok(self.modules_storage.clone()),
            _ => anyhow::bail!("function runner storage does not support {use_case}"),
        }
    }
}

pub struct FunctionRunnerCore<RT: Runtime, S: StorageForDeployment<RT>> {
    rt: RT,
    storage: S,
    index_cache: InMemoryIndexCache<RT>,
    module_cache: ModuleCache<RT>,
    code_cache: CodeCache,
    isolate_client: IsolateClient<RT>,
}

impl<RT: Runtime, S: StorageForDeployment<RT>> Clone for FunctionRunnerCore<RT, S> {
    fn clone(&self) -> Self {
        Self {
            rt: self.rt.clone(),
            storage: self.storage.clone(),
            index_cache: self.index_cache.clone(),
            module_cache: self.module_cache.clone(),
            code_cache: self.code_cache.clone(),
            isolate_client: self.isolate_client.clone(),
        }
    }
}

#[fastrace::trace]
pub async fn validate_run_function_result(
    udf_type: UdfType,
    ts: Timestamp,
    retention_validator: Arc<dyn RetentionValidator>,
) -> anyhow::Result<()> {
    match udf_type {
        // Since queries and mutations have no side effects, we perform the
        // retention check here, when validating the result.
        UdfType::Query | UdfType::Mutation | UdfType::Init => retention_validator
            .validate_snapshot(ts)
            .await
            .context("Function runner retention check changed"),
        // Since Actions can have side effects, we have to validate their
        // retention while we run them. We can't perform an additional check
        // here since actions can run longer than the retention.
        UdfType::Action | UdfType::HttpAction => Ok(()),
    }
}

impl<RT: Runtime, S: StorageForDeployment<RT>> FunctionRunnerCore<RT, S> {
    pub fn new<W: IsolateWorker<RT>>(
        rt: RT,
        storage: S,
        max_percent_per_client: usize,
        isolate_worker: W,
    ) -> anyhow::Result<Self> {
        let max_isolate_workers = *MAX_ISOLATE_WORKERS;
        let isolate_client = IsolateClient::new(
            rt.clone(),
            max_percent_per_client,
            max_isolate_workers,
            isolate_worker,
        )?;
        let index_cache = InMemoryIndexCache::new(rt.clone());
        let module_cache = ModuleCache::new(rt.clone());
        let code_cache = CodeCache::new();

        Ok(Self {
            rt,
            storage,
            index_cache,
            module_cache,
            code_cache,
            isolate_client,
        })
    }

    pub fn active_isolate_workers(&self) -> usize {
        self.isolate_client.active_workers()
    }

    pub fn max_isolate_workers(&self) -> usize {
        self.isolate_client.max_workers()
    }

    pub async fn shutdown(&self) -> anyhow::Result<()> {
        self.isolate_client.shutdown().await
    }

    // Runs a function given the information for the backend as well as arguments
    // to the function itself.
    // NOTE: The caller of this is responsible of checking retention by calling
    // `validate_function_runner_result`. If the retention check fails, we should
    // ignore any results or errors returned by this method.
    #[fastrace::trace]
    pub async fn run_function_no_retention_check(
        &self,
        run_request_args: RunRequestArgs,
        function_metadata: Option<FunctionMetadata>,
        http_action_metadata: Option<HttpActionMetadata>,
    ) -> anyhow::Result<(
        Option<FunctionFinalTransaction>,
        FunctionOutcome,
        FunctionUsageStats,
    )> {
        self.run_function_no_retention_check_inner(
            run_request_args,
            function_metadata,
            http_action_metadata,
        )
        .boxed()
        .await
    }

    pub async fn run_function_no_retention_check_inner(
        &self,
        RunRequestArgs {
            key_broker,
            index_reader,
            convex_origin,
            bootstrap_metadata,
            table_count_snapshot,
            text_index_snapshot,
            action_callbacks,
            fetch_client,
            log_line_sender,
            function_started_sender,
            function_execution_start,
            udf_type,
            udf_runtime,
            identity,
            existing_writes,
            default_system_env_vars,
            in_memory_index_last_modified,
            context,
            scheduler_dependency,
            subfunctions_in_same_isolate,
            deployment,
        }: RunRequestArgs,
        function_metadata: Option<FunctionMetadata>,
        http_action_metadata: Option<HttpActionMetadata>,
    ) -> anyhow::Result<(
        Option<FunctionFinalTransaction>,
        FunctionOutcome,
        FunctionUsageStats,
    )> {
        let deployment_name = deployment.name.clone();
        let usage_tracker = FunctionUsageTracker::new();
        let mut transaction = self
            .index_cache
            .begin_tx(
                identity.clone(),
                existing_writes,
                index_reader,
                deployment_name.clone(),
                in_memory_index_last_modified,
                bootstrap_metadata,
                table_count_snapshot,
                text_index_snapshot,
                usage_tracker.clone(),
            )
            .await?;
        let storage = self
            .storage
            .storage_for_deployment(&mut transaction, StorageUseCase::Files)
            .await?;
        let file_storage = TransactionalFileStorage::new(self.rt.clone(), storage, convex_origin);
        let modules_storage = self
            .storage
            .storage_for_deployment(&mut transaction, StorageUseCase::Modules)
            .await?;

        let environment_data = EnvironmentData {
            key_broker,
            default_system_env_vars,
            file_storage: file_storage.clone(),
            module_loader: Arc::new(FunctionRunnerModuleLoader {
                deployment_name: deployment_name.clone(),
                cache: self.module_cache.clone(),
                code_cache: self.code_cache.clone(),
                modules_storage,
                storage: self.storage.clone(),
            }),
            deployment,
            udf_runtime,
        };

        match udf_type {
            UdfType::Init => anyhow::bail!("Unexpected init function"),
            UdfType::Query | UdfType::Mutation => {
                anyhow::ensure!(function_execution_start.is_none(), "Database functions cannot have an action execution start barrier");
                let function_metadata =
                    function_metadata.context("Missing function metadata for query or mutation")?;
                let (path_and_args, journal, active_javascript_class) = match udf_type {
                    UdfType::Query => match function_metadata {
                        FunctionMetadata::Query {
                            path_and_args,
                            journal,
                            active_javascript_class,
                        } => (path_and_args, journal, active_javascript_class),
                        FunctionMetadata::Mutation { .. } | FunctionMetadata::Action { .. } => {
                            anyhow::bail!("Function metadata does not match {udf_type}")
                        },
                    },
                    UdfType::Mutation => match function_metadata {
                        FunctionMetadata::Mutation {
                            path_and_args,
                            journal,
                        } => (
                            path_and_args,
                            journal,
                            ActiveJavascriptClass::Protected,
                        ),
                        FunctionMetadata::Query { .. } | FunctionMetadata::Action { .. } => {
                            anyhow::bail!("Function metadata does not match {udf_type}")
                        },
                    },
                    UdfType::Init | UdfType::Action | UdfType::HttpAction => {
                        unreachable!("outer match restricts this arm to queries and mutations")
                    },
                };
                // Initialize the UDF's RNG from some high-quality entropy. As with
                // `unix_timestamp` below, the UDF is only deterministic modulo this
                // system-generated input.
                let rng_seed = self.rt.rng().random();
                let unix_timestamp = udf_unix_timestamp(transaction.next_creation_time());
                let (mut tx, outcome) = self
                    .isolate_client
                    .execute_udf(
                        udf_type,
                        path_and_args,
                        transaction,
                        journal,
                        context,
                        environment_data,
                        rng_seed,
                        unix_timestamp,
                        0,
                        deployment_name,
                        function_started_sender,
                        subfunctions_in_same_isolate,
                        scheduler_dependency,
                        active_javascript_class,
                    )
                    .await?;
                if matches!(&outcome, FunctionOutcome::Mutation(o) if o.result.is_err()) {
                    tx.discard_pending_file_uploads()?;
                } else {
                    file_storage
                        .upload_pending_files(&mut tx, &usage_tracker)
                        .await?;
                }
                Ok((
                    Some(tx.try_into()?),
                    outcome,
                    usage_tracker.gather_user_stats(),
                ))
            },
            UdfType::Action => {
                let (path_and_args, return_validation) =
                    match function_metadata.context("Missing function metadata for action")? {
                        FunctionMetadata::Action {
                            path_and_args,
                            return_validation,
                        } => (path_and_args, return_validation),
                        FunctionMetadata::Query { .. } | FunctionMetadata::Mutation { .. } => {
                            anyhow::bail!("Function metadata does not match {udf_type}")
                        },
                    };
                let log_line_sender =
                    log_line_sender.context("Missing log line sender for action")?;
                let function_execution_start =
                    function_execution_start.map(FunctionExecutionStartGate::into_channels);
                let outcome = self
                    .isolate_client
                    .execute_action(
                        path_and_args,
                        return_validation,
                        transaction,
                        action_callbacks,
                        fetch_client,
                        log_line_sender,
                        context,
                        environment_data,
                        deployment_name,
                        function_started_sender,
                        function_execution_start,
                        scheduler_dependency,
                    )
                    .await?;
                Ok((
                    None,
                    FunctionOutcome::Action(outcome),
                    usage_tracker.gather_user_stats(),
                ))
            },
            UdfType::HttpAction => {
                anyhow::ensure!(
                    function_execution_start.is_none(),
                    "HTTP actions cannot have a scheduled action execution start barrier"
                );
                anyhow::ensure!(
                    scheduler_dependency == SchedulerDependencyClass::Independent,
                    "HTTP actions cannot be dependency-unblocking scheduler requests"
                );
                let HttpActionMetadata {
                    http_response_streamer,
                    http_module_path,
                    routed_path,
                    http_route,
                    http_request,
                } = http_action_metadata.context("Missing http action metadata")?;
                let log_line_sender =
                    log_line_sender.context("Missing log line sender for http action")?;
                // Set the proper identity for component HTTP actions. Note that for HTTP,
                // the component is both the caller and the callee.
                let component_id = http_module_path.path().component;
                let identity =
                    propagate_component_auth(&identity, component_id, component_id.is_root());
                let outcome = self
                    .isolate_client
                    .execute_http_action(
                        http_module_path,
                        routed_path,
                        http_route,
                        http_request,
                        identity,
                        action_callbacks,
                        fetch_client,
                        log_line_sender,
                        http_response_streamer,
                        transaction,
                        context,
                        environment_data,
                        deployment_name,
                        function_started_sender,
                    )
                    .await?;
                Ok((
                    None,
                    FunctionOutcome::HttpAction(outcome),
                    usage_tracker.gather_user_stats(),
                ))
            },
        }
    }

    /// Runs the given component init functions in one transaction.
    ///
    /// NOTE: The caller of this is responsible of checking retention by calling
    /// `validate_function_runner_result`. If the retention check fails, we
    /// should ignore any results or errors returned by this method.
    #[fastrace::trace]
    pub async fn run_component_inits_no_retention_check(
        &self,
        run_request_args: RunRequestArgs,
        inits: Vec<(ValidatedPathAndArgs, ExecutionId)>,
    ) -> anyhow::Result<(
        FunctionFinalTransaction,
        BTreeMap<ResolvedComponentFunctionPath, FunctionOutcome>,
        FunctionUsageStats,
    )> {
        self.run_component_inits_no_retention_check_inner(run_request_args, inits)
            .boxed()
            .await
    }

    async fn run_component_inits_no_retention_check_inner(
        &self,
        RunRequestArgs {
            key_broker,
            index_reader,
            convex_origin,
            bootstrap_metadata,
            table_count_snapshot,
            text_index_snapshot,
            action_callbacks: _,
            fetch_client: _,
            log_line_sender: _,
            mut function_started_sender,
            function_execution_start,
            udf_type,
            udf_runtime,
            identity,
            existing_writes,
            default_system_env_vars,
            in_memory_index_last_modified,
            context,
            scheduler_dependency,
            subfunctions_in_same_isolate: _,
            deployment,
        }: RunRequestArgs,
        inits: Vec<(ValidatedPathAndArgs, ExecutionId)>,
    ) -> anyhow::Result<(
        FunctionFinalTransaction,
        BTreeMap<ResolvedComponentFunctionPath, FunctionOutcome>,
        FunctionUsageStats,
    )> {
        anyhow::ensure!(
            udf_type == UdfType::Init,
            "Unexpected udf type {udf_type} for run_component_inits"
        );
        anyhow::ensure!(
            function_execution_start.is_none(),
            "Component inits cannot have a scheduled action execution start barrier"
        );
        check_component_inits(inits.iter().map(|(path_and_args, _)| path_and_args.path()))?;
        let deployment_name = deployment.name.clone();
        let usage_tracker = FunctionUsageTracker::new();
        let mut transaction = self
            .index_cache
            .begin_tx(
                identity,
                existing_writes,
                index_reader,
                deployment_name.clone(),
                in_memory_index_last_modified,
                bootstrap_metadata,
                table_count_snapshot,
                text_index_snapshot,
                usage_tracker.clone(),
            )
            .await?;
        let storage = self
            .storage
            .storage_for_deployment(&mut transaction, StorageUseCase::Files)
            .await?;
        let file_storage = TransactionalFileStorage::new(self.rt.clone(), storage, convex_origin);
        let modules_storage = self
            .storage
            .storage_for_deployment(&mut transaction, StorageUseCase::Modules)
            .await?;

        let environment_data = EnvironmentData {
            key_broker,
            default_system_env_vars,
            file_storage: file_storage.clone(),
            module_loader: Arc::new(FunctionRunnerModuleLoader {
                deployment_name: deployment_name.clone(),
                cache: self.module_cache.clone(),
                code_cache: self.code_cache.clone(),
                modules_storage,
                storage: self.storage.clone(),
            }),
            deployment,
            udf_runtime,
        };
        let mut outcomes = BTreeMap::new();
        let mut failed = false;
        for (path_and_args, execution_id) in inits {
            let path = path_and_args.path().clone();
            let mut init_context = context.clone();
            init_context.execution_id = execution_id;
            let tokens = transaction.begin_subtransaction();
            transaction.set_transaction_limits(TransactionLimits {
                bytes_read: *INIT_MAX_READ_SIZE_BYTES,
                documents_read: *INIT_MAX_READ_SIZE_ROWS,
                database_queries: *INIT_MAX_READ_SET_INTERVALS,
                documents_written: *INIT_MAX_NUM_USER_WRITES,
                bytes_written: *INIT_MAX_USER_WRITE_SIZE_BYTES,
                functions_scheduled: *INIT_MAX_NUM_SCHEDULED,
                scheduled_function_args_bytes: *INIT_MAX_SCHEDULED_TOTAL_ARGUMENT_SIZE_BYTES,
                // We don't allow file storage access in init for now
                files_written: 0,
                file_write_bytes: 0,
                files_read: 0,
                file_read_bytes: 0,
            });
            let rng_seed = self.rt.rng().random();
            let unix_timestamp = udf_unix_timestamp(transaction.next_creation_time());
            let (tx, outcome) = self
                .isolate_client
                .execute_udf(
                    UdfType::Init,
                    path_and_args,
                    transaction,
                    QueryJournal::new(),
                    init_context,
                    environment_data.clone(),
                    rng_seed,
                    unix_timestamp,
                    0,
                    deployment_name.clone(),
                    function_started_sender.take(),
                    false,
                    scheduler_dependency,
                    ActiveJavascriptClass::Protected,
                )
                .await?;
            transaction = tx;
            if is_developer_ok(&outcome) {
                transaction.commit_subtransaction(tokens)?;
            } else {
                transaction.rollback_subtransaction(tokens)?;
                failed = true;
            }
            outcomes.insert(path, outcome);
        }
        if failed {
            transaction.discard_pending_file_uploads()?;
        } else {
            file_storage
                .upload_pending_files(&mut transaction, &usage_tracker)
                .await?;
        }
        Ok((
            transaction.try_into()?,
            outcomes,
            usage_tracker.gather_user_stats(),
        ))
    }

    pub async fn analyze(
        &self,
        udf_config: UdfConfig,
        modules: BTreeMap<CanonicalizedModulePath, ModuleConfig>,
        environment_variables: BTreeMap<EnvVarName, EnvVarValue>,
        deployment_name: String,
        query_analysis_admission: Option<QueryAnalysisAdmission>,
    ) -> anyhow::Result<Result<BTreeMap<CanonicalizedModulePath, AnalyzedModule>, JsError>> {
        anyhow::ensure!(
            modules
                .values()
                .all(|m| m.environment == ModuleEnvironment::Isolate),
            "Can only analyze Isolate modules"
        );

        self.isolate_client
            .analyze(
                udf_config,
                modules,
                environment_variables,
                deployment_name,
                query_analysis_admission,
            )
            .await
    }

    #[fastrace::trace]
    pub async fn evaluate_app_definitions(
        &self,
        app_definition: ModuleConfig,
        component_definitions: BTreeMap<ComponentDefinitionPath, ModuleConfig>,
        dependency_graph: BTreeSet<(ComponentDefinitionPath, ComponentDefinitionPath)>,
        user_environment_variables: BTreeMap<EnvVarName, EnvVarValue>,
        system_env_vars: BTreeMap<EnvVarName, EnvVarValue>,
        deployment_name: String,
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

        self.isolate_client
            .evaluate_app_definitions(
                app_definition,
                component_definitions,
                dependency_graph,
                user_environment_variables,
                system_env_vars,
                deployment_name,
            )
            .await
    }

    #[fastrace::trace]
    pub async fn evaluate_schema(
        &self,
        schema_bundle: ModuleSource,
        source_map: Option<SourceMap>,
        rng_seed: [u8; 32],
        unix_timestamp: UnixTimestamp,
        deployment_name: String,
    ) -> anyhow::Result<DatabaseSchema> {
        self.isolate_client
            .evaluate_schema(
                schema_bundle,
                source_map,
                rng_seed,
                unix_timestamp,
                deployment_name,
            )
            .await
    }

    #[fastrace::trace]
    pub async fn evaluate_auth_config(
        &self,
        auth_config_bundle: ModuleSource,
        source_map: Option<SourceMap>,
        environment_variables: BTreeMap<EnvVarName, EnvVarValue>,
        explanation: &str,
        deployment_name: String,
    ) -> anyhow::Result<AuthConfig> {
        self.isolate_client
            .evaluate_auth_config(
                auth_config_bundle,
                source_map,
                environment_variables,
                explanation,
                deployment_name,
            )
            .await
    }
}

/// Check that each init function is in a different component, and that no init
/// function is in the root component.
fn check_component_inits<'a>(
    paths: impl IntoIterator<Item = &'a ResolvedComponentFunctionPath>,
) -> anyhow::Result<()> {
    let mut components = BTreeSet::new();
    for path in paths {
        anyhow::ensure!(
            !path.component.is_root(),
            "init {:?} is in the root component",
            path.udf_path
        );
        anyhow::ensure!(
            components.insert(path.component),
            "More than one init for component {:?}",
            path.component_path
        );
    }
    Ok(())
}

#[cfg(test)]
mod execution_start_tests {
    use super::function_execution_start_barrier;

    #[tokio::test]
    async fn gate_waits_for_controller_release() {
        let (mut controller, gate) = function_execution_start_barrier();
        let gate_task = tokio::spawn(gate.wait());

        controller.wait_until_ready().await.unwrap();
        assert!(!gate_task.is_finished());
        controller.start().unwrap();
        gate_task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn dropping_controller_cancels_gate() {
        let (controller, gate) = function_execution_start_barrier();
        drop(controller);

        let error = gate.wait().await.unwrap_err();
        assert!(error.to_string().contains("dropped before admission"));
    }

    #[tokio::test]
    async fn dropping_controller_after_admission_cancels_gate() {
        let (mut controller, gate) = function_execution_start_barrier();
        let gate_task = tokio::spawn(gate.wait());

        controller.wait_until_ready().await.unwrap();
        drop(controller);

        let error = gate_task.await.unwrap().unwrap_err();
        assert!(error.to_string().contains("dropped before release"));
    }

    #[tokio::test]
    async fn dropping_gate_cancels_controller_wait() {
        let (mut controller, gate) = function_execution_start_barrier();
        drop(gate);

        let error = controller.wait_until_ready().await.unwrap_err();
        assert!(error
            .to_string()
            .contains("before reaching its start barrier"));
    }
}
