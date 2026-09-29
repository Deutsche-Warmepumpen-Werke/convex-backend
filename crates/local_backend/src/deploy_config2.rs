use std::{
    collections::BTreeMap,
    time::Duration,
};

use anyhow::Context;
use application::deploy_config::{
    ComponentSchemaPrediction,
    EvaluatePushResponse,
    EvaluateSchemaPredictionResponse,
    FinishPushDiff,
    IndexChangePrediction,
    IndexPrediction,
    SchemaStatusJson,
    StagedValidatorState,
    StartPushRequest,
    StartPushResponse,
    TablePrediction,
};
use axum::{
    debug_handler,
    extract::State,
    response::IntoResponse,
};
use common::{
    auth::{
        AuthInfo,
        SerializedAuthInfo,
    },
    bootstrap_model::components::definition::SerializedComponentDefinitionMetadata,
    execution_context::RequestContext,
    http::{
        extract::{
            Json,
            MtState,
        },
        ExtractRequestId,
        ExtractRequestMetadata,
        HttpResponseError,
    },
    schemas::TableValidationOutcome,
    types::Timestamp,
};
use errors::{
    ErrorMetadata,
    ErrorMetadataAnyhowExt,
};
use model::{
    components::{
        config::SerializedSchemaChange,
        type_checking::SerializedCheckedComponent,
        types::SerializedEvaluatedComponentDefinition,
    },
    deployment_audit_log::{
        developer_index_config::{
            SerializedDeveloperIndexConfig,
            SerializedNamedDeveloperIndexConfig,
        },
        types::PushMessage,
    },
    environment_variables::types::EnvVarName,
    external_packages::types::ExternalDepsPackageId,
    modules::module_versions::SerializedAnalyzedModule,
    source_packages::types::{
        PushSourcePackages,
        SourcePackage,
        SourcePackageEnvironment,
    },
};
use roles::RequireDeploymentOp;
use serde::{
    Deserialize,
    Deserializer,
    Serialize,
};
use serde_json::Value as JsonValue;
use serde_with::{
    base64::{
        Base64,
        UrlSafe,
    },
    formats::Unpadded,
    serde_as,
    DeserializeAs,
};
use value::{
    ConvexObject,
    DeveloperDocumentId,
};

use crate::{
    admin::must_be_admin_from_key,
    LocalAppState,
};

/// Each timestamp is sent as a decimal string under `environmentVariables`.
/// The CLI treats every entry as an opaque string and sends the map back
/// unchanged to `finish_push`.
fn serialize_env_var_commit_timestamps(
    commit_timestamps: BTreeMap<EnvVarName, Timestamp>,
) -> BTreeMap<String, String> {
    commit_timestamps
        .into_iter()
        .map(|(name, ts)| (String::from(name), ts.to_string()))
        .collect()
}

fn parse_env_var_commit_timestamps(
    serialized: BTreeMap<String, String>,
) -> anyhow::Result<BTreeMap<EnvVarName, Timestamp>> {
    serialized
        .into_iter()
        .map(|(name, ts)| {
            // A `start_push` served by a backend from before commit timestamps
            // sent values instead. Retrying the push resolves it, like any
            // other change to the variables during a push.
            let ts = ts
                .parse::<u64>()
                .ok()
                .and_then(|ts| Timestamp::try_from(ts).ok())
                .ok_or_else(|| {
                    ErrorMetadata::bad_request(
                        "RaceDetected",
                        "The deployment was updated during this push. Please run the push again.",
                    )
                })?;
            Ok((name.parse()?, ts))
        })
        .collect()
}

impl TryFrom<StartPushResponse> for SerializedStartPushResponse {
    type Error = anyhow::Error;

    fn try_from(value: StartPushResponse) -> Result<Self, Self::Error> {
        Ok(Self {
            environment_variables: serialize_env_var_commit_timestamps(
                value.environment_variable_commit_timestamps,
            ),
            external_deps_id: value
                .external_deps_id
                .map(|id| String::from(DeveloperDocumentId::from(id))),
            component_definition_packages: value
                .component_definition_packages
                .into_iter()
                .map(|(k, v)| Ok((String::from(k), v.try_into()?)))
                .collect::<anyhow::Result<_>>()?,
            app_auth: value
                .app_auth
                .into_iter()
                .map(SerializedAuthInfo::try_from)
                .collect::<anyhow::Result<_>>()?,
            analysis: value
                .analysis
                .into_iter()
                .map(|(k, v)| Ok((String::from(k), v.try_into()?)))
                .collect::<anyhow::Result<_>>()?,
            app: value.app.try_into()?,
            schema_change: value.schema_change.try_into()?,
            node_executor_cutover_protocol_version: Some(1),
        })
    }
}

impl TryFrom<SerializedStartPushResponse> for StartPushResponse {
    type Error = anyhow::Error;

    fn try_from(value: SerializedStartPushResponse) -> Result<Self, Self::Error> {
        Ok(Self {
            environment_variable_commit_timestamps: parse_env_var_commit_timestamps(
                value.environment_variables,
            )?,
            external_deps_id: value
                .external_deps_id
                .map(|id| {
                    anyhow::Ok(ExternalDepsPackageId::from(
                        id.parse::<DeveloperDocumentId>()?,
                    ))
                })
                .transpose()?,
            component_definition_packages: value
                .component_definition_packages
                .into_iter()
                .map(|(k, v)| Ok((k.parse()?, v.try_into()?)))
                .collect::<anyhow::Result<_>>()?,
            app_auth: value
                .app_auth
                .into_iter()
                .map(AuthInfo::try_from)
                .collect::<anyhow::Result<_>>()?,
            analysis: value
                .analysis
                .into_iter()
                .map(|(k, v)| Ok((k.parse()?, v.try_into()?)))
                .collect::<anyhow::Result<_>>()?,
            app: value.app.try_into()?,
            schema_change: value.schema_change.try_into()?,
        })
    }
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "camelCase")]
enum SerializedPushSourcePackages {
    Split {
        isolate: JsonValue,
        node: Option<JsonValue>,
    },
    #[serde(untagged)]
    Combined(JsonValue),
}

impl TryFrom<PushSourcePackages> for SerializedPushSourcePackages {
    type Error = anyhow::Error;

    fn try_from(value: PushSourcePackages) -> anyhow::Result<Self> {
        let serialize = |p: SourcePackage| anyhow::Ok(JsonValue::from(ConvexObject::try_from(p)?));
        Ok(match value {
            PushSourcePackages::Combined(package) => Self::Combined(serialize(package)?),
            PushSourcePackages::Split { isolate, node } => Self::Split {
                isolate: serialize(isolate)?,
                node: node.map(serialize).transpose()?,
            },
        })
    }
}

impl TryFrom<SerializedPushSourcePackages> for PushSourcePackages {
    type Error = anyhow::Error;

    fn try_from(value: SerializedPushSourcePackages) -> anyhow::Result<Self> {
        let parse = |value: JsonValue, env: SourcePackageEnvironment| {
            let package = SourcePackage::try_from(ConvexObject::try_from(value)?)?;
            anyhow::ensure!(
                package.environment == env,
                "Expected a {env} source package, got a {} one",
                package.environment
            );
            anyhow::Ok(package)
        };
        Ok(match value {
            SerializedPushSourcePackages::Combined(package) => {
                Self::Combined(parse(package, SourcePackageEnvironment::Combined)?)
            },
            SerializedPushSourcePackages::Split { isolate, node } => Self::Split {
                isolate: parse(isolate, SourcePackageEnvironment::Isolate)?,
                node: node
                    .map(|node| parse(node, SourcePackageEnvironment::Node))
                    .transpose()?,
            },
        })
    }
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SerializedStartPushResponse {
    environment_variables: BTreeMap<String, String>,

    // Pointers to uploaded code.
    external_deps_id: Option<String>,
    component_definition_packages: BTreeMap<String, SerializedPushSourcePackages>,

    // Analysis results.
    app_auth: Vec<SerializedAuthInfo>,
    analysis: BTreeMap<String, SerializedEvaluatedComponentDefinition>,

    // Typechecking results.
    app: SerializedCheckedComponent,

    // Schema changes.
    schema_change: SerializedSchemaChange,

    node_executor_cutover_protocol_version: Option<u32>,
}

impl TryFrom<EvaluatePushResponse> for SerializedEvaluatePushResponse {
    type Error = anyhow::Error;

    fn try_from(value: EvaluatePushResponse) -> Result<Self, Self::Error> {
        Ok(Self {
            analysis: value
                .analysis
                .map(|analysis| {
                    analysis
                        .into_iter()
                        .map(|(k, v)| Ok((String::from(k), v.try_into()?)))
                        .collect::<anyhow::Result<_>>()
                })
                .transpose()?,
            schema_change: value.schema_change.try_into()?,
        })
    }
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SerializedEvaluatePushResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    analysis: Option<BTreeMap<String, SerializedEvaluatedComponentDefinition>>,
    schema_change: SerializedSchemaChange,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SerializedEvaluateSchemaResponse {
    /// Keyed by component path; "" is the root component.
    component_schema_evaluations: BTreeMap<String, SerializedComponentSchemaPrediction>,
    new_component_definitions: Vec<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SerializedComponentSchemaPrediction {
    definition_path: String,
    schema_validation: bool,
    tables: Vec<SerializedTablePrediction>,
    indexes: Vec<SerializedIndexPrediction>,
    discarded_staged_validators: Vec<SerializedDiscardedStagedValidator>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SerializedDiscardedStagedValidator {
    table_name: String,
    state: StagedValidatorState,
    replaced: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SerializedTablePrediction {
    name: String,
    outcome: TableValidationOutcome,
    num_docs: u64,
    size_bytes: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    staged: Option<StagedValidatorState>,
    can_skip_after_staged_validation: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SerializedIndexPrediction {
    #[serde(flatten)]
    index: SerializedNamedDeveloperIndexConfig,
    change: IndexChangePrediction,
    needs_backfill: bool,
    num_docs: u64,
}

impl TryFrom<EvaluateSchemaPredictionResponse> for SerializedEvaluateSchemaResponse {
    type Error = anyhow::Error;

    fn try_from(value: EvaluateSchemaPredictionResponse) -> Result<Self, Self::Error> {
        Ok(Self {
            component_schema_evaluations: value
                .component_schema_evaluations
                .into_iter()
                .map(|(path, prediction)| Ok((String::from(path), prediction.try_into()?)))
                .collect::<anyhow::Result<_>>()?,
            new_component_definitions: value
                .new_component_definitions
                .into_iter()
                .map(String::from)
                .collect(),
        })
    }
}

impl TryFrom<ComponentSchemaPrediction> for SerializedComponentSchemaPrediction {
    type Error = anyhow::Error;

    fn try_from(value: ComponentSchemaPrediction) -> Result<Self, Self::Error> {
        Ok(Self {
            definition_path: String::from(value.definition_path),
            schema_validation: value.schema_validation,
            tables: value.tables.into_iter().map(Into::into).collect(),
            indexes: value.indexes.into_iter().map(Into::into).collect(),
            discarded_staged_validators: value
                .discarded_staged_validators
                .into_iter()
                .map(|discarded| SerializedDiscardedStagedValidator {
                    table_name: discarded.table_name.to_string(),
                    state: discarded.state,
                    replaced: discarded.replaced,
                })
                .collect(),
        })
    }
}

impl From<TablePrediction> for SerializedTablePrediction {
    fn from(value: TablePrediction) -> Self {
        Self {
            name: String::from(value.name),
            outcome: value.outcome,
            num_docs: value.num_docs,
            size_bytes: value.size_bytes,
            staged: value.staged,
            can_skip_after_staged_validation: value.can_skip_after_staged_validation,
        }
    }
}

impl From<IndexPrediction> for SerializedIndexPrediction {
    fn from(value: IndexPrediction) -> Self {
        Self {
            index: SerializedNamedDeveloperIndexConfig {
                name: value.name.to_string(),
                index_config: SerializedDeveloperIndexConfig::from(value.config),
            },
            change: value.change,
            needs_backfill: value.needs_backfill,
            num_docs: value.num_docs,
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AnalyzedComponent {
    definition: SerializedComponentDefinitionMetadata,
    schema: Option<JsonValue>,
    modules: BTreeMap<String, SerializedAnalyzedModule>,
}

#[debug_handler]
pub async fn start_push(
    State(st): State<LocalAppState>,
    Json(req): Json<StartPushRequest>,
) -> Result<impl IntoResponse, HttpResponseError> {
    let _identity = must_be_admin_from_key(
        st.application.app_auth(),
        st.instance_name.clone(),
        req.admin_key.clone(),
    )
    .await?;
    _identity.require_operation(keybroker::DeploymentOp::Deploy)?;
    let config = req.into_project_config().map_err(|e| {
        anyhow::Error::new(ErrorMetadata::bad_request("InvalidConfig", e.to_string()))
    })?;
    let result =
        st.application.start_push(&config).await.map_err(|e| {
            e.wrap_error_message(|msg| format!("Hit an error while pushing:\n{msg}"))
        })?;
    Ok(Json(SerializedStartPushResponse::try_from(
        result.response,
    )?))
}

// This endpoint is similar to `start_push`, but it does not commit schema or
// index preparation, so it cannot start schema validation or index backfills.
// It always returns the schema diff and includes code generation analysis only
// when requested.
pub async fn evaluate_push(
    MtState(st): MtState<LocalAppState>,
    Json(req): Json<StartPushRequest>,
) -> Result<impl IntoResponse, HttpResponseError> {
    let _identity = must_be_admin_from_key(
        st.application.app_auth(),
        st.instance_name.clone(),
        req.admin_key.clone(),
    )
    .await?;
    _identity.require_operation(keybroker::DeploymentOp::Deploy)?;
    let config = req.into_project_config().map_err(|e| {
        anyhow::Error::new(ErrorMetadata::bad_request("InvalidConfig", e.to_string()))
    })?;
    let resp =
        st.application.evaluate_push(&config).await.map_err(|e| {
            e.wrap_error_message(|msg| format!("Hit an error while pushing:\n{msg}"))
        })?;

    Ok(Json(SerializedEvaluatePushResponse::try_from(resp)?))
}

// Predicts, without side effects, the schema validation and index backfill
// work that pushing this config would trigger: which tables must be walked
// (and why the others can skip), with document counts and sizes, and which
// indexes need backfill. Unlike `evaluate_push`, only the schema bundles are
// evaluated; modules are neither analyzed nor uploaded.
pub async fn evaluate_schema(
    MtState(st): MtState<LocalAppState>,
    Json(req): Json<StartPushRequest>,
) -> Result<impl IntoResponse, HttpResponseError> {
    let identity = must_be_admin_from_key(
        st.application.app_auth(),
        st.instance_name.clone(),
        req.admin_key.clone(),
    )
    .await?;
    identity.require_operation(keybroker::DeploymentOp::Deploy)?;
    let config = req.into_project_config().map_err(|e| {
        anyhow::Error::new(ErrorMetadata::bad_request("InvalidConfig", e.to_string()))
    })?;
    let resp = st.application.evaluate_schema_prediction(&config).await?;
    Ok(Json(SerializedEvaluateSchemaResponse::try_from(resp)?))
}

const DEFAULT_SCHEMA_TIMEOUT_MS: u32 = 10_000;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WaitForSchemaRequest {
    admin_key: String,
    schema_change: SerializedSchemaChange,
    timeout_ms: Option<u32>,
}

pub async fn wait_for_schema(
    MtState(st): MtState<LocalAppState>,
    Json(req): Json<WaitForSchemaRequest>,
) -> Result<impl IntoResponse, HttpResponseError> {
    let identity = must_be_admin_from_key(
        st.application.app_auth(),
        st.instance_name.clone(),
        req.admin_key,
    )
    .await?;
    identity.require_operation(keybroker::DeploymentOp::Deploy)?;
    let timeout = Duration::from_millis(req.timeout_ms.unwrap_or(DEFAULT_SCHEMA_TIMEOUT_MS) as u64);
    let schema_change = req.schema_change.try_into()?;

    // In dry_run mode, we commit the schema changes in start_push so we can
    // validate the schema against existing data.
    let resp = st
        .application
        .wait_for_schema(identity, schema_change, timeout)
        .await?;
    Ok(Json(SchemaStatusJson::from(resp)))
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FinishPushRequest {
    #[serde(skip_serializing)]
    pub admin_key: String,
    /// Omitted by legacy clients. Identifies a bounded durable finish replay.
    #[serde(default, skip_serializing)]
    pub operation_id: Option<String>,
    #[serde(default, skip_serializing)]
    pub operation_session_id: Option<String>,
    /// Correlates a lost response with completion of this exact handler.
    /// Transport identity is independent of the durable activation replay
    /// identity.
    #[serde(default, skip_serializing)]
    finish_attempt: Option<common::execution_context::ExecutionId>,
    start_push: SerializedStartPushResponse,
    pub dry_run: bool,
    pub message: Option<String>,
    #[serde(default)]
    pub native_resident: Option<model::source_packages::native::NativeResidentActivation>,
    #[serde(default)]
    pub force_node_cutover: bool,
}

/// Internal version that returns the commit timestamp for use by conductor
pub async fn finish_push_internal(
    st: &LocalAppState,
    request_context: RequestContext,
    req: FinishPushRequest,
) -> anyhow::Result<(SerializedFinishPushDiff, Option<common::types::Timestamp>)> {
    let identity = must_be_admin_from_key(
        st.application.app_auth(),
        st.instance_name.clone(),
        req.admin_key.clone(),
    )
    .await?;
    identity.require_operation(keybroker::DeploymentOp::Deploy)?;

    anyhow::ensure!(
        req.finish_attempt.is_none() || (req.operation_session_id.is_some() && !req.dry_run),
        ErrorMetadata::bad_request(
            "InvalidDeploymentOperation",
            "A finish attempt requires a session-bound publication"
        )
    );
    if req.operation_session_id.is_some() {
        anyhow::ensure!(
            req.operation_id.is_some(),
            ErrorMetadata::bad_request(
                "InvalidDeploymentOperation",
                "A deployment operation session requires an operation ID"
            )
        );
    }

    // The exclusive prepared lease precedes receipt lookup and force-capable
    // cutover admission. Keep it through the application call, even if cancel
    // or expiry revokes preparation while this finish still owns its sources.
    let (prepared_lease, operation) = if let Some(operation_id) = &req.operation_id {
        let expires = crate::deployment_operations::operation_expiry(
            operation_id,
            st.deployment_operations.now(),
        )?;
        let input_sha256 =
            crate::deployment_operations::normalized_digest(&mut serde_json::to_value(&req)?)?;
        let prepared = st.deployment_operations.prepared(
            operation_id,
            req.operation_session_id.as_deref(),
            serde_json::to_value(&req.start_push)?,
        )?;
        let operation = application::deploy_config::FinishPushOperation {
            operation_id: operation_id.clone(),
            input_sha256: input_sha256.as_hex(),
            expires_unix_seconds: i64::try_from(
                expires.duration_since(std::time::UNIX_EPOCH)?.as_secs(),
            )?,
            prepared: prepared.as_ref().map(|lease| lease.sources.clone()),
        };
        (prepared, Some(operation))
    } else {
        (None, None)
    };

    if req.force_node_cutover && !req.dry_run {
        anyhow::ensure!(
            req.start_push.node_executor_cutover_protocol_version == Some(1),
            ErrorMetadata::bad_request(
                "NodeExecutorCutoverProtocolUnsupported",
                "This backend does not advertise forced Node executor cutover protocol version 1",
            )
        );
    }
    let start_push = StartPushResponse::try_from(req.start_push)?;
    let message = req.message.map(PushMessage::try_from).transpose()?;

    // A dry run retains schema validation from start_push, but never activates
    // code. It still rejects conflicting receipts or missing preparation.
    if req.dry_run {
        if let Some(operation) = &operation {
            let mut tx = st.application.begin(identity).await?;
            if let Some((diff, ts)) = operation.validate(&mut tx).await? {
                return Ok((diff, Some(ts)));
            }
        }
        tracing::info!("Skipping finish_push in dry run");
        let empty_diff = FinishPushDiff::default();
        return Ok((SerializedFinishPushDiff::try_from(empty_diff)?, None));
    }

    if let Some((diff, ts)) = st
        .application
        .validate_finish_before_admission(
            identity.clone(),
            operation.as_ref(),
            &start_push,
            req.native_resident.as_ref(),
            req.force_node_cutover,
        )
        .await?
    {
        return Ok((diff, Some(ts)));
    }

    if let Some(activation) = &req.native_resident {
        activation.validate()?;
        if let Some(target) = &activation.target {
            st.native_resident
                .prepare(target, req.force_node_cutover)
                .await?;
        }
    }

    let st = st.clone();
    // The accepted owner retains its prepared-operation lease until publication
    // is terminal. Dropping an HTTP waiter must not advertise an idle finish
    // while the application's detached database commit can still run.
    tokio::spawn(async move {
        let (resp, ts) = st
            .application
            .finish_push(
                identity,
                request_context,
                start_push,
                message,
                req.native_resident,
                &st.native_resident,
                req.force_node_cutover,
                operation,
            )
            .await
            .map_err(|e| {
                if e.short_msg() == "NodeExecutorCutoverFailedAfterCommit" {
                    e
                } else {
                    e.wrap_error_message(|msg| format!("Hit an error while pushing:\n{msg}"))
                }
            })?;
        // A racing replay has the same historical-only meaning as the early
        // return above. Only a fresh commit completes this handler's runtime handoff.
        if !resp.is_activation_replay() {
            crate::native_resident::reconcile(&st.application, &st.native_resident)
                .await
                .with_context(|| {
                    ErrorMetadata::overloaded(
                        "NativeResidentReconciliationFailedAfterCommit",
                        format!(
                            "Deployment committed at {ts}, but native resident selection \
                             reconciliation failed."
                        ),
                    )
                })?;
            if let (Some(lease), Some(attempt)) = (prepared_lease, req.finish_attempt) {
                lease.complete(attempt);
            }
        }
        Ok((resp, Some(ts)))
    })
    .await
    .context("deployment finish owner failed")?
}

pub async fn finish_push(
    MtState(st): MtState<LocalAppState>,
    ExtractRequestId(request_id): ExtractRequestId,
    ExtractRequestMetadata(request_metadata): ExtractRequestMetadata,
    Json(req): Json<FinishPushRequest>,
) -> Result<impl IntoResponse, HttpResponseError> {
    let request_context = RequestContext::new(request_id, request_metadata);
    let (diff, _ts) = finish_push_internal(&st, request_context, req).await?;
    Ok(Json(diff))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReportPushCompletedRequest {
    admin_key: String,
    spans: Vec<SerializedCompletedSpan>,
}

pub async fn report_push_completed(
    st: LocalAppState,
    req: ReportPushCompletedRequest,
) -> anyhow::Result<Vec<SerializedCompletedSpan>> {
    let identity = must_be_admin_from_key(
        st.application.app_auth(),
        st.instance_name.clone(),
        req.admin_key.clone(),
    )
    .await?;
    identity.require_operation(keybroker::DeploymentOp::Deploy)?;
    Ok(req.spans)
}

#[debug_handler]
pub async fn report_push_completed_handler(
    State(st): State<LocalAppState>,
    Json(req): Json<ReportPushCompletedRequest>,
) -> Result<impl IntoResponse, HttpResponseError> {
    let spans = report_push_completed(st, req).await?;
    tracing::debug!("Received spans: {:?}", spans);
    Ok(Json(()))
}

pub use application::deploy_config::SerializedFinishPushDiff;

#[serde_as]
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SerializedCompletedSpan {
    #[serde_as(as = "LittleEndian<Base64<UrlSafe, Unpadded>>")]
    pub trace_id: u128,
    #[serde_as(as = "LittleEndian<Base64<UrlSafe, Unpadded>>")]
    pub parent_id: u64,
    #[serde_as(as = "LittleEndian<Base64<UrlSafe, Unpadded>>")]
    pub span_id: u64,
    #[serde_as(as = "LittleEndian<Base64<UrlSafe, Unpadded>>")]
    pub begin_time_unix_ns: u64,
    #[serde_as(as = "LittleEndian<Base64<UrlSafe, Unpadded>>")]
    pub duration_ns: u64,
    pub name: String,
    pub properties: BTreeMap<String, String>,
    pub events: Vec<SerializedEventRecord>,
}

#[serde_as]
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SerializedEventRecord {
    pub name: String,
    #[serde_as(as = "LittleEndian<Base64<UrlSafe, Unpadded>>")]
    pub timestamp_unix_ns: u64,
    pub properties: BTreeMap<String, String>,
}

struct LittleEndian<A>(std::marker::PhantomData<A>);

impl<'de, A: DeserializeAs<'de, [u8; 16]>> DeserializeAs<'de, u128> for LittleEndian<A> {
    fn deserialize_as<D: Deserializer<'de>>(deserializer: D) -> Result<u128, D::Error> {
        A::deserialize_as(deserializer).map(u128::from_le_bytes)
    }
}

impl<'de, A: DeserializeAs<'de, [u8; 8]>> DeserializeAs<'de, u64> for LittleEndian<A> {
    fn deserialize_as<D: Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
        A::deserialize_as(deserializer).map(u64::from_le_bytes)
    }
}
