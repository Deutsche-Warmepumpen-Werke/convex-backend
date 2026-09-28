use std::{
    collections::{
        BTreeMap,
        BTreeSet,
    },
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
    NodeDependencyJson,
    SchemaStatusJson,
    SerializedExternalDepsPackageSelection,
    SourceKeyedRuntimeActivation,
    SourceKeyedRuntimeExpectedPrior,
    StagedValidatorState,
    StartPushRequest,
    StartPushResponse,
    TablePrediction,
};
use axum::{
    body::{
        Body,
        Bytes,
    },
    debug_handler,
    extract::State,
    http::header,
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
    types::{
        NodeDependency,
        Timestamp,
    },
};
use errors::{
    ErrorMetadata,
    ErrorMetadataAnyhowExt,
};
use futures::TryStreamExt;
use futures_async_stream::try_stream;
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
    external_packages::types::{
        ExternalDepsPackageId,
        ExternalDepsPackageSelection,
    },
    modules::module_versions::SerializedAnalyzedModule,
    source_packages::types::{
        PushSourcePackages,
        SourcePackage,
        SourcePackageEnvironment,
        SourcePackageRuntimeGeneration,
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
use storage::StorageGetStream;
use value::{
    base64,
    sha256::Sha256Digest,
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

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PrepareExternalDepsRequest {
    admin_key: String,
    node_dependencies: Vec<NodeDependencyJson>,
    // A frozen cross-target deployment imports its exact archive instead of
    // asking the destination to resolve and rebuild the dependencies again.
    #[serde(
        default,
        deserialize_with = "ImportedExternalDepsArchive::deserialize_present"
    )]
    archive: Option<ImportedExternalDepsArchive>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ImportedExternalDepsArchive {
    sha256: String,
    bytes: String,
}

impl ImportedExternalDepsArchive {
    fn deserialize_present<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<Self>, D::Error> {
        Self::deserialize(deserializer).map(Some)
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PreparedExternalDepsPackage {
    kind: &'static str,
    id: String,
    sha256: String,
    storage_key: String,
    size: usize,
    dependencies: Vec<PreparedNodeDependency>,
}

#[derive(Serialize)]
pub struct PreparedNodeDependency {
    package: String,
    version: String,
}

pub async fn prepare_external_deps(
    State(st): State<LocalAppState>,
    Json(req): Json<PrepareExternalDepsRequest>,
) -> Result<impl IntoResponse, HttpResponseError> {
    let identity = must_be_admin_from_key(
        st.application.app_auth(),
        st.instance_name.clone(),
        req.admin_key,
    )
    .await?;
    identity.require_operation(keybroker::DeploymentOp::Deploy)?;
    let dependencies: Vec<NodeDependency> =
        req.node_dependencies.into_iter().map(Into::into).collect();
    if dependencies.is_empty()
        || dependencies
            .iter()
            .map(|dependency| &dependency.package)
            .collect::<BTreeSet<_>>()
            .len()
            != dependencies.len()
    {
        return Err(anyhow::anyhow!(ErrorMetadata::bad_request(
            "InvalidExternalModules",
            "Dependency preparation requires nonempty dependencies with unique package names",
        ))
        .into());
    }
    let (id, package) = match req.archive {
        None => {
            st.application
                .build_external_node_deps(dependencies.clone())
                .await?
        },
        Some(archive) => {
            let sha256 = const_hex::decode(&archive.sha256)
                .ok()
                .and_then(|bytes| Sha256Digest::try_from(bytes).ok())
                .ok_or_else(|| {
                    anyhow::anyhow!(ErrorMetadata::bad_request(
                        "InvalidExternalDepsPackage",
                        "Imported dependency archive SHA-256 is invalid"
                    ))
                })?;
            let bytes = base64::decode_urlsafe(&archive.bytes).map_err(|_| {
                anyhow::anyhow!(ErrorMetadata::bad_request(
                    "InvalidExternalDepsPackage",
                    "Imported dependency archive encoding is invalid"
                ))
            })?;
            tokio::time::timeout(
                Duration::from_secs(300),
                st.application.import_external_node_deps(
                    dependencies.clone(),
                    bytes.into(),
                    sha256,
                ),
            )
            .await
            .map_err(|_| anyhow::anyhow!("External dependency import timed out"))??
        },
    };
    package.validate_dependencies(&dependencies)?;
    package.package_size.verify_size()?;
    let mut dependencies: Vec<_> = package
        .deps
        .into_iter()
        .map(|dependency| PreparedNodeDependency {
            package: dependency.package,
            version: dependency.version,
        })
        .collect();
    dependencies.sort_by(|left, right| {
        (&left.package, &left.version).cmp(&(&right.package, &right.version))
    });
    Ok(Json(PreparedExternalDepsPackage {
        kind: "convex-external-deps-package-v1",
        id: id.into(),
        sha256: package.sha256.as_hex(),
        storage_key: package.storage_key.to_string(),
        size: package.package_size.zipped_size_bytes,
        dependencies,
    }))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DownloadExternalDepsRequest {
    admin_key: String,
    id: String,
    sha256: String,
}

pub async fn download_external_deps(
    State(st): State<LocalAppState>,
    Json(req): Json<DownloadExternalDepsRequest>,
) -> Result<impl IntoResponse, HttpResponseError> {
    let identity = must_be_admin_from_key(
        st.application.app_auth(),
        st.instance_name.clone(),
        req.admin_key,
    )
    .await?;
    identity.require_operation(keybroker::DeploymentOp::Deploy)?;
    let selection: ExternalDepsPackageSelection = SerializedExternalDepsPackageSelection {
        id: req.id,
        sha256: req.sha256,
    }
    .try_into()
    .map_err(|_| {
        anyhow::anyhow!(ErrorMetadata::bad_request(
            "InvalidExternalDepsPackage",
            "Invalid external dependency package selection",
        ))
    })?;
    // One deadline covers storage lookup and body streaming, including retries.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(300);
    let archive = tokio::time::timeout_at(
        deadline,
        st.application.download_external_node_deps(&selection),
    )
    .await
    .map_err(|_| anyhow::anyhow!("External dependency download timed out"))??;
    Ok((
        [
            (header::CONTENT_TYPE, "application/zip".to_owned()),
            (header::CONTENT_LENGTH, archive.content_length.to_string()),
            (header::CACHE_CONTROL, "private, no-store".to_owned()),
        ],
        Body::from_stream(external_deps_download_stream(archive, deadline)),
    ))
}

#[try_stream(ok = Bytes, error = std::io::Error)]
async fn external_deps_download_stream(
    mut archive: StorageGetStream,
    deadline: tokio::time::Instant,
) {
    let mut remaining = usize::try_from(archive.content_length)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
    loop {
        if tokio::time::Instant::now() >= deadline {
            Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "External dependency download timed out",
            ))?;
        }
        let chunk = tokio::time::timeout_at(deadline, archive.stream.try_next())
            .await
            .map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "External dependency download timed out",
                )
            })??;
        let Some(chunk) = chunk else {
            if remaining != 0 {
                Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "External dependency archive ended before its declared size",
                ))?;
            }
            break;
        };
        // Storage streams may end successfully without yielding the requested range.
        // Enforce the admitted byte count here, not only the response header.
        remaining = remaining.checked_sub(chunk.len()).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "External dependency archive exceeds its declared size",
            )
        })?;
        yield chunk;
    }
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
    pub source_keyed_runtime_activation: Option<SerializedSourceKeyedRuntimeActivation>,
    #[serde(default)]
    pub native_resident: Option<model::source_packages::native::NativeResidentActivation>,
    #[serde(default)]
    pub force_node_cutover: bool,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SerializedSourceKeyedRuntimeGeneration {
    deployment_sha256: String,
    generation_manifest_sha256: String,
    generation_sha256: String,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SerializedSourceKeyedRuntimeExpectedPrior {
    source_package_id: String,
    source_package_sha256: String,
    source_package_runtime_content_sha256: Option<String>,
    runtime_generation: Option<SerializedSourceKeyedRuntimeGeneration>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SerializedSourceKeyedRuntimeActivation {
    expected_prior: SerializedSourceKeyedRuntimeExpectedPrior,
    target_generation: SerializedSourceKeyedRuntimeGeneration,
}

fn parse_source_keyed_runtime_sha256(
    value: String,
    field_name: &'static str,
) -> anyhow::Result<Sha256Digest> {
    anyhow::ensure!(
        value.len() == 64
            && value
                .bytes()
                .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f')),
        ErrorMetadata::bad_request(
            "InvalidSourceKeyedRuntimeActivation",
            format!("{field_name} must be a lowercase 64-character SHA-256 digest"),
        )
    );
    let bytes = const_hex::decode(value).map_err(|_| {
        anyhow::Error::new(ErrorMetadata::bad_request(
            "InvalidSourceKeyedRuntimeActivation",
            format!("{field_name} is not a valid SHA-256 digest"),
        ))
    })?;
    let bytes: [u8; 32] = bytes.try_into().map_err(|_| {
        anyhow::Error::new(ErrorMetadata::bad_request(
            "InvalidSourceKeyedRuntimeActivation",
            format!("{field_name} is not a valid SHA-256 digest"),
        ))
    })?;
    Ok(Sha256Digest::from(bytes))
}

impl TryFrom<SerializedSourceKeyedRuntimeGeneration> for SourcePackageRuntimeGeneration {
    type Error = anyhow::Error;

    fn try_from(value: SerializedSourceKeyedRuntimeGeneration) -> anyhow::Result<Self> {
        Ok(Self {
            deployment_sha256: parse_source_keyed_runtime_sha256(
                value.deployment_sha256,
                "deploymentSha256",
            )?,
            generation_manifest_sha256: parse_source_keyed_runtime_sha256(
                value.generation_manifest_sha256,
                "generationManifestSha256",
            )?,
            generation_sha256: parse_source_keyed_runtime_sha256(
                value.generation_sha256,
                "generationSha256",
            )?,
        })
    }
}

impl TryFrom<SerializedSourceKeyedRuntimeActivation> for SourceKeyedRuntimeActivation {
    type Error = anyhow::Error;

    fn try_from(value: SerializedSourceKeyedRuntimeActivation) -> anyhow::Result<Self> {
        let expected_prior = value.expected_prior;
        let source_package_id = DeveloperDocumentId::decode(&expected_prior.source_package_id)
            .map_err(|_| {
                anyhow::Error::new(ErrorMetadata::bad_request(
                    "InvalidSourceKeyedRuntimeActivation",
                    "sourcePackageId is invalid",
                ))
            })?;
        Ok(Self {
            expected_prior: SourceKeyedRuntimeExpectedPrior {
                source_package_id,
                source_package_sha256: parse_source_keyed_runtime_sha256(
                    expected_prior.source_package_sha256,
                    "sourcePackageSha256",
                )?,
                source_package_runtime_content_sha256: expected_prior
                    .source_package_runtime_content_sha256
                    .map(|sha256| {
                        parse_source_keyed_runtime_sha256(
                            sha256,
                            "sourcePackageRuntimeContentSha256",
                        )
                    })
                    .transpose()?,
                runtime_generation: expected_prior
                    .runtime_generation
                    .map(TryInto::try_into)
                    .transpose()?,
            },
            target_generation: value.target_generation.try_into()?,
        })
    }
}

#[cfg(test)]
mod source_keyed_runtime_activation_tests {
    use super::*;

    fn prepared_response_json() -> JsonValue {
        // Use the actual response DTO, including JSON-valued validator literals
        // and configuration. Its serializer supplies all optional defaults.
        let response: SerializedStartPushResponse = serde_json::from_value(serde_json::json!({
            "environmentVariables": {}, "componentDefinitionPackages": {}, "appAuth": [],
            "analysis": {"": {
                "definition": {
                    "path": "", "definitionType": {"type": "app"},
                    "childComponents": [], "exports": {"type": "branch", "branch": []}
                },
                "schema": {"schemaValidation": true, "tables": [{
                    "tableName": "items", "indexes": [],
                    "documentType": {"type": "object", "value": {
                        "revision": {"optional": false, "fieldType": {"type": "literal", "value": 1.0}}
                    }}
                }]},
                "functions": {}, "udfConfig": {"nested": [{"b": 2.0, "a": true}]}
            }},
            "app": {
                "definitionPath": "", "componentPath": "", "args": {}, "childComponents": {},
                "httpRoutes": {"mounts": []}, "exports": {}
            },
            "schemaChange": {"allocatedComponentIds": {}, "schemaIds": {}},
            "nodeExecutorCutoverProtocolVersion": 1
        })).unwrap();
        serde_json::to_value(response).unwrap()
    }

    #[test]
    fn prepared_response_identity_survives_typed_javascript_echo() {
        use crate::deployment_operations::normalized_digest;

        let mut prepared = prepared_response_json();
        // The status endpoint wraps this serialized result. JSON.parse followed
        // by JSON.stringify spells these integral floats as integer tokens.
        let status =
            serde_json::to_vec(&serde_json::json!({"state": "completed", "result": prepared}))
                .unwrap();
        let mut echo = serde_json::from_slice::<JsonValue>(&status).unwrap()["result"].take();
        let literal = "/analysis//schema/tables/0/documentType/value/revision/fieldType/value";
        assert!(echo.pointer(literal).unwrap().is_f64());
        *echo.pointer_mut(literal).unwrap() = serde_json::json!(1);
        echo["analysis"][""]["udfConfig"]["nested"][0]["b"] = serde_json::json!(2);
        echo.as_object_mut().unwrap().remove("externalDepsId");
        echo["app"].as_object_mut().unwrap().remove("env");
        echo["schemaChange"]
            .as_object_mut()
            .unwrap()
            .remove("indexDiffs");
        let req: FinishPushRequest = serde_json::from_value(serde_json::json!({
            "adminKey": "test-only", "startPush": echo, "dryRun": false
        }))
        .unwrap();
        let mut decoded = serde_json::to_value(req.start_push).unwrap();
        assert!(decoded.pointer(literal).unwrap().is_u64());
        assert_ne!(
            serde_json::to_vec(&prepared).unwrap(),
            serde_json::to_vec(&decoded).unwrap()
        );
        assert_eq!(
            normalized_digest(&mut prepared).unwrap(),
            normalized_digest(&mut decoded).unwrap()
        );
        *decoded.pointer_mut(literal).unwrap() = serde_json::json!(2);
        assert_ne!(
            normalized_digest(&mut prepared).unwrap(),
            normalized_digest(&mut decoded).unwrap()
        );
    }

    #[test]
    fn prepared_schema_literal_preserves_signed_zero() {
        use common::schemas::validator::LiteralValidator;

        use crate::deployment_operations::normalized_digest;

        let literal = LiteralValidator::Float64((-0.0).into());
        let encoded = JsonValue::try_from(literal.clone()).unwrap();
        // Exercise the schema encoder, not only ConvexValue's encoder: the
        // literal's sign must survive before the operation digest is computed.
        assert!(encoded.get("$float").is_some());
        let mut prepared = prepared_response_json();
        let path = "/analysis//schema/tables/0/documentType/value/revision/fieldType/value";
        *prepared.pointer_mut(path).unwrap() = encoded;
        let request = serde_json::to_vec(&serde_json::json!({
            "adminKey": "test-only", "startPush": prepared, "dryRun": false
        }))
        .unwrap();
        // JSON.parse/stringify leaves the encoded string payload unchanged.
        let request: FinishPushRequest = serde_json::from_slice(&request).unwrap();
        let mut decoded = serde_json::to_value(request.start_push).unwrap();
        assert_eq!(
            LiteralValidator::try_from(decoded.pointer(path).unwrap().clone()).unwrap(),
            literal
        );
        assert_eq!(
            normalized_digest(&mut prepared).unwrap(),
            normalized_digest(&mut decoded).unwrap()
        );
        *decoded.pointer_mut(path).unwrap() = serde_json::json!(0);
        assert_ne!(
            normalized_digest(&mut prepared).unwrap(),
            normalized_digest(&mut decoded).unwrap()
        );
        // Using the shared Convex encoder must not admit special literals that
        // the schema contract already rejects.
        for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert!(JsonValue::try_from(LiteralValidator::Float64(value.into())).is_err());
        }
    }

    #[test]
    fn finish_replay_identity_binds_the_complete_typed_request() {
        fn digest(request: JsonValue) -> Sha256Digest {
            let request: FinishPushRequest = serde_json::from_value(request).unwrap();
            crate::deployment_operations::normalized_digest(
                &mut serde_json::to_value(request).unwrap(),
            )
            .unwrap()
        }
        let request = serde_json::json!({
            "adminKey": "test-only", "operationId": "operation", "operationSessionId": "session",
            "startPush": prepared_response_json(), "dryRun": false,
            "sourceKeyedRuntimeActivation": activation_json(),
            "nativeResident": {"expectedPrior": null, "target": null, "applicationContract": null}
        });
        let expected = digest(request.clone());
        let mut equivalent = request.clone();
        equivalent["adminKey"] = "replacement-credential".into();
        equivalent["operationId"] = "another-operation".into();
        equivalent["operationSessionId"] = "another-session".into();
        equivalent["finishAttempt"] =
            serde_json::json!(common::execution_context::ExecutionId::new());
        equivalent["message"] = JsonValue::Null;
        equivalent["forceNodeCutover"] = false.into();
        assert_eq!(expected, digest(equivalent));
        for (path, replacement) in [
            ("/dryRun", serde_json::json!(true)),
            (
                "/sourceKeyedRuntimeActivation/expectedPrior/sourcePackageId",
                serde_json::json!("different-source"),
            ),
            (
                "/sourceKeyedRuntimeActivation/targetGeneration/generationSha256",
                serde_json::json!("9".repeat(64)),
            ),
            (
                "/nativeResident/applicationContract",
                serde_json::json!("example-v1"),
            ),
            (
                "/startPush/analysis//udfConfig/nested/0/b",
                serde_json::json!(3),
            ),
        ] {
            let mut changed = request.clone();
            *changed.pointer_mut(path).unwrap() = replacement;
            assert_ne!(expected, digest(changed));
        }
        for (field, replacement) in [
            ("message", serde_json::json!("changed")),
            ("forceNodeCutover", serde_json::json!(true)),
        ] {
            let mut changed = request.clone();
            changed[field] = replacement;
            assert_ne!(expected, digest(changed));
        }
        for field in ["dryRun", "forceNodeCutover"] {
            let mut malformed = request.clone();
            malformed[field] = JsonValue::Null;
            assert!(serde_json::from_value::<FinishPushRequest>(malformed).is_err());
        }
        // Number spelling equivalence applies to JSON-valued fields; it does
        // not bypass the integer contract of typed protocol fields.
        let mut malformed = request;
        malformed["startPush"]["nodeExecutorCutoverProtocolVersion"] = serde_json::json!(1.0);
        assert!(serde_json::from_value::<FinishPushRequest>(malformed).is_err());
    }

    #[test]
    fn external_deps_archive_import_is_explicit_and_ordinary_preparation_is_unchanged() {
        let mut request = serde_json::json!({
            "adminKey": "test-only",
            "nodeDependencies": [{ "name": "example-package", "version": "1.0.0" }],
        });
        assert!(
            serde_json::from_value::<PrepareExternalDepsRequest>(request.clone())
                .unwrap()
                .archive
                .is_none()
        );
        request["archive"] = serde_json::json!({ "sha256": "a".repeat(64), "bytes": "ZXhhbXBsZQ" });
        assert!(
            serde_json::from_value::<PrepareExternalDepsRequest>(request.clone())
                .unwrap()
                .archive
                .is_some()
        );
        request["archive"] = JsonValue::Null;
        assert!(serde_json::from_value::<PrepareExternalDepsRequest>(request).is_err());
    }

    #[tokio::test]
    async fn external_deps_download_stream_preserves_bytes_and_propagates_storage_errors() {
        use futures::{
            stream,
            StreamExt,
        };

        for (content_length, chunks, expected_error) in [
            (
                3,
                vec![Ok(Bytes::from_static(b"a")), Ok(Bytes::from_static(b"bc"))],
                None,
            ),
            (
                3,
                vec![Err(std::io::Error::other("storage read failed"))],
                Some(std::io::ErrorKind::Other),
            ),
            (
                3,
                vec![Ok(Bytes::from_static(b"ab"))],
                Some(std::io::ErrorKind::UnexpectedEof),
            ),
            (
                3,
                vec![Ok(Bytes::from_static(b"abcd"))],
                Some(std::io::ErrorKind::InvalidData),
            ),
        ] {
            let archive = StorageGetStream {
                content_length,
                stream: stream::iter(chunks).boxed(),
            };
            let result = external_deps_download_stream(
                archive,
                tokio::time::Instant::now() + Duration::from_secs(5),
            )
            .try_collect::<Vec<_>>()
            .await;
            match expected_error {
                None => assert_eq!(result.unwrap().concat(), b"abc"),
                Some(kind) => assert_eq!(result.unwrap_err().kind(), kind),
            }
        }
    }

    #[tokio::test]
    async fn external_deps_download_stream_times_out_and_drops_cancelled_reads() {
        use futures::{
            stream,
            FutureExt,
            StreamExt,
        };

        for (stream, timeout) in [
            (stream::pending().boxed(), Duration::ZERO),
            (
                stream::iter([Ok(Bytes::from_static(b"abc"))]).boxed(),
                Duration::ZERO,
            ),
            (stream::pending().boxed(), Duration::from_millis(1)),
        ] {
            let archive = StorageGetStream {
                content_length: 3,
                stream,
            };
            let error =
                external_deps_download_stream(archive, tokio::time::Instant::now() + timeout)
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap_err();
            assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
        }

        let (sender, receiver) = tokio::sync::oneshot::channel::<()>();
        let archive = StorageGetStream {
            content_length: 3,
            stream: stream::once(async move {
                let _sender = sender;
                std::future::pending::<std::io::Result<Bytes>>().await
            })
            .boxed(),
        };
        let mut download = external_deps_download_stream(
            archive,
            tokio::time::Instant::now() + Duration::from_secs(5),
        )
        .boxed();
        assert!(download.try_next().now_or_never().is_none());
        drop(download);
        assert!(receiver.await.is_err());
    }

    #[test]
    fn external_deps_selection_is_exact_and_ordinary_requests_may_omit_it() {
        let mut request = serde_json::json!({
            "adminKey": "test-only",
            "functions": "convex/",
            "appDefinition": {
                "definition": null, "dependencies": [], "schema": null,
                "changedModules": [], "unchangedModuleHashes": [], "udfServerVersion": "1.0.0",
            },
            "componentDefinitions": [],
            "nodeDependencies": [{ "name": "example-package", "version": "1.0.0" }],
            "nodeVersion": "24",
        });
        let ordinary: StartPushRequest = serde_json::from_value(request.clone()).unwrap();
        assert!(ordinary
            .into_project_config()
            .unwrap()
            .external_deps_package
            .is_none());
        request["externalDepsPackage"] = JsonValue::Null;
        assert!(serde_json::from_value::<StartPushRequest>(request.clone()).is_err());
        request["externalDepsPackage"] = serde_json::json!({
            "id": DeveloperDocumentId::MIN.encode(), "sha256": "a".repeat(64),
        });
        let selected: StartPushRequest = serde_json::from_value(request.clone()).unwrap();
        let selection = selected
            .into_project_config()
            .unwrap()
            .external_deps_package
            .unwrap();
        assert_eq!(selection.sha256, Sha256Digest::from([0xaa; 32]));
        assert_eq!(selection.id, DeveloperDocumentId::MIN.into());
        for invalid in ["A".repeat(64), "g".repeat(64), "a".repeat(63)] {
            request["externalDepsPackage"]["sha256"] = invalid.into();
            let parsed: StartPushRequest = serde_json::from_value(request.clone()).unwrap();
            assert!(parsed.into_project_config().is_err());
        }
        request["externalDepsPackage"]["storageKey"] = "unexpected".into();
        assert!(serde_json::from_value::<StartPushRequest>(request).is_err());
    }

    fn activation_json() -> JsonValue {
        serde_json::json!({
            "expectedPrior": {
                "sourcePackageId": DeveloperDocumentId::MIN.encode(),
                "sourcePackageSha256": "4".repeat(64),
                "sourcePackageRuntimeContentSha256": "5".repeat(64),
                "runtimeGeneration": {
                    "deploymentSha256": "1".repeat(64),
                    "generationManifestSha256": "2".repeat(64),
                    "generationSha256": "3".repeat(64),
                },
            },
            "targetGeneration": {
                "deploymentSha256": "6".repeat(64),
                "generationManifestSha256": "7".repeat(64),
                "generationSha256": "8".repeat(64),
            },
        })
    }

    #[test]
    fn parses_exact_source_keyed_runtime_activation() {
        let serialized: SerializedSourceKeyedRuntimeActivation =
            serde_json::from_value(activation_json()).unwrap();
        let activation = SourceKeyedRuntimeActivation::try_from(serialized).unwrap();

        assert_eq!(
            activation,
            SourceKeyedRuntimeActivation {
                expected_prior: SourceKeyedRuntimeExpectedPrior {
                    source_package_id: DeveloperDocumentId::MIN,
                    source_package_sha256: Sha256Digest::from([0x44; 32]),
                    source_package_runtime_content_sha256: Some(Sha256Digest::from([0x55; 32])),
                    runtime_generation: Some(SourcePackageRuntimeGeneration {
                        deployment_sha256: Sha256Digest::from([0x11; 32]),
                        generation_manifest_sha256: Sha256Digest::from([0x22; 32]),
                        generation_sha256: Sha256Digest::from([0x33; 32]),
                    }),
                },
                target_generation: SourcePackageRuntimeGeneration {
                    deployment_sha256: Sha256Digest::from([0x66; 32]),
                    generation_manifest_sha256: Sha256Digest::from([0x77; 32]),
                    generation_sha256: Sha256Digest::from([0x88; 32]),
                },
            }
        );
    }

    #[test]
    fn rejects_non_lowercase_source_keyed_runtime_digests() {
        for invalid_digest in ["A".repeat(64), "g".repeat(64), "1".repeat(63)] {
            let mut value = activation_json();
            value["targetGeneration"]["generationSha256"] = invalid_digest.into();
            let serialized: SerializedSourceKeyedRuntimeActivation =
                serde_json::from_value(value).unwrap();
            let error = SourceKeyedRuntimeActivation::try_from(serialized)
                .err()
                .expect("invalid digest must be rejected");
            assert!(error
                .to_string()
                .contains("must be a lowercase 64-character SHA-256 digest"));
        }
    }

    #[test]
    fn rejects_unknown_source_keyed_runtime_activation_fields() {
        for path in ["expectedPrior", "targetGeneration"] {
            let mut value = activation_json();
            value[path]["unexpected"] = true.into();
            let error = serde_json::from_value::<SerializedSourceKeyedRuntimeActivation>(value)
                .err()
                .expect("unknown nested field must be rejected");
            assert!(error.to_string().contains("unknown field `unexpected`"));
        }
    }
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
    let source_keyed_runtime_activation: Option<SourceKeyedRuntimeActivation> = req
        .source_keyed_runtime_activation
        .map(TryInto::try_into)
        .transpose()?;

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
            source_keyed_runtime_activation
                .as_ref()
                .map(|activation| &activation.expected_prior),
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
                source_keyed_runtime_activation,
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
