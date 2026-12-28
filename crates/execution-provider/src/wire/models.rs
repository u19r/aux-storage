use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EndpointManifest {
    #[serde(skip)]
    pub sdk_version: Option<String>,
    pub min_protocol_version: u32,
    pub max_protocol_version: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub protocol_mode: Option<ProtocolMode>,
    pub services: Vec<ManifestService>,
}
#[derive(Deserialize, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ProtocolMode {
    BidiStream,
    RequestResponse,
}
#[derive(Deserialize, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ManifestServiceKind {
    Service,
    VirtualObject,
    Workflow,
}
#[derive(Deserialize, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ManifestHandlerAccess {
    Exclusive,
    Shared,
    Workflow,
}
#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ManifestService {
    pub name: String,
    pub ty: ManifestServiceKind,
    pub handlers: Vec<ManifestHandler>,
    #[serde(flatten)]
    pub options: ManifestOptions,
    #[serde(default)]
    pub ingress_private: bool,
}
#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ManifestHandler {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ty: Option<ManifestHandlerAccess>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input: Option<InputPayload>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output: Option<OutputPayload>,
    #[serde(flatten)]
    pub options: ManifestOptions,
}
#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InputPayload {
    #[serde(default)]
    pub required: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub json_schema: Option<Box<RawValue>>,
}
#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OutputPayload {
    #[serde(default)]
    pub set_content_type_if_empty: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub json_schema: Option<Box<RawValue>>,
}
#[derive(Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ManifestOptions {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inactivity_timeout: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub abort_timeout: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub journal_retention: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idempotency_retention: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workflow_completion_retention: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub enable_lazy_state: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_policy_initial_interval: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_policy_max_interval: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_policy_max_attempts: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_policy_exponentiation_factor: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_policy_on_max_attempts: Option<ManifestRetryLimitAction>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ManifestRetryLimitAction {
    Pause,
    Kill,
}
