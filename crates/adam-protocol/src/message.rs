//! Session stream events, stream version 25 (`protocol/message.ts`).

use serde::{Deserialize, Serialize};
use url::Url;

use crate::action_types::{RuntimeActionRequest, RuntimeActionResult, ToolResultActionResult};
use crate::attachments::{
    decode_sandbox_ref, deserialize_url_file_part, has_internal_ref_scheme, is_sandbox_ref_url,
    is_serialized_url_file_part,
};
use crate::connection::ConnectionAuthorizationChallenge;
use crate::continuation_token::to_channel_local_continuation_token;
use crate::event_id::create_event_id;
use crate::input::{InputRequest, InputRequestKind, InputResponse};
use crate::json::{JsonObject, JsonValue};
use crate::routes::{create_eve_session_stream_route_path, create_eve_subagent_stream_route_path};
use crate::user_content::{FileData, TaggedFileData, UserContent, UserContentPart};

pub const EVE_SESSION_ID_HEADER: &str = "x-eve-session-id";
pub const EVE_STREAM_FORMAT_HEADER: &str = "x-eve-stream-format";
pub const EVE_STREAM_TAIL_INDEX_HEADER: &str = "x-eve-stream-tail-index";
pub const EVE_STREAM_VERSION_HEADER: &str = "x-eve-stream-version";
pub const EVE_MESSAGE_STREAM_CONTENT_TYPE: &str = "application/x-ndjson; charset=utf-8";
pub const EVE_MESSAGE_STREAM_FORMAT: &str = "ndjson";
pub const EVE_MESSAGE_STREAM_VERSION: &str = "25";

/// Version of transport control records understood by this release.
pub const EVE_STREAM_CONTROL_VERSION: &str = "1";
pub const EVE_STREAM_CONTROL_VERSION_QUERY: &str = "streamControlVersion";

/// Internal record emitted when a leased HTTP response should be renewed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamLeaseEndedControl {
    #[serde(rename = "$eve")]
    pub eve: StreamLeaseEndedMarker,
    pub version: StreamControlVersion1,
}

crate::literal_marker!(StreamLeaseEndedMarker = "stream.lease-ended");

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StreamControlVersion1;
impl Serialize for StreamControlVersion1 {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_u8(1)
    }
}
impl<'de> Deserialize<'de> for StreamControlVersion1 {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        match u64::deserialize(d)? {
            1 => Ok(Self),
            other => Err(serde::de::Error::custom(format!(
                "unsupported stream control version {other}"
            ))),
        }
    }
}

pub const EVE_STREAM_LEASE_ENDED_CONTROL: StreamLeaseEndedControl = StreamLeaseEndedControl {
    eve: StreamLeaseEndedMarker,
    version: StreamControlVersion1,
};

/// Returns the control record when a raw NDJSON value is one, rather than an event.
pub fn read_stream_control(value: &JsonValue) -> Option<StreamLeaseEndedControl> {
    value.get("$eve")?;
    StreamLeaseEndedControl::deserialize(value).ok()
}

/// eve-owned finish reason for one completed assistant step.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AssistantStepFinishReason {
    ContentFilter,
    Error,
    Length,
    Other,
    Stop,
    ToolCalls,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepCompletedProviderMetadata {
    pub gateway: GatewayMetadata,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GatewayMetadata {
    pub generation_id: String,
}

/// Durable metadata attached to one persisted session stream event.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventMeta {
    /// ISO-8601 emission time.
    pub at: String,
    /// Unique, lexicographically sortable identifier. Absent on streams persisted before v20.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// Server-issued message delivery identities, retained across the turn's workflow steps.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_ids: Option<Vec<String>>,
}

/// Normalized completion status for one emitted runtime action result.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ActionResultStatus {
    Completed,
    Failed,
    Rejected,
}

/// Stable failure payload projected onto `action.result`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActionResultError {
    pub code: String,
    pub message: String,
}

/// Invocation metadata attached to `session.started` for one child subagent session.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubagentSessionInvocationMetadata {
    pub kind: SubagentInvocationKind,
    pub parent_call_id: String,
    pub parent_session_id: String,
    pub parent_turn_id: String,
    pub name: String,
}

crate::literal_marker!(SubagentInvocationKind = "subagent");

/// Runtime identity metadata attached to `session.started`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RuntimeIdentity {
    pub agent_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_name: Option<String>,
    pub eve_version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub build: Option<RuntimeBuildIdentity>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RuntimeBuildIdentity {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deployed_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_branch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_sha: Option<String>,
}

/// Portable trace coordinates for correlating an eve run with an observability backend.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RuntimeTraceContext {
    /// Whether the span context was propagated from another process (a parsed `traceparent`).
    ///
    /// eve's `RuntimeTraceContext` is structurally open: a context parsed from `traceparent`
    /// carries `isRemote: true`, and `adoptedSpanContext` keeps it when a child turn links to its
    /// handed parent. Absent on the wire means local.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_remote: Option<bool>,
    pub trace_id: String,
    pub span_id: String,
    pub trace_flags: u32,
}

/// Turn-scoped client/page context accepted on the message route.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ClientContext {
    Text(String),
    Many(Vec<String>),
    Object(JsonObject),
}

/// JSON request accepted by the canonical message route.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum HandleMessageRequestBody {
    Message {
        message: UserContent,
        #[serde(
            rename = "clientContext",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        client_context: Option<ClientContext>,
        #[serde(
            rename = "outputSchema",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        output_schema: Option<JsonObject>,
    },
    InputResponses {
        #[serde(rename = "inputResponses")]
        input_responses: Vec<InputResponse>,
        #[serde(
            rename = "clientContext",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        client_context: Option<ClientContext>,
        #[serde(
            rename = "outputSchema",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        output_schema: Option<JsonObject>,
    },
}

// ---------------------------------------------------------------------------------------------
// Event data
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionStartedData {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub invocation: Option<SubagentSessionInvocationMetadata>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime: Option<RuntimeIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace: Option<RuntimeTraceContext>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TurnStartedData {
    pub sequence: u64,
    pub turn_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace: Option<RuntimeTraceContext>,
}

crate::literal_marker!(BackgroundTaskInputKind = "execution.background_task");

/// One structured part of a received user message: renderable metadata only.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum MessageReceivedPart {
    Text {
        text: String,
    },
    File {
        #[serde(rename = "mediaType")]
        media_type: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filename: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        size: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        url: Option<String>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MessageReceivedData {
    /// Present when eve, rather than a channel participant, authored the input.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<BackgroundTaskInputKind>,
    pub message: String,
    /// Verified initiating human for application-authenticated shared conversations.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parts: Option<Vec<MessageReceivedPart>>,
    pub sequence: u64,
    pub turn_id: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActionPresentation {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
}

pub type ActionPresentationByCallId = std::collections::BTreeMap<String, ActionPresentation>;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActionsRequestedData {
    pub actions: Vec<RuntimeActionRequest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub presentation: Option<ActionPresentationByCallId>,
    pub sequence: u64,
    pub step_index: u64,
    pub turn_id: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ApprovalCandidateOutcome {
    Pending,
    Rejected,
    Failed,
    TimedOut,
    Stale,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApprovalCandidateData {
    pub candidate_id: String,
    pub outcome: ApprovalCandidateOutcome,
    pub request_id: String,
    pub responder_principal_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub sequence: u64,
    pub step_index: u64,
    pub turn_id: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ApprovalSettledOutcome {
    Approved,
    Cancelled,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApprovalSettledData {
    /// The exact admitted inbox event of the deciding candidate, when proven by the child.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::deserialize_optional_receipt_id"
    )]
    pub deciding_receipt_id: Option<String>,
    pub outcome: ApprovalSettledOutcome,
    pub request_id: String,
    pub responder_principal_id: String,
    pub sequence: u64,
    pub step_index: u64,
    pub turn_id: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InputRequestedData {
    pub requests: Vec<InputRequest>,
    pub sequence: u64,
    pub step_index: u64,
    pub turn_id: String,
}

/// Authoritative terminal outcome for one human-input request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum InputResolutionOutcome {
    Answered,
    Approved,
    Denied,
    Ignored,
    Invalid,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InputResolution {
    pub kind: InputRequestKind,
    pub outcome: InputResolutionOutcome,
    pub request_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response: Option<InputResponse>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InputResolvedData {
    pub resolutions: Vec<InputResolution>,
    pub sequence: u64,
    pub step_index: u64,
    pub turn_id: String,
}

/// Native task ownership attached to a start receipt or its definitive outcome.
/// This is presentation provenance, never execution, caller, or responder authority.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TaskCallLifecycle {
    pub kind: String,
    /// Canonical invocation owner; reference receipts retain their own outer call coordinates.
    pub owner_turn_id: String,
    pub owner_call_id: String,
    pub session_id: String,
    pub turn_id: String,
    pub call_id: String,
    pub task_id: String,
    pub phase: TaskCallPhase,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum TaskCallPhase {
    Receipt,
    Outcome,
}

impl TaskCallLifecycle {
    pub fn matches_result(&self, result: &ActionResultData) -> bool {
        matches!(self.kind.as_str(), "tool" | "subagent")
            && !self.owner_turn_id.is_empty()
            && !self.owner_call_id.is_empty()
            && !self.session_id.is_empty()
            && !self.task_id.is_empty()
            && !self.turn_id.is_empty()
            && !self.call_id.is_empty()
            && self.turn_id == result.turn_id
            && self.call_id == result.result.call_id()
            && result.result.parent_call_id().is_none()
            && matches!(result.result, RuntimeActionResult::ToolResult(_))
            && match self.phase {
                TaskCallPhase::Receipt => {
                    result.status == ActionResultStatus::Completed && result.error.is_none()
                }
                TaskCallPhase::Outcome => matches!(
                    result.status,
                    ActionResultStatus::Completed | ActionResultStatus::Failed
                ),
            }
    }

    pub fn same_task(&self, other: &Self) -> bool {
        self.kind == other.kind
            && self.owner_turn_id == other.owner_turn_id
            && self.owner_call_id == other.owner_call_id
            && self.session_id == other.session_id
            && self.task_id == other.task_id
    }
    pub fn same_owner(&self, other: &Self) -> bool {
        self.same_task(other) && self.turn_id == other.turn_id && self.call_id == other.call_id
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActionResultData {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<Box<TaskCallLifecycle>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<ActionResultError>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub presentation: Option<ActionPresentationByCallId>,
    pub result: RuntimeActionResult,
    pub sequence: u64,
    pub status: ActionResultStatus,
    pub step_index: u64,
    pub turn_id: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActionPartialData {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub presentation: Option<ActionPresentationByCallId>,
    pub result: ToolResultActionResult,
    pub sequence: u64,
    pub step_index: u64,
    pub turn_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubagentRemoteInfo {
    /// Key to the authored credential functions for this remote child; never resolved values.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolver_id: Option<String>,
    pub url: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubagentCalledData {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    pub call_id: String,
    pub child_session_id: String,
    pub child_stream_path: String,
    pub session_id: String,
    pub sequence: u64,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote: Option<SubagentRemoteInfo>,
    pub tool_name: String,
    pub turn_id: String,
    pub workflow_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubagentStartedData {
    pub call_id: String,
    pub subagent_name: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubagentChildEventData {
    pub call_id: String,
    pub event: StreamEventBody,
    pub subagent_name: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubagentCompletedData {
    /// Historical admission marker retained for reading existing streams.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub background_task: Option<crate::action_types::BackgroundTaskReceipt>,
    pub call_id: String,
    pub output: String,
    pub subagent_name: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MessageAppendedData {
    pub message_delta: String,
    pub sequence: u64,
    pub step_index: u64,
    pub turn_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActionInputAppendedData {
    pub call_id: String,
    pub input_text_delta: String,
    pub sequence: u64,
    pub step_index: u64,
    pub tool_name: String,
    pub turn_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReasoningAppendedData {
    pub reasoning_delta: String,
    pub sequence: u64,
    pub step_index: u64,
    pub turn_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MessageCompletedData {
    pub finish_reason: AssistantStepFinishReason,
    pub message: Option<String>,
    pub sequence: u64,
    pub step_index: u64,
    pub turn_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReasoningCompletedData {
    pub reasoning: String,
    pub sequence: u64,
    pub step_index: u64,
    pub turn_id: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResultCompletedData {
    pub result: JsonValue,
    pub sequence: u64,
    pub step_index: u64,
    pub turn_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StepStartedData {
    pub model_id: String,
    pub sequence: u64,
    pub step_index: u64,
    pub turn_id: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StepUsage {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_usd: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_read_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_write_tokens: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StepCompletedData {
    pub finish_reason: AssistantStepFinishReason,
    pub sequence: u64,
    pub step_index: u64,
    pub turn_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<StepUsage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_metadata: Option<StepCompletedProviderMetadata>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StepFailedData {
    pub code: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<JsonObject>,
    pub message: String,
    pub sequence: u64,
    pub step_index: u64,
    pub turn_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TurnCompletedData {
    pub sequence: u64,
    pub turn_id: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TurnFailedData {
    pub code: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<JsonObject>,
    /// The typed failure, when the producer has one. `code`, `message` and `details` stay as
    /// they were for readers that do not know this field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure: Option<crate::failure::FailureEnvelope>,
    pub message: String,
    pub sequence: u64,
    pub turn_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TurnCancelledData {
    pub sequence: u64,
    pub turn_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContextClearedData {
    pub sequence: u64,
    pub session_id: String,
    pub turn_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactionRequestedData {
    pub model_id: String,
    pub sequence: u64,
    pub session_id: String,
    pub turn_id: String,
    pub usage_input_tokens: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactionCompletedData {
    pub model_id: String,
    pub sequence: u64,
    pub session_id: String,
    pub turn_id: String,
}

/// The authenticated identity that owns one sign-in attempt. Attributes are intentionally
/// excluded: reveal handlers compare the identity boundary without publishing private claims.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthorizationPrincipalIdentity {
    pub authenticator: String,
    pub issuer: Option<String>,
    pub principal_id: String,
    pub principal_type: String,
}

impl From<&crate::SessionAuthContext> for AuthorizationPrincipalIdentity {
    fn from(auth: &crate::SessionAuthContext) -> Self {
        Self {
            authenticator: auth.authenticator.clone(),
            issuer: auth.issuer.clone(),
            principal_id: auth.principal_id.clone(),
            principal_type: auth.principal_type.clone(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthorizationRequiredData {
    pub description: String,
    pub name: String,
    pub sequence: u64,
    pub step_index: u64,
    pub turn_id: String,
    /// Stable identity of this exact authorization attempt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt_id: Option<String>,
    /// Principal that owns the sign-in attempt, supplied by the authenticated runtime scope.
    /// Old history can omit this; private reveal handlers must deny when it is unavailable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub principal_id: Option<String>,
    /// Full trusted identity captured when the challenge was minted. Legacy or unbound history
    /// omits it and cannot authorize a private reveal, even when principalId happens to match.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub principal_identity: Option<AuthorizationPrincipalIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authorization: Option<ConnectionAuthorizationChallenge>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub webhook_url: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AuthorizationOutcome {
    Authorized,
    Declined,
    Failed,
    TimedOut,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthorizationCompletedData {
    pub name: String,
    pub outcome: AuthorizationOutcome,
    pub sequence: u64,
    pub step_index: u64,
    pub turn_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authorization: Option<ConnectionAuthorizationChallenge>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

crate::literal_marker!(NextUserMessageWait = "next-user-message");

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionWaitingData {
    /// Channel-local continuation token, or the immutable session ID for an ID-only session.
    pub continuation_token: String,
    pub wait: NextUserMessageWait,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionFailedData {
    pub code: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<JsonObject>,
    pub message: String,
    pub session_id: String,
}

/// A delivery declined without failing the admitted turn or revealing its authority.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeliveryRejectedData {
    pub delivery_ids: Vec<String>,
    pub reason: String,
    pub turn_id: String,
}

/// Serializable event before eve stamps the durable stream envelope.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "data")]
pub enum StreamEventBody {
    #[serde(rename = "delivery.rejected")]
    DeliveryRejected(DeliveryRejectedData),
    #[serde(rename = "action.input.appended")]
    ActionInputAppended(ActionInputAppendedData),
    #[serde(rename = "approval.candidate")]
    ApprovalCandidate(ApprovalCandidateData),
    #[serde(rename = "approval.settled")]
    ApprovalSettled(ApprovalSettledData),
    #[serde(rename = "context.cleared")]
    ContextCleared(ContextClearedData),
    #[serde(rename = "compaction.completed")]
    CompactionCompleted(CompactionCompletedData),
    #[serde(rename = "compaction.requested")]
    CompactionRequested(CompactionRequestedData),
    #[serde(rename = "authorization.completed")]
    AuthorizationCompleted(AuthorizationCompletedData),
    #[serde(rename = "authorization.required")]
    AuthorizationRequired(AuthorizationRequiredData),
    #[serde(rename = "message.appended")]
    MessageAppended(MessageAppendedData),
    #[serde(rename = "message.completed")]
    MessageCompleted(MessageCompletedData),
    #[serde(rename = "message.received")]
    MessageReceived(MessageReceivedData),
    #[serde(rename = "reasoning.appended")]
    ReasoningAppended(ReasoningAppendedData),
    #[serde(rename = "session.completed")]
    SessionCompleted,
    #[serde(rename = "session.failed")]
    SessionFailed(SessionFailedData),
    #[serde(rename = "session.started")]
    SessionStarted(SessionStartedData),
    #[serde(rename = "session.waiting")]
    SessionWaiting(SessionWaitingData),
    #[serde(rename = "result.completed")]
    ResultCompleted(ResultCompletedData),
    #[serde(rename = "subagent.called")]
    SubagentCalled(SubagentCalledData),
    #[serde(rename = "subagent.event")]
    SubagentEvent(Box<SubagentChildEventData>),
    #[serde(rename = "subagent.completed")]
    SubagentCompleted(SubagentCompletedData),
    #[serde(rename = "subagent.started")]
    SubagentStarted(SubagentStartedData),
    #[serde(rename = "actions.requested")]
    ActionsRequested(ActionsRequestedData),
    #[serde(rename = "input.requested")]
    InputRequested(InputRequestedData),
    #[serde(rename = "input.resolved")]
    InputResolved(InputResolvedData),
    #[serde(rename = "action.partial")]
    ActionPartial(ActionPartialData),
    #[serde(rename = "action.result")]
    ActionResult(ActionResultData),
    #[serde(rename = "reasoning.completed")]
    ReasoningCompleted(ReasoningCompletedData),
    #[serde(rename = "step.completed")]
    StepCompleted(StepCompletedData),
    #[serde(rename = "step.failed")]
    StepFailed(StepFailedData),
    #[serde(rename = "step.started")]
    StepStarted(StepStartedData),
    #[serde(rename = "turn.cancelled")]
    TurnCancelled(TurnCancelledData),
    #[serde(rename = "turn.completed")]
    TurnCompleted(TurnCompletedData),
    #[serde(rename = "turn.failed")]
    TurnFailed(TurnFailedData),
    #[serde(rename = "turn.started")]
    TurnStarted(TurnStartedData),
}

/// Every event type string, in declaration order.
pub const STREAM_EVENT_TYPES: [&str; 35] = [
    "delivery.rejected",
    "action.input.appended",
    "approval.candidate",
    "approval.settled",
    "context.cleared",
    "compaction.completed",
    "compaction.requested",
    "authorization.completed",
    "authorization.required",
    "message.appended",
    "message.completed",
    "message.received",
    "reasoning.appended",
    "session.completed",
    "session.failed",
    "session.started",
    "session.waiting",
    "result.completed",
    "subagent.called",
    "subagent.event",
    "subagent.completed",
    "subagent.started",
    "actions.requested",
    "input.requested",
    "input.resolved",
    "action.partial",
    "action.result",
    "reasoning.completed",
    "step.completed",
    "step.failed",
    "step.started",
    "turn.cancelled",
    "turn.completed",
    "turn.failed",
    "turn.started",
];

impl StreamEventBody {
    /// The `type` discriminator.
    pub fn event_type(&self) -> &'static str {
        match self {
            StreamEventBody::DeliveryRejected(_) => "delivery.rejected",
            StreamEventBody::ActionInputAppended(_) => "action.input.appended",
            StreamEventBody::ApprovalCandidate(_) => "approval.candidate",
            StreamEventBody::ApprovalSettled(_) => "approval.settled",
            StreamEventBody::ContextCleared(_) => "context.cleared",
            StreamEventBody::CompactionCompleted(_) => "compaction.completed",
            StreamEventBody::CompactionRequested(_) => "compaction.requested",
            StreamEventBody::AuthorizationCompleted(_) => "authorization.completed",
            StreamEventBody::AuthorizationRequired(_) => "authorization.required",
            StreamEventBody::MessageAppended(_) => "message.appended",
            StreamEventBody::MessageCompleted(_) => "message.completed",
            StreamEventBody::MessageReceived(_) => "message.received",
            StreamEventBody::ReasoningAppended(_) => "reasoning.appended",
            StreamEventBody::SessionCompleted => "session.completed",
            StreamEventBody::SessionFailed(_) => "session.failed",
            StreamEventBody::SessionStarted(_) => "session.started",
            StreamEventBody::SessionWaiting(_) => "session.waiting",
            StreamEventBody::ResultCompleted(_) => "result.completed",
            StreamEventBody::SubagentCalled(_) => "subagent.called",
            StreamEventBody::SubagentEvent(_) => "subagent.event",
            StreamEventBody::SubagentCompleted(_) => "subagent.completed",
            StreamEventBody::SubagentStarted(_) => "subagent.started",
            StreamEventBody::ActionsRequested(_) => "actions.requested",
            StreamEventBody::InputRequested(_) => "input.requested",
            StreamEventBody::InputResolved(_) => "input.resolved",
            StreamEventBody::ActionPartial(_) => "action.partial",
            StreamEventBody::ActionResult(_) => "action.result",
            StreamEventBody::ReasoningCompleted(_) => "reasoning.completed",
            StreamEventBody::StepCompleted(_) => "step.completed",
            StreamEventBody::StepFailed(_) => "step.failed",
            StreamEventBody::StepStarted(_) => "step.started",
            StreamEventBody::TurnCancelled(_) => "turn.cancelled",
            StreamEventBody::TurnCompleted(_) => "turn.completed",
            StreamEventBody::TurnFailed(_) => "turn.failed",
            StreamEventBody::TurnStarted(_) => "turn.started",
        }
    }

    /// True when the stream has reached a turn boundary or terminal session outcome.
    pub fn is_current_turn_boundary_event(&self) -> bool {
        matches!(
            self,
            StreamEventBody::SessionCompleted
                | StreamEventBody::SessionFailed(_)
                | StreamEventBody::SessionWaiting(_)
        )
    }

    /// True for the failure events that terminate or poison a turn.
    pub fn is_turn_failure_event(&self) -> bool {
        matches!(
            self,
            StreamEventBody::SessionFailed(_)
                | StreamEventBody::StepFailed(_)
                | StreamEventBody::TurnFailed(_)
        )
    }

    /// Stamps this event with a fresh durable identity and the current time.
    pub fn stamp(self, delivery_ids: Option<&[String]>) -> StreamEvent {
        stamp_message_stream_event(self, delivery_ids)
    }
}

/// One event read from an eve session stream, with its durable envelope.
#[derive(Clone, Debug, PartialEq)]
pub struct StreamEvent {
    pub body: StreamEventBody,
    /// Absent only on streams persisted before the envelope existed.
    pub meta: Option<EventMeta>,
}

impl StreamEvent {
    pub fn event_type(&self) -> &'static str {
        self.body.event_type()
    }
    pub fn id(&self) -> Option<&str> {
        self.meta.as_ref().and_then(|m| m.id.as_deref())
    }
    pub fn at(&self) -> Option<&str> {
        self.meta.as_ref().map(|m| m.at.as_str())
    }
    pub fn is_current_turn_boundary_event(&self) -> bool {
        self.body.is_current_turn_boundary_event()
    }
    pub fn is_turn_failure_event(&self) -> bool {
        self.body.is_turn_failure_event()
    }
}

impl Serialize for StreamEvent {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let body = serde_json::to_value(&self.body).map_err(serde::ser::Error::custom)?;
        let JsonValue::Object(fields) = body else {
            return Err(serde::ser::Error::custom("event body must be an object"));
        };
        let mut map = s.serialize_map(None)?;
        for (k, v) in &fields {
            map.serialize_entry(k, v)?;
        }
        if let Some(meta) = &self.meta {
            map.serialize_entry("meta", meta)?;
        }
        map.end()
    }
}

impl<'de> Deserialize<'de> for StreamEvent {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        use serde::de::Error;
        let mut value = JsonValue::deserialize(d)?;
        let Some(object) = value.as_object_mut() else {
            return Err(D::Error::custom("expected an event object"));
        };
        let meta = match object.remove("meta") {
            Some(JsonValue::Null) | None => None,
            Some(meta) => Some(EventMeta::deserialize(meta).map_err(D::Error::custom)?),
        };
        let body = StreamEventBody::deserialize(value).map_err(D::Error::custom)?;
        Ok(StreamEvent { body, meta })
    }
}

/// Stamps one session event with its durable identity and emission time. Runtime code only, once
/// per event, immediately before the write.
pub fn stamp_message_stream_event(
    event: StreamEventBody,
    delivery_ids: Option<&[String]>,
) -> StreamEvent {
    // An explicit empty settlement attribution means no acknowledged deciding delivery;
    // omission must not invite a relay/client to reuse the turn's accumulated answers.
    let explicit_settlement = matches!(event, StreamEventBody::ApprovalSettled(_));
    let delivery_ids = delivery_ids
        .filter(|ids| !ids.is_empty() || explicit_settlement)
        .map(|ids| ids.to_vec());
    StreamEvent {
        body: event,
        meta: Some(EventMeta {
            at: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            id: Some(create_event_id()),
            delivery_ids,
        }),
    }
}

/// Stamps a constructed event with sequential, readable ids for fixtures (`stampTestEvent`).
pub fn stamp_test_event(event: StreamEventBody, index: usize) -> StreamEvent {
    let at =
        chrono::DateTime::<chrono::Utc>::from_timestamp_millis(1_767_225_600_000 + index as i64)
            .expect("fixture time")
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    StreamEvent {
        body: event,
        meta: Some(EventMeta {
            at,
            id: Some(format!("evt_test_{index:04}")),
            delivery_ids: None,
        }),
    }
}

/// Stamps every event in a fixture list.
pub fn stamp_test_events(events: Vec<StreamEventBody>) -> Vec<StreamEvent> {
    events
        .into_iter()
        .enumerate()
        .map(|(index, event)| stamp_test_event(event, index))
        .collect()
}

/// Encodes one message stream event as newline-delimited JSON.
pub fn encode_message_stream_event(event: &StreamEvent) -> bytes::Bytes {
    crate::ndjson::encode_ndjson_line(event)
}

// ---------------------------------------------------------------------------------------------
// Constructors with non-trivial behavior
// ---------------------------------------------------------------------------------------------

/// Creates the `message.received` event for one normalized user message, flattening structured
/// content into a text summary and a renderable parts projection.
pub fn create_message_received_event(
    kind: Option<BackgroundTaskInputKind>,
    message: &UserContent,
    sequence: u64,
    turn_id: impl Into<String>,
) -> StreamEventBody {
    StreamEventBody::MessageReceived(MessageReceivedData {
        author_id: None,
        kind,
        message: summarize_user_content(message),
        parts: Some(project_user_content_parts(message)),
        sequence,
        turn_id: turn_id.into(),
    })
}

pub fn summarize_user_content(message: &UserContent) -> String {
    match message {
        UserContent::Text(text) => text.clone(),
        UserContent::Parts(parts) => parts
            .iter()
            .map(|part| match part {
                UserContentPart::Text { text, .. } => text.clone(),
                UserContentPart::File {
                    filename,
                    media_type,
                    ..
                } => format!(
                    "[file: {} ({media_type})]",
                    filename.as_deref().unwrap_or(media_type)
                ),
                UserContentPart::Image { media_type, .. } => {
                    format!("[image: {}]", media_type.as_deref().unwrap_or("image"))
                }
            })
            .collect::<Vec<_>>()
            .join("\n"),
    }
}

const PROJECTED_PART_FALLBACK_MEDIA_TYPE: &str = "application/octet-stream";

pub fn project_user_content_parts(message: &UserContent) -> Vec<MessageReceivedPart> {
    match message {
        UserContent::Text(text) => vec![MessageReceivedPart::Text { text: text.clone() }],
        UserContent::Parts(parts) => parts
            .iter()
            .map(|part| match part {
                UserContentPart::Text { text, .. } => {
                    MessageReceivedPart::Text { text: text.clone() }
                }
                UserContentPart::File {
                    data,
                    filename,
                    media_type,
                    ..
                } => project_file_like_part(data, media_type, filename.as_deref()),
                UserContentPart::Image {
                    image, media_type, ..
                } => project_file_like_part(
                    image,
                    media_type
                        .as_deref()
                        .unwrap_or(PROJECTED_PART_FALLBACK_MEDIA_TYPE),
                    None,
                ),
            })
            .collect(),
    }
}

fn project_file_like_part(
    data: &FileData,
    media_type: &str,
    filename: Option<&str>,
) -> MessageReceivedPart {
    match data {
        FileData::Tagged(TaggedFileData::Data { data }) => {
            return project_file_like_part(data, media_type, filename);
        }
        FileData::Tagged(TaggedFileData::Url { url }) => {
            return project_file_like_part(&FileData::Text(url.clone()), media_type, filename);
        }
        _ => {}
    }
    let url = match data {
        FileData::Url(url) => Some(url.clone()),
        FileData::Text(text) if is_serialized_url_file_part(text) => {
            deserialize_url_file_part(text).ok()
        }
        FileData::Text(text) => Url::parse(text).ok(),
        _ => None,
    };
    if let Some(url) = url.filter(is_sandbox_ref_url)
        && let Ok(reference) = decode_sandbox_ref(&url)
    {
        return MessageReceivedPart::File {
            media_type: reference.media_type,
            filename: Some(basename_of(filename.unwrap_or(&reference.path))),
            size: Some(reference.size),
            url: None,
        };
    }
    let size = data.byte_length();
    MessageReceivedPart::File {
        media_type: media_type.to_string(),
        filename: filename.map(str::to_string),
        size,
        url: if size.is_some() {
            None
        } else {
            client_url_fragment(data)
        },
    }
}

fn is_client_resolvable_url(url: &Url) -> bool {
    matches!(url.scheme(), "http" | "https")
}

fn client_url_fragment(data: &FileData) -> Option<String> {
    match data {
        FileData::Text(text) if is_serialized_url_file_part(text) => {
            deserialize_url_file_part(text)
                .ok()
                .filter(is_client_resolvable_url)
                .map(|u| u.to_string())
        }
        FileData::Url(url) => is_client_resolvable_url(url).then(|| url.to_string()),
        FileData::Text(text) => {
            if has_internal_ref_scheme(text) {
                return None;
            }
            Url::parse(text)
                .ok()
                .filter(is_client_resolvable_url)
                .map(|u| u.to_string())
        }
        _ => None,
    }
}

fn basename_of(path: &str) -> String {
    let normalized = path.replace('\\', "/");
    let segment = normalized.rsplit('/').next().unwrap_or("");
    if segment.is_empty() {
        path.to_string()
    } else {
        segment.to_string()
    }
}

/// Creates the `subagent.called` event for one started child workflow session.
#[derive(Clone, Debug)]
pub struct SubagentCalledInput {
    pub agent_id: Option<String>,
    pub call_id: String,
    pub child_session_id: String,
    pub session_id: String,
    pub sequence: u64,
    pub name: String,
    pub remote: Option<SubagentRemoteInfo>,
    pub tool_name: String,
    pub turn_id: String,
    pub workflow_id: String,
}

pub fn create_subagent_called_event(input: SubagentCalledInput) -> StreamEventBody {
    let child_stream_path = match &input.remote {
        None => create_eve_session_stream_route_path(&input.child_session_id),
        Some(_) => create_eve_subagent_stream_route_path(
            &input.session_id,
            &input.call_id,
            &input.child_session_id,
        ),
    };
    StreamEventBody::SubagentCalled(SubagentCalledData {
        agent_id: input.agent_id,
        call_id: input.call_id,
        child_session_id: input.child_session_id,
        child_stream_path,
        session_id: input.session_id,
        sequence: input.sequence,
        name: input.name,
        remote: input.remote,
        tool_name: input.tool_name,
        turn_id: input.turn_id,
        workflow_id: input.workflow_id,
    })
}

/// Creates the `message.completed` event; the finish reason defaults to `stop`.
pub fn create_message_completed_event(
    finish_reason: Option<AssistantStepFinishReason>,
    message: Option<String>,
    sequence: u64,
    step_index: u64,
    turn_id: impl Into<String>,
) -> StreamEventBody {
    StreamEventBody::MessageCompleted(MessageCompletedData {
        finish_reason: finish_reason.unwrap_or(AssistantStepFinishReason::Stop),
        message,
        sequence,
        step_index,
        turn_id: turn_id.into(),
    })
}

/// Creates the `session.waiting` event, publishing the channel-local continuation token.
pub fn create_session_waiting_event(namespaced_continuation_token: &str) -> StreamEventBody {
    StreamEventBody::SessionWaiting(SessionWaitingData {
        continuation_token: to_channel_local_continuation_token(namespaced_continuation_token)
            .to_string(),
        wait: NextUserMessageWait,
    })
}

/// Creates the `action.result` event for one runtime action result. Pass `rejected` for a tool
/// call denied at a HITL approval gate: it never executed, so the outcome is forced to `rejected`.
pub fn create_action_result_event(
    presentation: Option<ActionPresentationByCallId>,
    rejected: bool,
    result: RuntimeActionResult,
    sequence: u64,
    step_index: u64,
    turn_id: impl Into<String>,
) -> StreamEventBody {
    let (error, status) = if rejected {
        (
            Some(build_action_result_error(&result)),
            ActionResultStatus::Rejected,
        )
    } else {
        normalize_action_result_outcome(&result)
    };
    StreamEventBody::ActionResult(ActionResultData {
        task: None,
        error,
        presentation,
        result,
        sequence,
        status,
        step_index,
        turn_id: turn_id.into(),
    })
}

fn normalize_action_result_outcome(
    result: &RuntimeActionResult,
) -> (Option<ActionResultError>, ActionResultStatus) {
    if result.is_error() {
        return (
            Some(build_action_result_error(result)),
            ActionResultStatus::Failed,
        );
    }
    if let Some(error) = read_action_result_output_error(result.output()) {
        return (Some(error), ActionResultStatus::Failed);
    }
    (None, ActionResultStatus::Completed)
}

fn build_action_result_error(result: &RuntimeActionResult) -> ActionResultError {
    read_action_result_output_error(result.output()).unwrap_or_else(|| ActionResultError {
        code: "ACTION_RESULT_FAILED".into(),
        message: format_action_result_output(result.output()),
    })
}

fn read_action_result_output_error(output: &JsonValue) -> Option<ActionResultError> {
    let record = parse_action_result_output_record(output)?;
    let code = record
        .get("code")
        .and_then(JsonValue::as_str)
        .filter(|s| !s.is_empty())?;
    let message = record
        .get("message")
        .and_then(JsonValue::as_str)
        .filter(|s| !s.is_empty())?;
    Some(ActionResultError {
        code: code.to_string(),
        message: message.to_string(),
    })
}

fn parse_action_result_output_record(output: &JsonValue) -> Option<JsonObject> {
    match output {
        JsonValue::Object(object) => Some(object.clone()),
        JsonValue::String(text) => {
            let trimmed = text.trim();
            if trimmed.is_empty() {
                return None;
            }
            serde_json::from_str::<JsonValue>(trimmed)
                .ok()
                .and_then(|v| v.as_object().cloned())
        }
        _ => None,
    }
}

fn format_action_result_output(output: &JsonValue) -> String {
    match output {
        JsonValue::String(text) => text.clone(),
        other => {
            let serialized = serde_json::to_string(other).unwrap_or_default();
            if serialized.is_empty() {
                "Action failed.".to_string()
            } else {
                serialized
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::attachments::{SandboxRef, encode_sandbox_ref, serialize_url_file_part};
    use crate::event_id::is_event_id;
    use crate::routes::create_eve_connection_callback_route_path;
    use serde_json::json;

    #[test]
    fn queued_inline_bytes_have_public_size_without_payload_or_data_url() {
        use base64::Engine;
        let bytes = b"private-inline-attachment-payload";
        let content = UserContent::Parts(vec![UserContentPart::File {
            data: FileData::Bytes(bytes.to_vec()),
            filename: Some("queued.bin".into()),
            media_type: "application/octet-stream".into(),
            provider_options: None,
        }]);
        let queued: UserContent =
            serde_json::from_value(serde_json::to_value(content).unwrap()).unwrap();
        let event = create_message_received_event(None, &queued, 0, "turn");
        let encoded = serde_json::to_string(&event).unwrap();
        assert!(!encoded.contains(&base64::engine::general_purpose::STANDARD.encode(bytes)));
        assert!(!encoded.contains("private-inline-attachment-payload"));
        let StreamEventBody::MessageReceived(received) = event else {
            panic!("received")
        };
        assert!(
            matches!(&received.parts.unwrap()[0], MessageReceivedPart::File { size: Some(size), url: None, .. } if *size == bytes.len() as u64)
        );
        assert_eq!(
            FileData::Text("data:application/octet-stream,%FF%00x".into()).byte_length(),
            Some(3)
        );
    }

    #[test]
    fn runtime_trace_context_carries_is_remote_only_when_present() {
        let local = json!({"traceId": "1".repeat(32), "spanId": "2".repeat(16), "traceFlags": 1});
        let parsed: RuntimeTraceContext = serde_json::from_value(local.clone()).unwrap();
        assert_eq!(parsed.is_remote, None);
        assert_eq!(serde_json::to_value(&parsed).unwrap(), local);

        let mut remote = local;
        remote["isRemote"] = json!(true);
        let parsed: RuntimeTraceContext = serde_json::from_value(remote.clone()).unwrap();
        assert_eq!(parsed.is_remote, Some(true));
        assert_eq!(serde_json::to_value(&parsed).unwrap(), remote);
    }

    #[test]
    fn pins_the_stream_version() {
        assert_eq!(EVE_MESSAGE_STREAM_VERSION, "25");
        assert_eq!(
            serde_json::to_value(EVE_STREAM_LEASE_ENDED_CONTROL).unwrap(),
            json!({"$eve": "stream.lease-ended", "version": 1})
        );
        assert!(
            read_stream_control(&json!({"$eve": "stream.lease-ended", "version": 1})).is_some()
        );
        assert!(read_stream_control(&json!({"type": "session.completed"})).is_none());
    }

    #[test]
    fn creates_preliminary_tool_result_snapshots() {
        let event = StreamEventBody::ActionPartial(ActionPartialData {
            presentation: None,
            result: serde_json::from_value(json!({"callId": "call_1", "kind": "tool-result", "output": {"phase": "collecting"}, "toolName": "build_report"})).unwrap(),
            sequence: 1,
            step_index: 0,
            turn_id: "turn_1".into(),
        });
        assert_eq!(
            serde_json::to_value(&event).unwrap(),
            json!({"type": "action.partial", "data": {"result": {"callId": "call_1", "kind": "tool-result", "output": {"phase": "collecting"}, "toolName": "build_report"}, "sequence": 1, "stepIndex": 0, "turnId": "turn_1"}})
        );
    }

    #[test]
    fn authors_local_and_remote_child_stream_paths() {
        let input = SubagentCalledInput {
            agent_id: None,
            call_id: "call/1".into(),
            child_session_id: "child/1".into(),
            name: "research".into(),
            sequence: 1,
            session_id: "parent/1".into(),
            remote: None,
            tool_name: "research".into(),
            turn_id: "turn_1".into(),
            workflow_id: "workflow_1".into(),
        };
        match create_subagent_called_event(input.clone()) {
            StreamEventBody::SubagentCalled(data) => {
                assert_eq!(data.child_stream_path, "/eve/v1/session/child%2F1/stream")
            }
            other => panic!("{other:?}"),
        }
        let remote = SubagentCalledInput {
            remote: Some(SubagentRemoteInfo {
                resolver_id: Some("remote/research".into()),
                url: "https://remote.example".into(),
            }),
            ..input
        };
        match create_subagent_called_event(remote) {
            StreamEventBody::SubagentCalled(data) => {
                assert_eq!(
                    data.child_stream_path,
                    "/eve/v1/session/parent%2F1/subagents/call%2F1/child%2F1/stream"
                );
                assert_eq!(data.remote.unwrap().url, "https://remote.example");
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn publishes_the_channel_local_continuation_token_on_session_waiting() {
        assert_eq!(
            serde_json::to_value(create_session_waiting_event("slack:C1:T1")).unwrap(),
            json!({"type": "session.waiting", "data": {"continuationToken": "C1:T1", "wait": "next-user-message"}})
        );
    }

    #[test]
    fn simple_events_serialize_with_their_type() {
        assert_eq!(
            serde_json::to_value(StreamEventBody::TurnCancelled(TurnCancelledData {
                sequence: 2,
                turn_id: "turn_2".into()
            }))
            .unwrap(),
            json!({"type": "turn.cancelled", "data": {"sequence": 2, "turnId": "turn_2"}})
        );
        assert_eq!(
            serde_json::to_value(StreamEventBody::ContextCleared(ContextClearedData {
                sequence: 2,
                session_id: "session_1".into(),
                turn_id: "turn_2".into()
            }))
            .unwrap(),
            json!({"type": "context.cleared", "data": {"sequence": 2, "sessionId": "session_1", "turnId": "turn_2"}})
        );
        assert_eq!(
            serde_json::to_value(StreamEventBody::ResultCompleted(ResultCompletedData {
                result: json!({"title": "Done"}),
                sequence: 1,
                step_index: 0,
                turn_id: "turn_1".into()
            }))
            .unwrap(),
            json!({"type": "result.completed", "data": {"result": {"title": "Done"}, "sequence": 1, "stepIndex": 0, "turnId": "turn_1"}})
        );
        assert_eq!(
            serde_json::to_value(StreamEventBody::SessionCompleted).unwrap(),
            json!({"type": "session.completed"})
        );
        let round: StreamEventBody =
            serde_json::from_value(json!({"type": "session.completed"})).unwrap();
        assert_eq!(round, StreamEventBody::SessionCompleted);
    }

    #[test]
    fn creates_authoritative_input_resolution_batches() {
        let event = StreamEventBody::InputResolved(InputResolvedData {
            resolutions: vec![
                InputResolution {
                    kind: InputRequestKind::Question,
                    outcome: InputResolutionOutcome::Answered,
                    request_id: "request-1".into(),
                    response: Some(InputResponse {
                        option_id: None,
                        request_id: "request-1".into(),
                        text: Some("Ship it".into()),
                    }),
                },
                InputResolution {
                    kind: InputRequestKind::ToolApproval,
                    outcome: InputResolutionOutcome::Ignored,
                    request_id: "request-2".into(),
                    response: None,
                },
            ],
            sequence: 1,
            step_index: 2,
            turn_id: "turn-1".into(),
        });
        assert_eq!(
            serde_json::to_value(&event).unwrap(),
            json!({"type": "input.resolved", "data": {"resolutions": [
                {"kind": "question", "outcome": "answered", "requestId": "request-1", "response": {"requestId": "request-1", "text": "Ship it"}},
                {"kind": "tool-approval", "outcome": "ignored", "requestId": "request-2"}
            ], "sequence": 1, "stepIndex": 2, "turnId": "turn-1"}})
        );
    }

    #[test]
    fn native_receipt_unknown_settlement_keeps_explicit_empty_attribution() {
        let event = StreamEventBody::ApprovalSettled(ApprovalSettledData {
            deciding_receipt_id: None,
            outcome: ApprovalSettledOutcome::Approved,
            request_id: "approval".into(),
            responder_principal_id: "person".into(),
            sequence: 0,
            step_index: 0,
            turn_id: "turn".into(),
        });
        let explicit = stamp_message_stream_event(event.clone(), Some(&[]));
        assert_eq!(
            serde_json::to_value(explicit).unwrap()["meta"]["deliveryIds"],
            json!([])
        );
        let unknown = stamp_message_stream_event(event, None);
        assert!(
            serde_json::to_value(unknown).unwrap()["meta"]
                .get("deliveryIds")
                .is_none()
        );
    }

    #[test]
    fn stamps_durable_envelope_metadata_and_preserves_it_through_encoding() {
        let stamped = stamp_message_stream_event(
            StreamEventBody::StepStarted(StepStartedData {
                model_id: "openai/gpt-5.5".into(),
                sequence: 0,
                step_index: 1,
                turn_id: "turn_0".into(),
            }),
            None,
        );
        assert!(is_event_id(stamped.id().unwrap()));
        let at = stamped.at().unwrap();
        assert_eq!(
            chrono::DateTime::parse_from_rfc3339(at)
                .unwrap()
                .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            at
        );
        let encoded = encode_message_stream_event(&stamped);
        let decoded: StreamEvent =
            serde_json::from_str(std::str::from_utf8(&encoded).unwrap().trim()).unwrap();
        assert_eq!(decoded, stamped);
        let other = stamp_message_stream_event(
            StreamEventBody::StepStarted(StepStartedData {
                model_id: "openai/gpt-5.5".into(),
                sequence: 0,
                step_index: 0,
                turn_id: "turn_0".into(),
            }),
            None,
        );
        assert_ne!(stamped.id(), other.id());
        let with_delivery = stamp_message_stream_event(
            StreamEventBody::SessionCompleted,
            Some(&["d1".to_string()]),
        );
        assert_eq!(
            serde_json::to_value(&with_delivery).unwrap()["meta"]["deliveryIds"],
            json!(["d1"])
        );
        let without = stamp_message_stream_event(StreamEventBody::SessionCompleted, Some(&[]));
        assert!(
            serde_json::to_value(&without).unwrap()["meta"]
                .get("deliveryIds")
                .is_none()
        );
    }

    #[test]
    fn keeps_encoded_text_append_bytes_linear_as_streams_grow() {
        let encoded_bytes = |chunks: usize| -> usize {
            let delta = "x".repeat(40);
            (0..chunks)
                .map(|_| {
                    let a = stamp_message_stream_event(
                        StreamEventBody::MessageAppended(MessageAppendedData {
                            message_delta: delta.clone(),
                            sequence: 0,
                            step_index: 0,
                            turn_id: "turn_0".into(),
                        }),
                        None,
                    );
                    let b = stamp_message_stream_event(
                        StreamEventBody::ReasoningAppended(ReasoningAppendedData {
                            reasoning_delta: delta.clone(),
                            sequence: 0,
                            step_index: 0,
                            turn_id: "turn_0".into(),
                        }),
                        None,
                    );
                    encode_message_stream_event(&a).len() + encode_message_stream_event(&b).len()
                })
                .sum()
        };
        assert!((encoded_bytes(500) as f64) / (encoded_bytes(250) as f64) < 2.1);
    }

    #[test]
    fn builds_authorization_events_with_optional_fields() {
        let bare = StreamEventBody::AuthorizationRequired(AuthorizationRequiredData {
            description: "Linear".into(),
            name: "linear".into(),
            sequence: 3,
            step_index: 1,
            turn_id: "turn_0".into(),
            attempt_id: None,
            principal_id: None,
            principal_identity: None,
            authorization: None,
            candidate_id: None,
            webhook_url: None,
        });
        assert_eq!(
            serde_json::to_value(&bare).unwrap(),
            json!({"type": "authorization.required", "data": {"description": "Linear", "name": "linear", "sequence": 3, "stepIndex": 1, "turnId": "turn_0"}})
        );
        let webhook_url = format!(
            "https://eve.example.com{}",
            create_eve_connection_callback_route_path("linear", "attempt-1", "abc")
        );
        let full = StreamEventBody::AuthorizationRequired(AuthorizationRequiredData {
            principal_id: Some("trusted-principal".into()),
            principal_identity: Some(AuthorizationPrincipalIdentity {
                authenticator: "oidc".into(),
                issuer: Some("https://issuer.example".into()),
                principal_id: "trusted-principal".into(),
                principal_type: "user".into(),
            }),
            authorization: Some(ConnectionAuthorizationChallenge {
                url: Some("https://idp.example.com/authorize".into()),
                ..Default::default()
            }),
            webhook_url: Some(webhook_url.clone()),
            ..match bare.clone() {
                StreamEventBody::AuthorizationRequired(d) => d,
                _ => unreachable!(),
            }
        });
        let value = serde_json::to_value(&full).unwrap();
        assert_eq!(value["data"]["principalId"], "trusted-principal");
        assert_eq!(
            value["data"]["principalIdentity"],
            json!({"authenticator":"oidc","issuer":"https://issuer.example","principalId":"trusted-principal","principalType":"user"})
        );
        assert_eq!(
            serde_json::from_value::<StreamEventBody>(value.clone()).unwrap(),
            full
        );
        let legacy: StreamEventBody =
            serde_json::from_value(serde_json::to_value(&bare).unwrap()).unwrap();
        assert!(matches!(
            legacy,
            StreamEventBody::AuthorizationRequired(AuthorizationRequiredData {
                principal_id: None,
                principal_identity: None,
                ..
            })
        ));
        assert_eq!(
            value["data"]["authorization"],
            json!({"url": "https://idp.example.com/authorize"})
        );
        assert_eq!(value["data"]["webhookUrl"], json!(webhook_url));

        let completed = StreamEventBody::AuthorizationCompleted(AuthorizationCompletedData {
            name: "linear".into(),
            outcome: AuthorizationOutcome::TimedOut,
            sequence: 7,
            step_index: 1,
            turn_id: "turn_0".into(),
            attempt_id: None,
            authorization: Some(ConnectionAuthorizationChallenge {
                display_name: Some("Linear".into()),
                url: Some("https://idp.example.com/authorize".into()),
                ..Default::default()
            }),
            candidate_id: None,
            reason: Some("authorization_deadline_exceeded".into()),
        });
        let value = serde_json::to_value(&completed).unwrap();
        assert_eq!(value["data"]["outcome"], "timed-out");
        assert_eq!(value["data"]["reason"], "authorization_deadline_exceeded");
        assert_eq!(
            value["data"]["authorization"],
            json!({"displayName": "Linear", "url": "https://idp.example.com/authorize"})
        );
    }

    #[test]
    fn normalizes_failed_action_results_onto_the_event_payload() {
        let result: RuntimeActionResult = serde_json::from_value(json!({"callId": "call_weather", "kind": "tool-result", "output": "{\"code\":\"TOOL_EXECUTION_FAILED\",\"message\":\"Nope\"}", "toolName": "get_weather"})).unwrap();
        let event = create_action_result_event(None, false, result, 0, 1, "turn_0");
        assert_eq!(
            serde_json::to_value(&event).unwrap()["data"],
            json!({
                "error": {"code": "TOOL_EXECUTION_FAILED", "message": "Nope"},
                "result": {"callId": "call_weather", "kind": "tool-result", "output": "{\"code\":\"TOOL_EXECUTION_FAILED\",\"message\":\"Nope\"}", "toolName": "get_weather"},
                "sequence": 0, "status": "failed", "stepIndex": 1, "turnId": "turn_0"
            })
        );
        let denied: RuntimeActionResult = serde_json::from_value(json!({"callId": "approval-call", "isError": true, "kind": "tool-result", "output": {"code": "TOOL_EXECUTION_DENIED", "message": "Tool execution was denied."}, "toolName": "bash"})).unwrap();
        match create_action_result_event(None, true, denied, 2, 0, "turn_0") {
            StreamEventBody::ActionResult(data) => {
                assert_eq!(data.status, ActionResultStatus::Rejected);
                assert_eq!(
                    data.error,
                    Some(ActionResultError {
                        code: "TOOL_EXECUTION_DENIED".into(),
                        message: "Tool execution was denied.".into()
                    })
                );
            }
            other => panic!("{other:?}"),
        }
        let plain: RuntimeActionResult = serde_json::from_value(json!({"callId": "c", "isError": true, "kind": "tool-result", "output": "boom", "toolName": "t"})).unwrap();
        match create_action_result_event(None, false, plain, 0, 0, "t") {
            StreamEventBody::ActionResult(data) => assert_eq!(
                data.error.unwrap(),
                ActionResultError {
                    code: "ACTION_RESULT_FAILED".into(),
                    message: "boom".into()
                }
            ),
            other => panic!("{other:?}"),
        }
    }

    fn project(message: UserContent) -> Vec<MessageReceivedPart> {
        match create_message_received_event(None, &message, 1, "turn_1") {
            StreamEventBody::MessageReceived(data) => data.parts.unwrap(),
            other => panic!("{other:?}"),
        }
    }
    fn file(data: FileData, filename: Option<&str>, media_type: &str) -> UserContentPart {
        UserContentPart::File {
            data,
            filename: filename.map(str::to_string),
            media_type: media_type.into(),
            provider_options: None,
        }
    }
    fn expect_file(
        filename: Option<&str>,
        media_type: &str,
        size: Option<u64>,
        url: Option<&str>,
    ) -> MessageReceivedPart {
        MessageReceivedPart::File {
            media_type: media_type.into(),
            filename: filename.map(str::to_string),
            size,
            url: url.map(str::to_string),
        }
    }

    #[test]
    fn projects_message_received_parts() {
        assert_eq!(
            project("hello".into()),
            vec![MessageReceivedPart::Text {
                text: "hello".into()
            }]
        );
        let event = create_message_received_event(
            None,
            &UserContent::Parts(vec![UserContentPart::Text {
                text: "describe this".into(),
                provider_options: None,
            }]),
            1,
            "turn_1",
        );
        match event {
            StreamEventBody::MessageReceived(data) => {
                assert_eq!(data.message, "describe this");
                assert_eq!(
                    data.parts.unwrap(),
                    vec![MessageReceivedPart::Text {
                        text: "describe this".into()
                    }]
                );
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(
            project(UserContent::Parts(vec![
                UserContentPart::Text {
                    text: "summarize".into(),
                    provider_options: None
                },
                file(
                    FileData::Bytes(vec![1, 2, 3, 4]),
                    Some("report.pdf"),
                    "application/pdf"
                )
            ])),
            vec![
                MessageReceivedPart::Text {
                    text: "summarize".into()
                },
                expect_file(Some("report.pdf"), "application/pdf", Some(4), None)
            ]
        );
        assert_eq!(
            project(UserContent::Parts(vec![file(
                FileData::Tagged(TaggedFileData::Data {
                    data: Box::new(FileData::Bytes(vec![1, 2, 3]))
                }),
                Some("inline.bin"),
                "application/octet-stream"
            )])),
            vec![expect_file(
                Some("inline.bin"),
                "application/octet-stream",
                Some(3),
                None
            )]
        );
        assert_eq!(
            project(UserContent::Parts(vec![file(
                FileData::Url(Url::parse("https://example.com/a.png").unwrap()),
                Some("a.png"),
                "image/png"
            )])),
            vec![expect_file(
                Some("a.png"),
                "image/png",
                None,
                Some("https://example.com/a.png")
            )]
        );
        let data_url = "data:text/plain;base64,aGVsbG8=";
        assert_eq!(
            project(UserContent::Parts(vec![file(
                FileData::Text(data_url.into()),
                None,
                "text/plain"
            )])),
            vec![expect_file(None, "text/plain", Some(5), None)]
        );
        assert_eq!(
            project(UserContent::Parts(vec![file(
                FileData::Text("aGVsbG8=".into()),
                Some("note.txt"),
                "text/plain"
            )])),
            vec![expect_file(Some("note.txt"), "text/plain", Some(5), None)]
        );
        assert_eq!(
            project(UserContent::Parts(vec![file(
                FileData::Tagged(TaggedFileData::Url {
                    url: "https://files.example.com/report.pdf".into()
                }),
                Some("report.pdf"),
                "application/pdf"
            )])),
            vec![expect_file(
                Some("report.pdf"),
                "application/pdf",
                None,
                Some("https://files.example.com/report.pdf")
            )]
        );
        assert_eq!(
            project(UserContent::Parts(vec![file(
                FileData::Text(serialize_url_file_part(
                    &Url::parse("https://files.example.com/x.pdf").unwrap()
                )),
                Some("x.pdf"),
                "application/pdf"
            )])),
            vec![expect_file(
                Some("x.pdf"),
                "application/pdf",
                None,
                Some("https://files.example.com/x.pdf")
            )]
        );
        assert_eq!(
            project(UserContent::Parts(vec![file(
                FileData::Text(
                    "eve-url:eve-sandbox:?path=%2Fworkspace%2Fsecret.png&size=10&type=image%2Fpng"
                        .into()
                ),
                None,
                "image/png"
            )])),
            vec![expect_file(Some("secret.png"), "image/png", Some(10), None)]
        );
        let reference = encode_sandbox_ref(&SandboxRef {
            media_type: "image/png".into(),
            path: "/workspace/attachments/abc/photo.png".into(),
            size: 2048,
        })
        .unwrap();
        let parts = project(UserContent::Parts(vec![file(
            FileData::Url(reference),
            None,
            "image/png",
        )]));
        assert_eq!(
            parts,
            vec![expect_file(
                Some("photo.png"),
                "image/png",
                Some(2048),
                None
            )]
        );
        assert!(
            !serde_json::to_string(&parts)
                .unwrap()
                .contains("/workspace/attachments")
        );
        assert_eq!(
            project(UserContent::Parts(vec![UserContentPart::Image {
                image: FileData::Url(Url::parse("https://example.com/p.jpg").unwrap()),
                media_type: Some("image/jpeg".into()),
                provider_options: None
            }])),
            vec![expect_file(
                None,
                "image/jpeg",
                None,
                Some("https://example.com/p.jpg")
            )]
        );
    }

    #[test]
    fn request_bodies_accept_messages_or_input_responses() {
        let message: HandleMessageRequestBody =
            serde_json::from_value(json!({"message": "hi", "clientContext": ["a", "b"]})).unwrap();
        assert!(matches!(
            message,
            HandleMessageRequestBody::Message {
                client_context: Some(ClientContext::Many(_)),
                ..
            }
        ));
        let responses: HandleMessageRequestBody = serde_json::from_value(
            json!({"inputResponses": [{"requestId": "r", "optionId": "yes"}]}),
        )
        .unwrap();
        assert!(matches!(
            responses,
            HandleMessageRequestBody::InputResponses { .. }
        ));
        assert!(serde_json::from_value::<HandleMessageRequestBody>(json!({})).is_err());
    }
}

#[cfg(test)]
mod task_lifecycle_compatibility_tests {
    use super::*;
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct FrozenActionResult {
        error: Option<ActionResultError>,
        presentation: Option<ActionPresentationByCallId>,
        result: RuntimeActionResult,
        sequence: u64,
        status: ActionResultStatus,
        step_index: u64,
        turn_id: String,
    }
    #[derive(Deserialize)]
    #[serde(tag = "type", content = "data")]
    enum FrozenEvent {
        #[serde(rename = "action.result")]
        Result(FrozenActionResult),
    }
    #[test]
    fn task_lifecycle_is_additive_to_the_pre_extension_native_v25_result() {
        let raw = serde_json::json!({"type":"action.result","data":{
            "task":{"kind":"tool","sessionId":"session","turnId":"turn","callId":"call","taskId":"task","ownerTurnId":"turn","ownerCallId":"call","phase":"receipt"},
            "result":{"kind":"tool-result","callId":"call","toolName":"research","output":null},
            "sequence":9,"stepIndex":2,"turnId":"turn","status":"completed"}});
        let FrozenEvent::Result(old) = serde_json::from_value(raw.clone()).unwrap();
        assert_eq!(
            (old.sequence, old.step_index, old.turn_id.as_str()),
            (9, 2, "turn")
        );
        assert_eq!(old.result.call_id(), "call");
        assert_eq!(old.status, ActionResultStatus::Completed);
        assert!(old.error.is_none() && old.presentation.is_none());
        let event = crate::message_version::normalize_message_stream_event(
            crate::stream_version::MessageStreamVersion::V25,
            raw,
        )
        .unwrap();
        let StreamEventBody::ActionResult(result) = event.body else {
            panic!("result");
        };
        assert!(result.task.as_ref().unwrap().matches_result(&result));
        let encoded = serde_json::to_value(&result).unwrap();
        assert_eq!(encoded["task"]["taskId"], "task");
    }
}
