//! Event vocabulary published on the instrumentation bus (`instrumentation/lifecycle.ts`).
//!
//! [`InstrumentationEvent`] is eve's own wire vocabulary: every field name below is the exact
//! camelCase name eve serializes, and every `type` tag is the exact string eve publishes. A
//! provider written against this module reads the same shapes a `defineInstrumentation` author
//! would read in eve.

use std::collections::HashMap;
use std::sync::Arc;

use adam_definitions::BoxFuture;
use adam_protocol::ChannelAudience;
use serde::{Deserialize, Serialize};

pub use adam_context::keys::InstrumentationChannelDeliveryRef;
pub use adam_protocol::message::RuntimeTraceContext as InstrumentationTraceContext;

use adam_protocol::instrumentation::InstrumentationDecision;

use crate::memory::{
    InstrumentationMemoryOperationCompletedEvent, InstrumentationMemoryOperationFailedEvent,
    InstrumentationMemoryOperationStartedEvent,
};
use crate::state::InstrumentationStateSlot;
use crate::trace_policy::TraceCapturePolicy;

/// Stable eve identity for one model attempt (`InstrumentationAttemptScope`).
///
/// Retries share `step_index` and differ by `attempt_index`, so `step.attempt.*` fires once per
/// attempt while protocol `step.*` events and the resolver hook fire once per step.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationAttemptScope {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_audience: Option<ChannelAudience>,
    pub attempt_id: String,
    pub attempt_index: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub function_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_session_id: Option<String>,
    pub session_id: String,
    pub step_index: u32,
    pub turn_id: String,
}

/// The model SDK operation an attempt runs through.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationOperationRef {
    pub model_id: String,
    pub operation_id: String,
    pub provider: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationModelRef {
    pub model_id: String,
    pub provider: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationInputTokenDetails {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_read_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_write_tokens: Option<u64>,
}

/// Token usage for one model call. A field is absent when the provider omits it.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationUsage {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_token_details: Option<InstrumentationInputTokenDetails>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_tokens: Option<u64>,
}

/// Final model input for one call. Message shape stays opaque to this layer.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationModelInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<serde_json::Value>,
    pub messages: Vec<serde_json::Value>,
}

/// The model response parts eve records. A kind outside this union is dropped when the bridge
/// maps a response, so widening the union is what makes a new kind reachable by a provider.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "kebab-case")]
pub enum InstrumentationContentPart {
    Text {
        text: String,
    },
    Reasoning {
        text: String,
    },
    #[serde(rename = "tool-call")]
    ToolCall {
        #[serde(rename = "callId")]
        call_id: String,
        input: serde_json::Value,
        #[serde(rename = "toolName")]
        tool_name: String,
    },
    #[serde(rename = "tool-result")]
    ToolResult {
        #[serde(rename = "callId")]
        call_id: String,
        input: serde_json::Value,
        output: serde_json::Value,
        #[serde(rename = "toolName")]
        tool_name: String,
    },
    #[serde(rename = "tool-error")]
    ToolError {
        #[serde(rename = "callId")]
        call_id: String,
        error: serde_json::Value,
        input: serde_json::Value,
        #[serde(rename = "toolName")]
        tool_name: String,
    },
}

/// What eve dispatched an action as. The model sees every action as a tool, so this is the only
/// thing that separates a subagent or remote-agent call from an ordinary tool in a trace.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum InstrumentationActionKind {
    LoadSkill,
    RemoteAgentCall,
    SubagentCall,
    ToolCall,
}

/// How one action ended. `type` survives a provider that declined content, so whether the tool
/// errored is answerable without seeing what it returned.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum InstrumentationActionOutput {
    Result {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        output: Option<serde_json::Value>,
    },
    Error {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<serde_json::Value>,
    },
}

pub type InstrumentationToolOutput = InstrumentationActionOutput;

// ---------------------------------------------------------------------------------------------
// Idempotency keys
//
// Every event carries an `idempotencyKey` naming the operation it is about: a start and its
// terminal share one, and two operations never collide.
// ---------------------------------------------------------------------------------------------

pub fn session_idempotency_key(session_id: &str) -> String {
    format!("session:{session_id}")
}

pub fn turn_idempotency_key(session_id: &str, turn_id: &str) -> String {
    format!("turn:{session_id}:{turn_id}")
}

pub fn attempt_idempotency_key(scope: &InstrumentationAttemptScope) -> String {
    format!("step:{}", scope.attempt_id)
}

/// One model call occurs per AI SDK step within an eve attempt.
pub fn model_call_idempotency_key(scope: &InstrumentationAttemptScope, step_number: u32) -> String {
    format!("model:{}:{step_number}", scope.attempt_id)
}

pub fn tool_call_idempotency_key(
    scope: &InstrumentationAttemptScope,
    call_id: &str,
    step_number: u32,
) -> String {
    format!("tool:{}:{call_id}:{step_number}", scope.attempt_id)
}

pub fn input_idempotency_key(session_id: &str, turn_id: &str, request_id: &str) -> String {
    format!("input:{session_id}:{turn_id}:{request_id}")
}

pub fn channel_delivery_idempotency_key(session_id: &str, delivery_id: &str) -> String {
    format!("channel-delivery:{session_id}:{delivery_id}")
}

/// Runtime action call IDs are durable and unique within one session.
pub fn action_idempotency_key(session_id: &str, turn_id: &str, call_id: &str) -> String {
    format!("action:{session_id}:{turn_id}:{call_id}")
}

// ---------------------------------------------------------------------------------------------
// Channel delivery
// ---------------------------------------------------------------------------------------------

/// Known framework delivery input; adapter-specific fields are never projected.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationChannelDeliveryInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_responses: Option<Vec<InstrumentationInputResponse>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<serde_json::Value>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationChannelDeliveryStartedEvent {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_name: Option<String>,
    pub delivery: InstrumentationChannelDeliveryRef,
    pub idempotency_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_trace_context: Option<InstrumentationTraceContext>,
    pub root_session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sequence: Option<u64>,
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_seed: Option<InstrumentationTraceSeed>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    /// Content. Absent unless this provider's trace policy records this direction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<InstrumentationChannelDeliveryInput>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum InstrumentationChannelDeliveryOutcome {
    Cancelled,
    Completed,
    Failed,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationChannelDeliveryTerminalEvent {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_name: Option<String>,
    pub delivery: InstrumentationChannelDeliveryRef,
    pub idempotency_key: String,
    pub root_session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sequence: Option<u64>,
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_seed: Option<InstrumentationTraceSeed>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    /// Content. Absent unless this provider's trace policy records this direction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
    pub outcome: InstrumentationChannelDeliveryOutcome,
}

// ---------------------------------------------------------------------------------------------
// Input requests
// ---------------------------------------------------------------------------------------------

/// Framework-owned reason an agent suspended for user input.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum InstrumentationInputKind {
    Question,
    SessionLimit,
    ToolApproval,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum InstrumentationInputOptionStyle {
    Danger,
    Default,
    Primary,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationInputOption {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub id: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub style: Option<InstrumentationInputOptionStyle>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum InstrumentationInputDisplay {
    Confirmation,
    Select,
    Text,
}

/// User-facing input request content projected without runtime-owned types.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationInputRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_freeform: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display: Option<InstrumentationInputDisplay>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub options: Option<Vec<InstrumentationInputOption>>,
    pub prompt: String,
}

/// User response content projected without runtime-owned types.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationInputResponse {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub option_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum InstrumentationInputOutcome {
    Answered,
    Approved,
    Cancelled,
    Denied,
    Failed,
    Ignored,
    Invalid,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationInputAction {
    pub call_id: String,
    pub name: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationInputRequestedEvent {
    pub action: InstrumentationInputAction,
    pub idempotency_key: String,
    pub kind: InstrumentationInputKind,
    /// Content. Absent unless this provider's trace policy records this direction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request: Option<InstrumentationInputRequest>,
    pub request_id: String,
    pub scope: InstrumentationAttemptScope,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationInputResolvedEvent {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<serde_json::Value>,
    pub idempotency_key: String,
    pub kind: InstrumentationInputKind,
    pub outcome: InstrumentationInputOutcome,
    pub request_id: String,
    /// Content. Absent unless this provider's trace policy records this direction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response: Option<InstrumentationInputResponse>,
    pub scope: InstrumentationAttemptScope,
}

// ---------------------------------------------------------------------------------------------
// Step attempts
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationStepAttemptStartedEvent {
    pub idempotency_key: String,
    pub operation: InstrumentationOperationRef,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_context: Option<serde_json::Map<String, serde_json::Value>>,
    pub scope: InstrumentationAttemptScope,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationStepAttemptCompletedEvent {
    pub idempotency_key: String,
    pub scope: InstrumentationAttemptScope,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationStepAttemptFailedEvent {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<serde_json::Value>,
    pub idempotency_key: String,
    pub scope: InstrumentationAttemptScope,
}

/// Provider metadata for one completed attempt, as reported by the model provider. Carries
/// gateway cost data when the request went through a gateway; absent for other providers.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationStepAttemptMetadataEvent {
    pub idempotency_key: String,
    pub scope: InstrumentationAttemptScope,
    pub provider_metadata: serde_json::Map<String, serde_json::Value>,
}

// ---------------------------------------------------------------------------------------------
// Session / turn
// ---------------------------------------------------------------------------------------------

pub const INSTRUMENTATION_PRINCIPAL_TYPES: [&str; 9] = [
    "anonymous",
    "app",
    "local-dev",
    "none",
    "other",
    "runtime",
    "service",
    "unknown",
    "user",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum InstrumentationPrincipalType {
    Anonymous,
    App,
    LocalDev,
    None,
    Other,
    Runtime,
    Service,
    Unknown,
    User,
}

pub fn is_instrumentation_principal_type(value: &str) -> bool {
    INSTRUMENTATION_PRINCIPAL_TYPES.contains(&value)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationPrincipalSummary {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(rename = "type")]
    pub kind: InstrumentationPrincipalType,
}

/// Which tool call dispatched a subagent child. The trace structure alone cannot say: one turn's
/// children all parent to the same window.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationParentLineage {
    pub call_id: String,
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subagent_name: Option<String>,
    pub turn_id: String,
}

pub type InstrumentationDecisionSeed = InstrumentationDecision;

/// `InstrumentationTraceContext` plus the durable decision a session seeds forward.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationTraceSeed {
    pub trace_id: String,
    pub span_id: String,
    pub trace_flags: u32,
    /// Read like eve's `readInstrumentationDecision`: a malformed value is a drop, not an error.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "adam_protocol::instrumentation::deserialize_durable_decision"
    )]
    pub decision: Option<InstrumentationDecisionSeed>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationSessionStartedEvent {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_audience: Option<ChannelAudience>,
    pub idempotency_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_lineage: Option<InstrumentationParentLineage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_trace_context: Option<InstrumentationTraceContext>,
    pub root_session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule_id: Option<String>,
    pub session_id: String,
    /// Content. Absent unless this provider's trace policy records this direction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_seed: Option<InstrumentationTraceSeed>,
}

/// A session transition that carries no failure. `session.waiting` sits here rather than with the
/// failed shape because it is not terminal: the session suspends awaiting input or approval and
/// may resume with a new turn.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationSessionSettledEvent {
    pub idempotency_key: String,
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationSessionFailedEvent {
    /// Content. Absent unless this provider's trace policy records this direction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<serde_json::Value>,
    pub idempotency_key: String,
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum InstrumentationSessionTransitionEvent {
    Settled(InstrumentationSessionSettledEvent),
    Failed(InstrumentationSessionFailedEvent),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationTurnStartedEvent {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_principal: Option<InstrumentationPrincipalSummary>,
    pub idempotency_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initiator_principal: Option<InstrumentationPrincipalSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_lineage: Option<InstrumentationParentLineage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_trace_context: Option<InstrumentationTraceContext>,
    pub root_session_id: String,
    pub sequence: u64,
    pub session_id: String,
    pub turn_id: String,
}

/// A turn that ended without a failure. `turn.cancelled` sits here rather than with the failed
/// shape because cancellation is not an error: the harness settles a cancelled turn as
/// `turn.cancelled` -> `session.waiting`, with no failure surfaced anywhere.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationTurnSettledEvent {
    pub idempotency_key: String,
    pub session_id: String,
    pub turn_id: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationTurnFailedEvent {
    /// Content. Absent unless this provider's trace policy records this direction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<serde_json::Value>,
    pub idempotency_key: String,
    pub session_id: String,
    pub turn_id: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum InstrumentationTurnTerminalEvent {
    Settled(InstrumentationTurnSettledEvent),
    Failed(InstrumentationTurnFailedEvent),
}

// ---------------------------------------------------------------------------------------------
// Model calls
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationModelCallStartedEvent {
    pub idempotency_key: String,
    /// Content. Absent unless this provider's trace policy records this direction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<InstrumentationModelInput>,
    pub model: InstrumentationModelRef,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_context: Option<serde_json::Map<String, serde_json::Value>>,
    pub scope: InstrumentationAttemptScope,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationModelCallCompletedEvent {
    /// Content. Absent unless this provider's trace policy records this direction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content: Option<Vec<InstrumentationContentPart>>,
    pub finish_reason: String,
    pub idempotency_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response_model_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response_id: Option<String>,
    pub scope: InstrumentationAttemptScope,
    pub usage: InstrumentationUsage,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationModelCallFailedEvent {
    /// Content. Absent unless this provider's trace policy records this direction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<serde_json::Value>,
    pub idempotency_key: String,
    pub scope: InstrumentationAttemptScope,
}

/// A started model call cut by a failed native step before its lifecycle completed.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationModelCallAbandonedEvent {
    pub idempotency_key: String,
    pub scope: InstrumentationAttemptScope,
}

// ---------------------------------------------------------------------------------------------
// Tool calls
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationToolCallStartedEvent {
    pub call_id: String,
    pub idempotency_key: String,
    /// Content. Absent unless this provider's trace policy records this direction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<serde_json::Value>,
    pub scope: InstrumentationAttemptScope,
    pub tool_name: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationToolCallCompletedEvent {
    pub idempotency_key: String,
    pub output: InstrumentationToolOutput,
    pub scope: InstrumentationAttemptScope,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationToolCallFailedEvent {
    /// Content. Absent unless this provider's trace policy records this direction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<serde_json::Value>,
    pub idempotency_key: String,
    pub scope: InstrumentationAttemptScope,
}

// ---------------------------------------------------------------------------------------------
// Actions
// ---------------------------------------------------------------------------------------------

/// One thing the agent did on the model's behalf. `kind` is what separates a subagent or
/// remote-agent call from an ordinary tool; `name` is the name the model called, which is the
/// tool name for every kind.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationActionStartedEvent {
    pub call_id: String,
    pub idempotency_key: String,
    /// Content. Absent unless this provider's trace policy records this direction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<serde_json::Value>,
    /// Whether this action owns a durable workflow body.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_workflow_tool: Option<bool>,
    pub kind: InstrumentationActionKind,
    pub name: String,
    pub scope: InstrumentationAttemptScope,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum InstrumentationActionOutcome {
    Abandoned,
    Cancelled,
    Completed,
    Failed,
    Rejected,
}

/// The literal `outcome: "completed"` an [`InstrumentationActionCompletedEvent`] carries
/// (eve types it as the string literal `"completed"`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum InstrumentationActionCompletedOutcome {
    #[default]
    Completed,
}

impl From<InstrumentationActionCompletedOutcome> for InstrumentationActionOutcome {
    fn from(_: InstrumentationActionCompletedOutcome) -> Self {
        InstrumentationActionOutcome::Completed
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationActionCompletedEvent {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accepted_at_ms: Option<f64>,
    pub idempotency_key: String,
    pub outcome: InstrumentationActionCompletedOutcome,
    pub output: InstrumentationActionOutput,
    pub scope: InstrumentationAttemptScope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<InstrumentationUsage>,
}

/// `outcome` here excludes `Completed`, which is [`InstrumentationActionCompletedEvent`]'s shape.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationActionFailedEvent {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accepted_at_ms: Option<f64>,
    /// Content. Absent unless this provider's trace policy records this direction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
    pub idempotency_key: String,
    pub outcome: InstrumentationActionOutcome,
    pub scope: InstrumentationAttemptScope,
}

// ---------------------------------------------------------------------------------------------
// The union
// ---------------------------------------------------------------------------------------------

/// The instrumentation event vocabulary, including native abandoned model calls
/// (`InstrumentationEvent` in `instrumentation/lifecycle.ts`).
///
/// Existing tags retain eve's discriminated union; `model.call.abandoned` adds the native
/// cut-attempt terminal without changing Session stream events (see [`InstrumentationEvent::kind`]).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum InstrumentationEvent {
    #[serde(rename = "channel.delivery.started")]
    ChannelDeliveryStarted(InstrumentationChannelDeliveryStartedEvent),
    #[serde(rename = "channel.delivery.cancelled")]
    ChannelDeliveryCancelled(InstrumentationChannelDeliveryTerminalEvent),
    #[serde(rename = "channel.delivery.completed")]
    ChannelDeliveryCompleted(InstrumentationChannelDeliveryTerminalEvent),
    #[serde(rename = "channel.delivery.failed")]
    ChannelDeliveryFailed(InstrumentationChannelDeliveryTerminalEvent),
    #[serde(rename = "step.attempt.started")]
    StepAttemptStarted(InstrumentationStepAttemptStartedEvent),
    #[serde(rename = "step.attempt.completed")]
    StepAttemptCompleted(InstrumentationStepAttemptCompletedEvent),
    #[serde(rename = "step.attempt.failed")]
    StepAttemptFailed(InstrumentationStepAttemptFailedEvent),
    #[serde(rename = "step.attempt.metadata")]
    StepAttemptMetadata(InstrumentationStepAttemptMetadataEvent),
    #[serde(rename = "model.call.started")]
    ModelCallStarted(InstrumentationModelCallStartedEvent),
    #[serde(rename = "model.call.completed")]
    ModelCallCompleted(InstrumentationModelCallCompletedEvent),
    #[serde(rename = "model.call.failed")]
    ModelCallFailed(InstrumentationModelCallFailedEvent),
    #[serde(rename = "model.call.abandoned")]
    ModelCallAbandoned(InstrumentationModelCallAbandonedEvent),
    #[serde(rename = "memory.operation.started")]
    MemoryOperationStarted(InstrumentationMemoryOperationStartedEvent),
    #[serde(rename = "memory.operation.completed")]
    MemoryOperationCompleted(InstrumentationMemoryOperationCompletedEvent),
    #[serde(rename = "memory.operation.failed")]
    MemoryOperationFailed(InstrumentationMemoryOperationFailedEvent),
    #[serde(rename = "input.requested")]
    InputRequested(InstrumentationInputRequestedEvent),
    #[serde(rename = "input.resolved")]
    InputResolved(InstrumentationInputResolvedEvent),
    #[serde(rename = "session.started")]
    SessionStarted(InstrumentationSessionStartedEvent),
    #[serde(rename = "session.completed")]
    SessionCompleted(InstrumentationSessionSettledEvent),
    #[serde(rename = "session.waiting")]
    SessionWaiting(InstrumentationSessionSettledEvent),
    #[serde(rename = "session.failed")]
    SessionFailed(InstrumentationSessionFailedEvent),
    #[serde(rename = "turn.started")]
    TurnStarted(InstrumentationTurnStartedEvent),
    #[serde(rename = "turn.completed")]
    TurnCompleted(InstrumentationTurnSettledEvent),
    #[serde(rename = "turn.cancelled")]
    TurnCancelled(InstrumentationTurnSettledEvent),
    #[serde(rename = "turn.failed")]
    TurnFailed(InstrumentationTurnFailedEvent),
    #[serde(rename = "action.started")]
    ActionStarted(InstrumentationActionStartedEvent),
    #[serde(rename = "action.completed")]
    ActionCompleted(InstrumentationActionCompletedEvent),
    #[serde(rename = "action.failed")]
    ActionFailed(InstrumentationActionFailedEvent),
    #[serde(rename = "tool.call.started")]
    ToolCallStarted(InstrumentationToolCallStartedEvent),
    #[serde(rename = "tool.call.completed")]
    ToolCallCompleted(InstrumentationToolCallCompletedEvent),
    #[serde(rename = "tool.call.failed")]
    ToolCallFailed(InstrumentationToolCallFailedEvent),
}

/// Every wire `type` tag [`InstrumentationEvent`] can carry. Kept as its own enum so a
/// [`InstrumentationProviderDefinition`]'s handler map can be keyed without matching on a payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum InstrumentationEventKind {
    #[serde(rename = "channel.delivery.started")]
    ChannelDeliveryStarted,
    #[serde(rename = "channel.delivery.cancelled")]
    ChannelDeliveryCancelled,
    #[serde(rename = "channel.delivery.completed")]
    ChannelDeliveryCompleted,
    #[serde(rename = "channel.delivery.failed")]
    ChannelDeliveryFailed,
    #[serde(rename = "step.attempt.started")]
    StepAttemptStarted,
    #[serde(rename = "step.attempt.completed")]
    StepAttemptCompleted,
    #[serde(rename = "step.attempt.failed")]
    StepAttemptFailed,
    #[serde(rename = "step.attempt.metadata")]
    StepAttemptMetadata,
    #[serde(rename = "model.call.started")]
    ModelCallStarted,
    #[serde(rename = "model.call.completed")]
    ModelCallCompleted,
    #[serde(rename = "model.call.failed")]
    ModelCallFailed,
    #[serde(rename = "model.call.abandoned")]
    ModelCallAbandoned,
    #[serde(rename = "memory.operation.started")]
    MemoryOperationStarted,
    #[serde(rename = "memory.operation.completed")]
    MemoryOperationCompleted,
    #[serde(rename = "memory.operation.failed")]
    MemoryOperationFailed,
    #[serde(rename = "input.requested")]
    InputRequested,
    #[serde(rename = "input.resolved")]
    InputResolved,
    #[serde(rename = "session.started")]
    SessionStarted,
    #[serde(rename = "session.completed")]
    SessionCompleted,
    #[serde(rename = "session.waiting")]
    SessionWaiting,
    #[serde(rename = "session.failed")]
    SessionFailed,
    #[serde(rename = "turn.started")]
    TurnStarted,
    #[serde(rename = "turn.completed")]
    TurnCompleted,
    #[serde(rename = "turn.cancelled")]
    TurnCancelled,
    #[serde(rename = "turn.failed")]
    TurnFailed,
    #[serde(rename = "action.started")]
    ActionStarted,
    #[serde(rename = "action.completed")]
    ActionCompleted,
    #[serde(rename = "action.failed")]
    ActionFailed,
    #[serde(rename = "tool.call.started")]
    ToolCallStarted,
    #[serde(rename = "tool.call.completed")]
    ToolCallCompleted,
    #[serde(rename = "tool.call.failed")]
    ToolCallFailed,
}

impl InstrumentationEventKind {
    /// The exact wire `type` string eve publishes for this kind.
    pub fn as_str(self) -> &'static str {
        use InstrumentationEventKind::*;
        match self {
            ChannelDeliveryStarted => "channel.delivery.started",
            ChannelDeliveryCancelled => "channel.delivery.cancelled",
            ChannelDeliveryCompleted => "channel.delivery.completed",
            ChannelDeliveryFailed => "channel.delivery.failed",
            StepAttemptStarted => "step.attempt.started",
            StepAttemptCompleted => "step.attempt.completed",
            StepAttemptFailed => "step.attempt.failed",
            StepAttemptMetadata => "step.attempt.metadata",
            ModelCallStarted => "model.call.started",
            ModelCallCompleted => "model.call.completed",
            ModelCallFailed => "model.call.failed",
            ModelCallAbandoned => "model.call.abandoned",
            MemoryOperationStarted => "memory.operation.started",
            MemoryOperationCompleted => "memory.operation.completed",
            MemoryOperationFailed => "memory.operation.failed",
            InputRequested => "input.requested",
            InputResolved => "input.resolved",
            SessionStarted => "session.started",
            SessionCompleted => "session.completed",
            SessionWaiting => "session.waiting",
            SessionFailed => "session.failed",
            TurnStarted => "turn.started",
            TurnCompleted => "turn.completed",
            TurnCancelled => "turn.cancelled",
            TurnFailed => "turn.failed",
            ActionStarted => "action.started",
            ActionCompleted => "action.completed",
            ActionFailed => "action.failed",
            ToolCallStarted => "tool.call.started",
            ToolCallCompleted => "tool.call.completed",
            ToolCallFailed => "tool.call.failed",
        }
    }

    /// Every event kind, in publication-neutral order. Used to build the derived
    /// [`InstrumentationProviderDefinition::events`] map.
    pub const ALL: [InstrumentationEventKind; 31] = {
        use InstrumentationEventKind::*;
        [
            ChannelDeliveryStarted,
            ChannelDeliveryCancelled,
            ChannelDeliveryCompleted,
            ChannelDeliveryFailed,
            StepAttemptStarted,
            StepAttemptCompleted,
            StepAttemptFailed,
            StepAttemptMetadata,
            ModelCallStarted,
            ModelCallCompleted,
            ModelCallFailed,
            ModelCallAbandoned,
            MemoryOperationStarted,
            MemoryOperationCompleted,
            MemoryOperationFailed,
            InputRequested,
            InputResolved,
            SessionStarted,
            SessionCompleted,
            SessionWaiting,
            SessionFailed,
            TurnStarted,
            TurnCompleted,
            TurnCancelled,
            TurnFailed,
            ActionStarted,
            ActionCompleted,
            ActionFailed,
            ToolCallStarted,
            ToolCallCompleted,
            ToolCallFailed,
        ]
    };
}

impl InstrumentationEvent {
    /// The wire `type` tag this event carries.
    pub fn kind(&self) -> InstrumentationEventKind {
        use InstrumentationEvent::*;
        match self {
            ChannelDeliveryStarted(_) => InstrumentationEventKind::ChannelDeliveryStarted,
            ChannelDeliveryCancelled(_) => InstrumentationEventKind::ChannelDeliveryCancelled,
            ChannelDeliveryCompleted(_) => InstrumentationEventKind::ChannelDeliveryCompleted,
            ChannelDeliveryFailed(_) => InstrumentationEventKind::ChannelDeliveryFailed,
            StepAttemptStarted(_) => InstrumentationEventKind::StepAttemptStarted,
            StepAttemptCompleted(_) => InstrumentationEventKind::StepAttemptCompleted,
            StepAttemptFailed(_) => InstrumentationEventKind::StepAttemptFailed,
            StepAttemptMetadata(_) => InstrumentationEventKind::StepAttemptMetadata,
            ModelCallStarted(_) => InstrumentationEventKind::ModelCallStarted,
            ModelCallCompleted(_) => InstrumentationEventKind::ModelCallCompleted,
            ModelCallFailed(_) => InstrumentationEventKind::ModelCallFailed,
            ModelCallAbandoned(_) => InstrumentationEventKind::ModelCallAbandoned,
            MemoryOperationStarted(_) => InstrumentationEventKind::MemoryOperationStarted,
            MemoryOperationCompleted(_) => InstrumentationEventKind::MemoryOperationCompleted,
            MemoryOperationFailed(_) => InstrumentationEventKind::MemoryOperationFailed,
            InputRequested(_) => InstrumentationEventKind::InputRequested,
            InputResolved(_) => InstrumentationEventKind::InputResolved,
            SessionStarted(_) => InstrumentationEventKind::SessionStarted,
            SessionCompleted(_) => InstrumentationEventKind::SessionCompleted,
            SessionWaiting(_) => InstrumentationEventKind::SessionWaiting,
            SessionFailed(_) => InstrumentationEventKind::SessionFailed,
            TurnStarted(_) => InstrumentationEventKind::TurnStarted,
            TurnCompleted(_) => InstrumentationEventKind::TurnCompleted,
            TurnCancelled(_) => InstrumentationEventKind::TurnCancelled,
            TurnFailed(_) => InstrumentationEventKind::TurnFailed,
            ActionStarted(_) => InstrumentationEventKind::ActionStarted,
            ActionCompleted(_) => InstrumentationEventKind::ActionCompleted,
            ActionFailed(_) => InstrumentationEventKind::ActionFailed,
            ToolCallStarted(_) => InstrumentationEventKind::ToolCallStarted,
            ToolCallCompleted(_) => InstrumentationEventKind::ToolCallCompleted,
            ToolCallFailed(_) => InstrumentationEventKind::ToolCallFailed,
        }
    }

    /// The operation identity every event carries, used for durable state scoping and dedup.
    pub fn idempotency_key(&self) -> &str {
        use InstrumentationEvent::*;
        match self {
            ChannelDeliveryStarted(e) => &e.idempotency_key,
            ChannelDeliveryCancelled(e)
            | ChannelDeliveryCompleted(e)
            | ChannelDeliveryFailed(e) => &e.idempotency_key,
            StepAttemptStarted(e) => &e.idempotency_key,
            StepAttemptCompleted(e) => &e.idempotency_key,
            StepAttemptFailed(e) => &e.idempotency_key,
            StepAttemptMetadata(e) => &e.idempotency_key,
            ModelCallStarted(e) => &e.idempotency_key,
            ModelCallCompleted(e) => &e.idempotency_key,
            ModelCallFailed(e) => &e.idempotency_key,
            ModelCallAbandoned(e) => &e.idempotency_key,
            MemoryOperationStarted(e) => &e.idempotency_key,
            MemoryOperationCompleted(e) => &e.idempotency_key,
            MemoryOperationFailed(e) => &e.idempotency_key,
            InputRequested(e) => &e.idempotency_key,
            InputResolved(e) => &e.idempotency_key,
            SessionStarted(e) => &e.idempotency_key,
            SessionCompleted(e) | SessionWaiting(e) => &e.idempotency_key,
            SessionFailed(e) => &e.idempotency_key,
            TurnStarted(e) => &e.idempotency_key,
            TurnCompleted(e) | TurnCancelled(e) => &e.idempotency_key,
            TurnFailed(e) => &e.idempotency_key,
            ActionStarted(e) => &e.idempotency_key,
            ActionCompleted(e) => &e.idempotency_key,
            ActionFailed(e) => &e.idempotency_key,
            ToolCallStarted(e) => &e.idempotency_key,
            ToolCallCompleted(e) => &e.idempotency_key,
            ToolCallFailed(e) => &e.idempotency_key,
        }
    }

    /// Whether this event is the terminal (or, for input, resolved) half of a correlated pair.
    /// Mirrors eve's `isTerminal` in `instrumentation/dispatch.ts`.
    pub fn is_terminal(&self) -> bool {
        use InstrumentationEventKind::*;
        matches!(
            self.kind(),
            ChannelDeliveryCancelled
                | ChannelDeliveryCompleted
                | ChannelDeliveryFailed
                | StepAttemptCompleted
                | StepAttemptFailed
                | ModelCallCompleted
                | ModelCallFailed
                | ModelCallAbandoned
                | MemoryOperationCompleted
                | MemoryOperationFailed
                | InputResolved
                | SessionCompleted
                | SessionFailed
                | TurnCompleted
                | TurnCancelled
                | TurnFailed
                | ActionCompleted
                | ActionFailed
                | ToolCallCompleted
                | ToolCallFailed
        )
    }
}

// ---------------------------------------------------------------------------------------------
// Provider handler plumbing
// ---------------------------------------------------------------------------------------------

/// The second argument to every handler: durable state scoped to this provider and this
/// operation (`InstrumentationHandlerContext`).
pub struct InstrumentationHandlerContext {
    pub state: InstrumentationStateSlot,
}

/// One event handler. Stored type-erased over [`InstrumentationEvent`]; dispatch only ever
/// invokes a handler for the event kind it was registered under, so a handler may assume its
/// `event.kind()` matches.
pub type InstrumentationEventHandler = Arc<
    dyn Fn(InstrumentationEvent, InstrumentationHandlerContext) -> BoxFuture<'static, ()>
        + Send
        + Sync,
>;

/// A provider's own projection of an event, applied after capture filtering and before its
/// handler runs (`InstrumentationProviderDefinition.projectEvent`).
pub type InstrumentationProjectEventFn =
    Arc<dyn Fn(InstrumentationEvent) -> BoxFuture<'static, InstrumentationEvent> + Send + Sync>;

/// Internal normalized provider shape consumed by the instrumentation bus
/// (`InstrumentationProviderDefinition`).
#[derive(Clone, Default)]
pub struct InstrumentationProviderDefinition {
    pub name: String,
    /// Durable state identity, separate from the human-readable log name.
    pub state_namespace: Option<String>,
    /// Internal provider-specific projection applied after capture filtering: the bus hands the
    /// provider's handler what this returns for the provider's visible event.
    pub project_event: Option<InstrumentationProjectEventFn>,
    /// Provider-specific event admission and directional content policy.
    pub trace_policy: Option<TraceCapturePolicy>,
    pub events: HashMap<InstrumentationEventKind, InstrumentationEventHandler>,
    /// Drains anything buffered. Driven by the runtime, not by the bus.
    pub flush: Option<Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>>,
    /// Releases resources when the process is going away.
    pub shutdown: Option<Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>>,
}

impl std::fmt::Debug for InstrumentationProviderDefinition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InstrumentationProviderDefinition")
            .field("name", &self.name)
            .field("state_namespace", &self.state_namespace)
            .field("events", &self.events.keys().collect::<Vec<_>>())
            .finish_non_exhaustive()
    }
}

/// Three ordered groups a `defineInstrumentation`-produced set of providers dispatches through:
/// `serialBefore` handlers run in order, `parallel` handlers run concurrently and
/// failure-isolated, then `serialAfter` handlers run in order (`InstrumentationDispatchGroups`).
#[derive(Clone, Default)]
pub struct InstrumentationDispatchGroups {
    pub serial_before: Vec<InstrumentationProviderDefinition>,
    pub parallel: Vec<InstrumentationProviderDefinition>,
    pub serial_after: Vec<InstrumentationProviderDefinition>,
}

/// What [`crate::dispatch::create_instrumentation_dispatcher`] accepts: either a flat list
/// (dispatched serially, in author order) or explicit ordering groups
/// (`InstrumentationHooksInput`).
pub enum InstrumentationHooksInput {
    Flat(Vec<InstrumentationProviderDefinition>),
    Groups(InstrumentationDispatchGroups),
}

impl From<Vec<InstrumentationProviderDefinition>> for InstrumentationHooksInput {
    fn from(value: Vec<InstrumentationProviderDefinition>) -> Self {
        InstrumentationHooksInput::Flat(value)
    }
}

impl From<InstrumentationDispatchGroups> for InstrumentationHooksInput {
    fn from(value: InstrumentationDispatchGroups) -> Self {
        InstrumentationHooksInput::Groups(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn action_completed_carries_the_literal_completed_outcome() {
        let event = InstrumentationEvent::ActionCompleted(InstrumentationActionCompletedEvent {
            accepted_at_ms: None,
            idempotency_key: "k".into(),
            outcome: InstrumentationActionCompletedOutcome::Completed,
            output: InstrumentationActionOutput::Result { output: None },
            scope: InstrumentationAttemptScope {
                channel_audience: None,
                attempt_id: "a1".into(),
                attempt_index: 0,
                function_id: None,
                root_session_id: None,
                session_id: "s1".into(),
                step_index: 0,
                turn_id: "t1".into(),
            },
            usage: None,
        });
        let wire = serde_json::to_value(&event).expect("serializes");
        assert_eq!(wire["type"], serde_json::json!("action.completed"));
        assert_eq!(wire["outcome"], serde_json::json!("completed"));
        assert_eq!(
            serde_json::from_value::<InstrumentationEvent>(wire.clone()).expect("round-trips"),
            event
        );

        let mut failed = wire;
        failed["outcome"] = serde_json::json!("failed");
        assert!(serde_json::from_value::<InstrumentationEvent>(failed).is_err());
    }
}

#[cfg(test)]
#[path = "model_abandoned_lifecycle_tests.rs"]
mod model_abandoned_tests;
