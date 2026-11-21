//! Context keys (`context/keys.ts`) and the step-local carriers shared by lifecycle dispatchers.
//!
//! Keys whose value types belong to later tiers (`eve.channel`, `eve.bundle`,
//! `eve.connectionRegistry`, `eve.internal.handleEvent`) are declared by the crates that own
//! those types, under the names in [`crate::key_names`].

use std::sync::Arc;

use adam_compiler::manifest::CompiledRuntimeModelReference;
use adam_definitions::agent::{ModelInstance, Reasoning};
use adam_definitions::memory::{MemoryScope, MemoryTurnContext, MemoryVisibility};
use adam_protocol::inbox::{SESSION_INBOX_CONTEXT_KEY, SessionInboxAddress};
use adam_protocol::{
    ActivityObserverConfig, ChannelAudience, ChannelDeliveryMetadata, ConversationContext,
    JsonObject, JsonValue, ModelMessage, RunMode, SessionAuth, SessionAuthContext, SessionCallback,
    SessionCapabilities, SessionParent, SessionTraceContext, SessionTurn, TaskDeliveryPolicy,
};
use adam_tasks::TaskDeliveryPhase;
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

use crate::context_key;
use crate::dynamic_tool_metadata::PersistedDynamicToolMetadata;
use crate::key::ContextKeyCodec;
use crate::key_names::{
    CHANNEL_CONTEXT_KEY_NAME, SESSION_CALLBACK_CONTEXT_KEY_NAME,
    TASK_DELIVERY_POLICY_CONTEXT_KEY_NAME,
};
use crate::sandbox_access::SandboxAccess;

// ---------------------------------------------------------------------------------------------
// Session types (public API surface)
// ---------------------------------------------------------------------------------------------

/// Internal session metadata seeded into the context container under [`SESSION_KEY`].
///
/// This is not the shape authored code observes. Tools, hooks, and channel events receive the
/// `SessionContext.session` projection, whose session id is exposed as `id`, not `session_id`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Session {
    pub auth: SessionAuth,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<SessionParent>,
    pub session_id: String,
    pub turn: SessionTurn,
}

// ---------------------------------------------------------------------------------------------
// Seed keys: serializable values carried across workflow step boundaries.
// ---------------------------------------------------------------------------------------------

context_key!(pub static AUTH_KEY: Option<SessionAuthContext> = "eve.auth");
context_key!(pub static INITIATOR_AUTH_KEY: Option<SessionAuthContext> = "eve.initiatorAuth");
context_key!(pub static SESSION_ID_KEY: String = "eve.sessionId");
context_key!(pub static CONVERSATION_ID_KEY: String = "eve.conversationId");
context_key!(pub static SESSION_INBOX_KEY: SessionInboxAddress = SESSION_INBOX_CONTEXT_KEY);
context_key!(pub static CONTINUATION_TOKEN_KEY: String = "eve.continuationToken");
context_key!(
    /// Every channel continuation address requested for this session, in claim order.
    pub static CONTINUATION_HOOK_TOKENS_KEY: Vec<String> = "eve.continuationHookTokens"
);
context_key!(pub static CHANNEL_REQUEST_ID_KEY: String = "eve.channelRequestId");

/// Parent-verified local client provenance, valid only for the current dev host secret.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LocalDevRequestProvenance {
    pub address: String,
    pub interactive_client: bool,
    pub signature: String,
}
context_key!(pub static LOCAL_DEV_REQUEST_KEY: LocalDevRequestProvenance = "eve.internal.localDevRequest");

context_key!(
    /// Authored schedule whose dispatch created this session.
    pub static SCHEDULE_ID_KEY: String = "eve.scheduleId"
);
context_key!(
    /// Provider occurrence attribution; this value never recreates a delivery capability.
    pub static SCHEDULE_OCCURRENCE_KEY: adam_definitions::schedule_provider::ScheduleOccurrenceIdentity = "eve.scheduleOccurrence"
);
context_key!(
    /// Display title derived from the session's initial input.
    pub static SESSION_TITLE_KEY: String = "eve.sessionTitle"
);
context_key!(pub static CHANNEL_DELIVERY_KEY: ChannelDeliveryMetadata = "eve.channelDelivery");
context_key!(
    /// Accepted messages whose response owns the current turn's durable stream events.
    pub static TURN_DELIVERY_IDS_KEY: Vec<String> = "eve.turnDeliveryIds"
);
context_key!(
    /// Resolved task delivery policy, also read by the workflow inbox (`TaskDeliveryPolicyKey`).
    pub static TASK_DELIVERY_POLICY_KEY: TaskDeliveryPolicy = TASK_DELIVERY_POLICY_CONTEXT_KEY_NAME
);
context_key!(
    /// Task-reporting phase for the active root turn.
    pub static TURN_TASK_DELIVERY_KEY: TaskDeliveryPhase = "eve.turnTaskDelivery"
);

/// Last framework announcements recorded in the retained session history.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HistoryState {
    /// Canonical values last announced in retained history.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub announcements: std::collections::BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub available_skills: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_instruction: Option<String>,
}
context_key!(pub static HISTORY_STATE_KEY: HistoryState = "eve.historyState");

/// One channel delivery the instrumentation tier tracks (`InstrumentationChannelDeliveryRef`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationChannelDeliveryRef {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_audience: Option<ChannelAudience>,
    pub channel_kind: String,
    pub channel_name: String,
    pub delivery_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_trace_context: Option<JsonValue>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActiveChannelDelivery {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_type: Option<String>,
    pub delivery: InstrumentationChannelDeliveryRef,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub policy_agent_name: Option<String>,
    pub root_session_id: String,
    pub sequence: u64,
    pub session_id: String,
    pub turn_id: String,
}
context_key!(pub static ACTIVE_CHANNEL_DELIVERIES_KEY: Vec<ActiveChannelDelivery> = "eve.activeChannelDeliveries");

/// Instrumentation projection of the active channel adapter.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChannelInstrumentationProjection {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_type: Option<String>,
    pub kind: String,
    pub metadata: JsonObject,
}
context_key!(pub static CHANNEL_INSTRUMENTATION_KEY: ChannelInstrumentationProjection = "eve.channelInstrumentation");

context_key!(pub static MODE_KEY: RunMode = "eve.mode");
context_key!(pub static PARENT_SESSION_KEY: SessionParent = "eve.parentSession");
context_key!(
    /// Separate from [`PARENT_SESSION_KEY`] so it stays out of what extensions read.
    pub static PARENT_TRACE_CONTEXT_KEY: SessionTraceContext = "eve.parentTraceContext"
);
pub type SessionTraceSeed = SessionTraceContext;
context_key!(pub static SESSION_TRACE_SEED_KEY: SessionTraceSeed = "eve.sessionTraceSeed");
context_key!(pub static OTEL_TRACE_ENABLED_KEY: bool = "eve.otelTraceEnabled");
context_key!(
    /// Session-level capability flags. Set on root runs by channel routes and inherited pointwise
    /// by subagent dispatch so HITL readiness flows through a conversation chain.
    pub static CAPABILITIES_KEY: SessionCapabilities = "eve.capabilities"
);
context_key!(pub static ACTIVITY_OBSERVER_KEY: ActivityObserverConfig = "eve.activityObserver");
context_key!(
    /// Originating root turn that owns the current user-visible activity artifact.
    pub static ACTIVITY_ROOT_TURN_ID_KEY: String = "eve.activityRootTurnId"
);
context_key!(
    /// Pending HITL request identities that keep the current activity artifact open.
    pub static ACTIVITY_PENDING_BLOCKERS_KEY: Vec<String> = "eve.activityPendingBlockers"
);
context_key!(
    /// Optional framework-owned caller callback captured when the session is created.
    pub static SESSION_CALLBACK_KEY: SessionCallback = SESSION_CALLBACK_CONTEXT_KEY_NAME
);

/// Serialized form of the channel adapter slot (`eve.channel`), readable without the runtime.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SerializedChannelAdapter {
    pub kind: String,
    #[serde(default)]
    pub state: JsonObject,
}

/// Reads the serialized channel adapter kind from a serialized context map.
pub fn serialized_channel_kind(serialized: &JsonObject) -> Option<&str> {
    serialized
        .get(CHANNEL_CONTEXT_KEY_NAME)?
        .get("kind")?
        .as_str()
}

// ---------------------------------------------------------------------------------------------
// Derived keys: reconstructed by providers each step, never serialized.
// ---------------------------------------------------------------------------------------------

context_key!(transient pub static SESSION_KEY: Session = "eve.session");
context_key!(transient pub static SANDBOX_KEY: Arc<dyn SandboxAccess> = "eve.sandbox");

// ---------------------------------------------------------------------------------------------
// Dynamic model keys
// ---------------------------------------------------------------------------------------------

/// Runtime-owned model identifier prepared for one harness turn (`RuntimeModelReference`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RuntimeModelReference {
    #[serde(flatten)]
    pub model: CompiledRuntimeModelReference,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning: Option<Reasoning>,
}

/// Invocation-bound model applied after resolving a local child agent's own configuration.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AgentSessionRuntimeOverrides {
    pub model: RuntimeModelReference,
}
context_key!(pub static AGENT_SESSION_RUNTIME_OVERRIDES_KEY: AgentSessionRuntimeOverrides = "eve.agentSessionRuntimeOverrides");

impl RuntimeModelReference {
    pub fn id(&self) -> &str {
        &self.model.id
    }
}

context_key!(
    /// Static model configured for the effective turn agent, or `None` for a dynamic-only agent.
    pub static STATIC_MODEL_REFERENCE_KEY: Option<RuntimeModelReference> = "eve.staticModelReference"
);
context_key!(
    /// Session-scoped dynamic model selection (from `session.started`).
    pub static SESSION_DYNAMIC_MODEL_REFERENCE_KEY: Option<RuntimeModelReference> = "eve.sessionDynamicModelReference"
);
context_key!(
    /// Turn-scoped dynamic model selection (from `turn.started`).
    pub static TURN_DYNAMIC_MODEL_REFERENCE_KEY: Option<RuntimeModelReference> = "eve.turnDynamicModelReference"
);

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CachedModelMetadata {
    pub context_window_tokens: u64,
    pub expires_at: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_output_tokens: Option<u64>,
    pub resolved_model_id: String,
}
context_key!(
    /// Successful runtime catalog selections cached in durable workflow state.
    pub static RUNTIME_MODEL_METADATA_CACHE_KEY: IndexMap<String, CachedModelMetadata> = "eve.runtimeModelMetadataCache"
);

/// A live step-scoped model selection.
#[derive(Clone, Debug, PartialEq)]
pub struct LiveDynamicModelSelection {
    /// Live provider instance; absent for string selections, which resolve through the reference.
    pub model: Option<ModelInstance>,
    pub reference: RuntimeModelReference,
}
context_key!(
    transient
    /// Virtual step-scoped dynamic model selection (from `step.started`); never serialized.
    pub static LIVE_STEP_DYNAMIC_MODEL_SELECTION_KEY: Option<LiveDynamicModelSelection> = "eve.liveStepDynamicModelSelection"
);

// ---------------------------------------------------------------------------------------------
// Dynamic tool keys
// ---------------------------------------------------------------------------------------------

context_key!(
    /// Session-scoped dynamic tool metadata (from `session.started`). Persists for the session lifetime.
    pub static SESSION_DYNAMIC_TOOL_METADATA_KEY: Vec<PersistedDynamicToolMetadata> = "eve.sessionDynamicToolMetadata"
);
context_key!(
    /// Runtime revision that last resolved session-scoped dynamic tools.
    pub static SESSION_DYNAMIC_TOOL_RUNTIME_REVISION_KEY: String = "eve.sessionDynamicToolRuntimeRevision"
);
context_key!(
    /// Turn-scoped dynamic tool metadata (from `turn.started`). Replaced each turn.
    pub static TURN_DYNAMIC_TOOL_METADATA_KEY: Vec<PersistedDynamicToolMetadata> = "eve.turnDynamicToolMetadata"
);
context_key!(
    /// Step-scoped dynamic tool metadata, replaced before each model step.
    pub static STEP_DYNAMIC_TOOL_METADATA_KEY: Vec<PersistedDynamicToolMetadata> = "eve.stepDynamicToolMetadata"
);

// ---------------------------------------------------------------------------------------------
// Memory keys
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LockedMemorySlot {
    pub scope: MemoryScope,
    pub slot: String,
    pub turn: MemoryTurnContext,
    pub visibility: MemoryVisibility,
}
context_key!(pub static TURN_MEMORY_LOCKS_KEY: IndexMap<String, LockedMemorySlot> = "eve.memory.turnLocks");

/// Projects retained history into the model-visible view for one step.
pub type HistoryViewProjector =
    Arc<dyn Fn(&HistoryViewProjectionInput) -> Vec<ModelMessage> + Send + Sync>;

#[derive(Clone, Debug, PartialEq)]
pub struct HistoryViewProjectionInput {
    pub messages: Vec<ModelMessage>,
    pub state: Option<JsonObject>,
}

/// A prepared memory preamble. Step-local: it carries a live projector.
#[derive(Clone)]
pub struct PreparedMemoryPreamble {
    pub projector: Option<HistoryViewProjector>,
    pub history: Vec<ModelMessage>,
    pub input: Vec<ModelMessage>,
    pub state: Option<JsonObject>,
}

impl std::fmt::Debug for PreparedMemoryPreamble {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedMemoryPreamble")
            .field("has_projector", &self.projector.is_some())
            .field("history", &self.history.len())
            .field("input", &self.input.len())
            .finish()
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingMemoryCommit {
    /// Records recalled by this operation, appended to the owner's prepared history.
    pub recalled_messages: Vec<ModelMessage>,
    pub state: JsonObject,
}

context_key!(transient pub static PREPARED_MEMORY_PREAMBLE_KEY: PreparedMemoryPreamble = "eve.memory.preparedPreamble");
context_key!(pub static PENDING_MEMORY_COMMIT_KEY: PendingMemoryCommit = "eve.memory.pendingCommit");

/// The kind of compaction whose opening the native session accepts.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum MemoryCompactionMode {
    Manual,
    Automatic,
}

/// Original pre-compaction inputs, bound to one accepted native opening.
/// Paid usage is deliberately absent: retry adoption can change its running totals.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MemoryCompactionOpeningInput {
    pub session_id: String,
    pub sequence: u64,
    pub step_index: u64,
    pub turn_id: String,
    pub mode: MemoryCompactionMode,
    pub model_id: String,
    pub history: Vec<ModelMessage>,
    pub principal: Option<SessionAuthContext>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum MemoryCompactionPhase {
    Requested,
    Completed,
}

impl MemoryCompactionPhase {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Requested => "compaction.requested",
            Self::Completed => "compaction.completed",
        }
    }
}

/// Actual resolved memory target checked before a compaction callback is invoked.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MemoryCompactionTarget {
    pub phase: MemoryCompactionPhase,
    pub node_id: String,
    pub slot: String,
    pub logical_path: String,
    pub namespace_key: String,
    pub scope_key: String,
    pub scope: MemoryScope,
    pub principal: Option<SessionAuthContext>,
}

/// Native compaction ownership refusal. Serialized error labels cannot recreate this marker.
/// The cause stays private and typed so ownership loss, cancellation and writer failure retain
/// their existing meaning through the Harness boundary.
#[derive(Clone, Debug)]
pub struct MemoryCompactionOpeningError {
    cause: Arc<dyn std::error::Error + Send + Sync>,
}

impl MemoryCompactionOpeningError {
    pub fn from_native(cause: adam_definitions::BoxError) -> Self {
        Self {
            cause: Arc::from(cause),
        }
    }
}

impl std::fmt::Display for MemoryCompactionOpeningError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(
            "The compaction memory opening could not be verified; the memory operation is blocked.",
        )
    }
}

impl std::error::Error for MemoryCompactionOpeningError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.cause.as_ref())
    }
}

/// A live native opening. Implementations verify the current owner and accepted target;
/// neither serialized context nor public lifecycle coordinates provide that authority.
pub trait MemoryCompactionOpening: Send + Sync {
    fn id(&self) -> &str;

    fn operation_id(
        &self,
        target: MemoryCompactionTarget,
    ) -> adam_definitions::BoxFuture<'_, Result<String, adam_definitions::BoxError>>;
}

/// Step-local capability shared by both compaction phases, never restored from JSON.
#[derive(Clone)]
pub struct MemoryCompactionIdentity {
    opening: Arc<dyn MemoryCompactionOpening>,
}

impl MemoryCompactionIdentity {
    pub fn new(opening: Arc<dyn MemoryCompactionOpening>) -> Self {
        Self { opening }
    }

    pub fn id(&self) -> &str {
        self.opening.id()
    }

    pub fn operation_id(
        &self,
        target: MemoryCompactionTarget,
    ) -> adam_definitions::BoxFuture<'_, Result<String, adam_definitions::BoxError>> {
        self.opening.operation_id(target)
    }
}

impl std::fmt::Debug for MemoryCompactionIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryCompactionIdentity")
            .finish_non_exhaustive()
    }
}

impl PartialEq for MemoryCompactionIdentity {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.opening, &other.opening)
    }
}

pub type OpenMemoryCompaction = Arc<
    dyn Fn(
            MemoryCompactionOpeningInput,
        ) -> adam_definitions::BoxFuture<
            'static,
            Result<MemoryCompactionIdentity, adam_definitions::BoxError>,
        > + Send
        + Sync,
>;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PreparedMemoryCompaction {
    /// Runtime ownership is not a serialized permission or replay token.
    #[serde(skip)]
    pub opening: Option<MemoryCompactionIdentity>,
    pub history: Vec<ModelMessage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<JsonObject>,
}
context_key!(pub static PREPARED_MEMORY_COMPACTION_KEY: PreparedMemoryCompaction = "eve.memory.preparedCompaction");

// ---------------------------------------------------------------------------------------------
// Dynamic subagent keys
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DynamicSubagentCompactionConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<RuntimeModelReference>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub threshold_percent: Option<f64>,
}

/// Serializable limits of a dynamic selection; live usage policies come from the root agent.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DynamicSubagentLimits {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_timeout_ms: Option<adam_protocol::Limit<u64>>,
}

/// Normalized `defineAgent` result returned by a dynamic subagent resolver.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DynamicSubagentAgentConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction: Option<DynamicSubagentCompactionConfig>,
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limits: Option<DynamicSubagentLimits>,
    pub model: RuntimeModelReference,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<JsonObject>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning: Option<Reasoning>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool: Option<bool>,
}

/// Normalized `defineRemoteAgent` result returned by a dynamic subagent resolver.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DynamicRemoteAgentConfig {
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forward_principal: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<JsonObject>,
    #[serde(
        default,
        skip_serializing_if = "adam_definitions::subagent::RemoteAgentProtocol::is_native_unversioned"
    )]
    pub remote_protocol: adam_definitions::subagent::RemoteAgentProtocol,
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool: Option<bool>,
    pub url: String,
}

/// A durable dynamic subagent selection. `prepared` is the serializable model-visible delegation
/// tool prepared for the turn; the runtime owns its typed form.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum DurableDynamicSubagentSelectionValue {
    Subagent {
        #[serde(rename = "agentConfig")]
        agent_config: DynamicSubagentAgentConfig,
        prepared: JsonValue,
    },
    Remote {
        prepared: JsonValue,
        #[serde(rename = "remoteAgent")]
        remote_agent: DynamicRemoteAgentConfig,
    },
}

/// `null` records a resolver that returned no agent for the slot.
pub type DurableDynamicSubagentSelection = Option<DurableDynamicSubagentSelectionValue>;

context_key!(pub static SESSION_DYNAMIC_SUBAGENT_SELECTIONS_KEY: IndexMap<String, DurableDynamicSubagentSelection> = "eve.sessionDynamicSubagentSelections");
context_key!(pub static TURN_DYNAMIC_SUBAGENT_SELECTIONS_KEY: IndexMap<String, DurableDynamicSubagentSelection> = "eve.turnDynamicSubagentSelections");
context_key!(pub static SESSION_DYNAMIC_SUBAGENT_RUNTIME_REVISION_KEY: String = "eve.sessionDynamicSubagentRuntimeRevision");
context_key!(pub static DYNAMIC_SUBAGENT_AGENT_CONFIG_KEY: DynamicSubagentAgentConfig = "eve.dynamicSubagentAgentConfig");

// ---------------------------------------------------------------------------------------------
// Dynamic skill keys
// ---------------------------------------------------------------------------------------------

/// Durable metadata for one session-scoped dynamic skill.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DurableDynamicSkillMetadata {
    pub name: String,
    pub description: String,
}
context_key!(
    /// Durable map from resolver slug to the qualified skills it last produced.
    pub static DYNAMIC_SKILL_MANIFEST_KEY: IndexMap<String, Vec<DurableDynamicSkillMetadata>> = "eve.dynamicSkillManifest"
);

// ---------------------------------------------------------------------------------------------
// Dynamic instruction keys
// ---------------------------------------------------------------------------------------------

context_key!(
    /// Durable session-scoped instruction messages (from `session.started` resolvers), keyed by resolver slug.
    pub static SESSION_DYNAMIC_INSTRUCTIONS_KEY: IndexMap<String, Vec<ModelMessage>> = "eve.sessionDynamicInstructions"
);
context_key!(
    /// Durable turn-scoped instruction messages (from `turn.started` resolvers), keyed by resolver slug.
    pub static TURN_DYNAMIC_INSTRUCTIONS_KEY: IndexMap<String, Vec<ModelMessage>> = "eve.turnDynamicInstructions"
);
context_key!(
    /// Existing history exposed only to instructions resolvers during a preamble.
    pub static DYNAMIC_INSTRUCTION_RESOLVE_MESSAGES_KEY: Vec<ModelMessage> = "eve.dynamicInstructionResolveMessages"
);
context_key!(
    /// User-role results waiting to be committed immediately after a preamble.
    pub static PENDING_DYNAMIC_INSTRUCTION_USER_MESSAGES_KEY: Vec<ModelMessage> = "eve.pendingDynamicInstructionUserMessages"
);

// ---------------------------------------------------------------------------------------------
// Conversation context (`shared/conversation-context.ts`)
// ---------------------------------------------------------------------------------------------

struct ConversationContextCodec;

impl ContextKeyCodec<ConversationContext> for ConversationContextCodec {
    fn serialize(
        &self,
        value: &ConversationContext,
    ) -> Result<JsonValue, adam_definitions::BoxError> {
        Ok(serde_json::to_value(value)?)
    }
    fn deserialize<'a>(
        &'a self,
        data: JsonValue,
        _ctx: &'a dyn crate::key::ContextReader,
    ) -> adam_definitions::BoxFuture<'a, Result<ConversationContext, adam_definitions::BoxError>>
    {
        let value = adam_protocol::normalize_conversation_context(&data)
            .unwrap_or_else(adam_protocol::unknown_conversation_context);
        Box::pin(async move { Ok(value) })
    }
}

static CONVERSATION_CONTEXT_CODEC: ConversationContextCodec = ConversationContextCodec;

context_key!(
    codec
    /// Durable conversation identity; legacy sessions without it read as the unknown conversation.
    pub static CONVERSATION_CONTEXT_KEY: ConversationContext = "eve.conversation", &CONVERSATION_CONTEXT_CODEC
);

#[cfg(test)]
mod dynamic_usage_limits_tests {
    use super::*;

    #[test]
    fn dynamic_limits_never_decode_serialized_callbacks_or_retired_caps() {
        for value in [
            serde_json::json!({"sessionUsage": false}),
            serde_json::json!({"sessionUsage": true}),
            serde_json::json!({"maxInputTokensPerSession": 10}),
            serde_json::json!({"maxOutputTokensPerSession": false}),
            serde_json::json!({"maxTokenCostUsdPerSession": 1.5}),
        ] {
            assert!(
                serde_json::from_value::<DynamicSubagentLimits>(value.clone()).is_err(),
                "{value}"
            );
        }
        assert_eq!(
            serde_json::from_value::<DynamicSubagentLimits>(
                serde_json::json!({"sessionTimeoutMs": false})
            )
            .unwrap()
            .session_timeout_ms,
            Some(adam_protocol::Limit::Off(adam_protocol::False))
        );
    }
}

// Native tool send capability is reconstructed by the owning turn, never from serialized data.
context_key!(transient pub static TOOL_CHANNEL_KEY: adam_definitions::channel::ToolChannelContext = "eve.internal.toolChannel");
