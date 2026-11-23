//! Wire half of `channel/types.ts`: session lineage, auth, commands, deliver payloads and the
//! durable hook payload union. Runtime-facing traits (`Runtime`, `RunInput`) live in `adam-channel`.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::action_types::RuntimeActionResult;
use crate::activity::{ActivityVersion1, ActivityWorkIdentityV1};
use crate::inbox::SessionInboxAddress;
use crate::input::{InputRequest, InputResponse};
use crate::instrumentation::{ForwardedTraceAssertion, InstrumentationDecision};
use crate::json::{JsonObject, JsonValue};
use crate::message::{
    ApprovalCandidateData, ApprovalSettledData, AuthorizationCompletedData,
    AuthorizationRequiredData, StreamEventBody,
};
use crate::task::{
    TaskAgentRequestDelivery, TaskAuthorizationEventDelivery, TaskInputRequestDelivery, TaskView,
};
use crate::user_content::UserContent;

#[path = "session_remote_interaction.rs"]
mod remote_interaction;
pub use remote_interaction::{
    RemoteInteractionAudience, RemoteInteractionCall, RemoteInteractionLink,
    RemoteInteractionOpened, RemoteInteractionOption, RemoteInteractionOrigin,
    RemoteInteractionOwner, RemoteInteractionRequest, RemoteInteractionSettled,
    RemoteInteractionSubject, RemoteResponseAdmitted, RemoteResponseSettled, RemoteSignInChallenge,
    RemoteSignInPrincipal, SubagentInteractionEvent, SubagentInteractionHookPayload,
    SubagentInteractionKind, SubagentInteractionRemote, SubagentInteractionRoute,
};

// ---------------------------------------------------------------------------------------------
// Serde helpers
// ---------------------------------------------------------------------------------------------

/// `Option<Option<T>>` field helper: absent → `None`, `null` → `Some(None)`, value → `Some(Some(v))`.
pub mod nullable {
    use serde::{Deserialize, Deserializer};

    pub fn deserialize<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
        d: D,
    ) -> Result<Option<Option<T>>, D::Error> {
        Option::<T>::deserialize(d).map(Some)
    }
}

/// A `number | false` limit.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Limit<T> {
    Value(T),
    Off(crate::False),
}

impl<T: Copy> Limit<T> {
    pub fn value(&self) -> Option<T> {
        match self {
            Limit::Value(v) => Some(*v),
            Limit::Off(_) => None,
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Auth
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum AuthAttributeValue {
    One(String),
    Many(Vec<String>),
}

pub type AuthAttributes = BTreeMap<String, AuthAttributeValue>;

/// Authenticated caller principal attached to a request.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionAuthContext {
    pub attributes: AuthAttributes,
    pub authenticator: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issuer: Option<String>,
    pub principal_id: String,
    pub principal_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<String>,
}

/// Public identity of an accepted responder, without private channel attributes or credentials.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResponderIdentity {
    pub authenticator: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issuer: Option<String>,
    pub principal_id: String,
    pub principal_type: String,
}

impl From<&SessionAuthContext> for ResponderIdentity {
    fn from(auth: &SessionAuthContext) -> Self {
        Self {
            authenticator: auth.authenticator.clone(),
            issuer: auth.issuer.clone(),
            principal_id: auth.principal_id.clone(),
            principal_type: auth.principal_type.clone(),
        }
    }
}

/// Validates a forwarded public identity without accepting private channel fields.
pub fn parse_responder_identity(value: &JsonValue) -> Result<ResponderIdentity, &'static str> {
    let invalid = "Invalid workflow responder identity.";
    let object = value.as_object().ok_or(invalid)?;
    if object.keys().any(|key| {
        !matches!(
            key.as_str(),
            "authenticator" | "issuer" | "principalId" | "principalType"
        )
    }) {
        return Err(invalid);
    }
    let identity: ResponderIdentity = serde_json::from_value(value.clone()).map_err(|_| invalid)?;
    for field in [
        &identity.authenticator,
        &identity.principal_id,
        &identity.principal_type,
    ]
    .into_iter()
    .chain(identity.issuer.iter())
    {
        if field.trim().is_empty() || field.chars().any(char::is_control) {
            return Err(invalid);
        }
    }
    Ok(identity)
}

/// Auth metadata on the active session (`context/keys.ts` `SessionAuth`).
///
/// `current` is the caller of the most recent request; `initiator` is the caller who originally
/// created the session. Both are `null` on the wire when anonymous.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionAuth {
    pub current: Option<SessionAuthContext>,
    pub initiator: Option<SessionAuthContext>,
}

/// Runtime-owned authenticator kinds projected into eve session auth metadata.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RuntimeSessionAuthenticator {
    HttpBasic,
    JwtHmac,
    JwtEcdsa,
    Oidc,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RuntimeSessionPrincipalType {
    Service,
    User,
    Runtime,
    Unknown,
}

/// Serializable auth context projected onto one runtime session turn (`shared/session-auth.ts`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RuntimeSessionAuthContext {
    pub attributes: AuthAttributes,
    pub authenticator: RuntimeSessionAuthenticator,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issuer: Option<String>,
    pub principal_id: String,
    pub principal_type: RuntimeSessionPrincipalType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<String>,
}

// ---------------------------------------------------------------------------------------------
// Lineage
// ---------------------------------------------------------------------------------------------

/// Identifies one turn within a session.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionTurn {
    pub id: String,
    pub sequence: u64,
}

/// Lineage metadata for the eve parent execution that delegated this session.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionParent {
    pub call_id: String,
    pub root_session_id: String,
    pub session_id: String,
    pub turn: SessionTurn,
}

/// Serializable W3C span context identifying a parent's open trace window.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
///
/// A durable seed's `decision` and `forwardedTracePolicy` are read the way eve reads them
/// (`readInstrumentationDecision`, `readForwardedTraceAssertion`): a present but malformed value
/// fails the trace closed (a `drop` decision, the fail-closed assertion) instead of failing the
/// saved context that carries it.
pub struct SessionTraceContext {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::instrumentation::deserialize_durable_decision"
    )]
    pub decision: Option<InstrumentationDecision>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::instrumentation::deserialize_durable_forwarded_policy"
    )]
    pub forwarded_trace_policy: Option<ForwardedTraceAssertion>,
    pub span_id: String,
    pub trace_flags: u32,
    pub trace_id: String,
}

/// Framework-owned identity for one inbound channel operation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChannelDeliveryMetadata {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accepted_deployment_id: Option<String>,
    pub channel_kind: String,
    pub channel_name: String,
    pub delivery_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_trace_context: Option<SessionTraceContext>,
}

/// Associates delivery metadata with one payload in a durable envelope.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChannelDeliveryMetadataEntry {
    #[serde(flatten)]
    pub metadata: ChannelDeliveryMetadata,
    pub payload_index: u64,
}

// ---------------------------------------------------------------------------------------------
// Callers, callbacks, capabilities
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivitySinkV1 {
    pub url: String,
    pub version: ActivityVersion1,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActivityObserverConfig {
    pub sink: ActivitySinkV1,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub work_identity: Option<ActivityWorkIdentityV1>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum TurnReplyTo {
    Hook { token: String },
    Callback { token: String, url: String },
}

/// Framework-internal caller waiting for one delegated conversation turn.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TurnCaller {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activity_observer: Option<ActivityObserverConfig>,
    pub call_id: String,
    pub subagent_name: String,
    /// Present when this turn is the executor for a durable background task.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    pub reply_to: TurnReplyTo,
}

/// Initial caller callback attached to a delegated session at creation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionCallback {
    pub call_id: String,
    pub subagent_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    pub token: String,
    pub url: String,
}

/// Runtime capabilities granted to one eve session.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionCapabilities {
    /// True when the session may request input from a human (tool approvals, `ask_question`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_input: Option<bool>,
}

impl SessionCapabilities {
    pub fn can_request_input(&self) -> bool {
        self.request_input == Some(true)
    }
}

/// Runtime-supplied session limits carried down to delegated local subagents.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunSessionLimits {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_input_tokens_per_session: Option<Limit<u64>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_output_tokens_per_session: Option<Limit<u64>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_token_cost_usd_per_session: Option<Limit<f64>>,
}

// ---------------------------------------------------------------------------------------------
// Deliver payload and commands
// ---------------------------------------------------------------------------------------------

/// Framework-only task envelopes consumed before adapter/model delivery.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeliverTaskEnvelope {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_requests: Option<Vec<TaskInputRequestDelivery>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_requests: Option<Vec<TaskAgentRequestDelivery>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authorization_events: Option<Vec<TaskAuthorizationEventDelivery>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub views: Option<Vec<TaskView>>,
}

/// Base deliver payload crossing the runtime boundary. Adapters extend it with their own typed
/// fields, preserved here in `extra`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeliverPayload {
    /// Runtime-owned original-delivery grouping preserved while the input queue coalesces.
    /// Admission clears caller-supplied values before the runtime assigns this provenance.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_response_source_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_responses: Option<Vec<InputResponse>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<UserContent>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<Vec<String>>,
    /// Plain user/assistant history imported before context and the current message.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::deserialize_optional_session_history"
    )]
    pub history: Option<Vec<crate::SessionHistoryMessage>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<JsonObject>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<DeliverTaskEnvelope>,
    /// Adapter-state patch (`ChannelRespondOptions.state` / `ChannelSendOptions.state`): a
    /// partial of the channel's durable state. A new session shallow-merges the options-level
    /// patch onto its adapter before creation (see `ChannelAddress::deliver` in `adam-channel`);
    /// an existing running session receives it unchanged through this field, where only the
    /// channel's own `deliver` hook consumes it (the runtime applies no generic merge, as in
    /// eve).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<JsonObject>,
    #[serde(flatten)]
    pub extra: JsonObject,
}

/// Controls how a channel message interacts with an active turn.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TurnPolicy {
    #[default]
    Steer,
    Queue,
}

/// Controls background task wake timing and whether partial results require a report
/// (`TaskDeliveryPolicy`).
///
/// `cohort` holds a task's terminal notification until every task in its cohort has reported, so
/// the session reports the cohort once. `auto` wakes the session on each result and lets the model
/// stay silent when a partial result is not worth reporting yet.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TaskDeliveryPolicy {
    Cohort,
    Auto,
}

/// Default policy for message sends produced by current channel surfaces.
pub const DEFAULT_TURN_POLICY: TurnPolicy = TurnPolicy::Steer;

crate::literal_marker!(SendKind = "send");
crate::literal_marker!(DeliverKind = "deliver");
crate::literal_marker!(SessionTimeoutKind = "session-timeout");
crate::literal_marker!(RuntimeActionResultKind = "runtime-action-result");
crate::literal_marker!(SubagentInputRequestKind = "subagent-input-request");
crate::literal_marker!(SubagentAuthorizationEventKind = "subagent-authorization-event");
crate::literal_marker!(AllowanceTopUpRequestKind = "allowance-top-up-request");

/// The `send` session command.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SendCommand {
    /// Stable recent-window delivery identity, scoped to the logical session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    /// Stable authenticated transport mutation identity, separate from task delivery.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_id: Option<String>,
    /// Absent: unspecified. `null`: accepted with no credentials.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "nullable::deserialize"
    )]
    pub auth: Option<Option<SessionAuthContext>>,
    /// Runtime-only public answer attribution accepted by an authenticated remote answer route.
    /// It never replaces the session's requester or authorizes an approval response.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_responder: Option<ResponderIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caller: Option<TurnCaller>,
    /// Initial workflow title when delivering to a prewarmed session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default)]
    pub kind: SendKind,
    pub payload: DeliverPayload,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery: Option<ChannelDeliveryMetadata>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    /// Replay-stable identity for one task-owned child delivery.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_delivery_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_policy: Option<TurnPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_delivery_policy: Option<TaskDeliveryPolicy>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CancelCommand {
    /// Framework task whose queued child deliveries should be discarded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    /// Cancels every nonterminal task owned by the session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tasks: Option<bool>,
    /// Limits the request to the turn the caller observed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResetCommand {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// One command accepted by a durable session inbox.
#[derive(Clone, Debug, PartialEq)]
pub enum SessionCommand {
    Send(SendCommand),
    Cancel(CancelCommand),
    Compact,
    Clear,
    Reset(ResetCommand),
}

impl SessionCommand {
    pub fn kind(&self) -> &'static str {
        match self {
            SessionCommand::Send(_) => "send",
            SessionCommand::Cancel(_) => "cancel",
            SessionCommand::Compact => "compact",
            SessionCommand::Clear => "clear",
            SessionCommand::Reset(_) => "reset",
        }
    }
}

fn tagged_object<T: Serialize>(kind: &str, value: &T) -> JsonObject {
    let mut object = JsonObject::new();
    object.insert("kind".into(), JsonValue::String(kind.into()));
    if let JsonValue::Object(fields) = serde_json::to_value(value).expect("serializes") {
        for (k, v) in fields {
            if k != "kind" {
                object.insert(k, v);
            }
        }
    }
    object
}

impl Serialize for SessionCommand {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            SessionCommand::Send(command) => command.serialize(s),
            SessionCommand::Cancel(command) => tagged_object("cancel", command).serialize(s),
            SessionCommand::Compact => tagged_object("compact", &JsonObject::new()).serialize(s),
            SessionCommand::Clear => tagged_object("clear", &JsonObject::new()).serialize(s),
            SessionCommand::Reset(command) => tagged_object("reset", command).serialize(s),
        }
    }
}

impl<'de> Deserialize<'de> for SessionCommand {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        use serde::de::Error;
        let value = JsonValue::deserialize(d)?;
        let kind = value
            .get("kind")
            .and_then(JsonValue::as_str)
            .ok_or_else(|| D::Error::missing_field("kind"))?;
        match kind {
            "send" => SendCommand::deserialize(value)
                .map(SessionCommand::Send)
                .map_err(D::Error::custom),
            "cancel" => CancelCommand::deserialize(value)
                .map(SessionCommand::Cancel)
                .map_err(D::Error::custom),
            "compact" => Ok(SessionCommand::Compact),
            "clear" => Ok(SessionCommand::Clear),
            "reset" => ResetCommand::deserialize(value)
                .map(SessionCommand::Reset)
                .map_err(D::Error::custom),
            other => Err(D::Error::unknown_variant(
                other,
                &["send", "cancel", "compact", "clear", "reset"],
            )),
        }
    }
}

/// Identifies the session turn to cancel.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CancelTurnInput {
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tasks: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
}

/// Terminal outcome of a runtime run.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "lowercase")]
pub enum RunResult {
    Completed { output: String },
    Waiting,
}

/// Options accepted by `Runtime::get_event_stream`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GetEventStreamOptions {
    /// Zero-based index of the first event to emit. Negative values read from the current tail.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_index: Option<i64>,
}

// ---------------------------------------------------------------------------------------------
// Hook payloads
// ---------------------------------------------------------------------------------------------

/// Deliver payload sent through the workflow `resumeHook`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeliverHookPayload {
    /// Framework-owned original response provenance after queue coalescing. Never client input.
    #[serde(
        rename = "__eveOriginalDeliveryAuth",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub original_delivery_auth: Option<Vec<OriginalDeliveryAuth>>,
    /// Stable recent-window delivery identity, scoped to the logical session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    /// Stable authenticated transport mutation identity, separate from task delivery.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "nullable::deserialize"
    )]
    pub auth: Option<Option<SessionAuthContext>>,
    /// Runtime-only public answer attribution accepted by an authenticated remote answer route.
    /// It never replaces the session's requester or authorizes an approval response.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_responder: Option<ResponderIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caller: Option<TurnCaller>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_metadata: Option<Vec<ChannelDeliveryMetadataEntry>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_delivery_id: Option<String>,
    /// Every source notification when the session queue combines task results.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_delivery_ids: Option<Vec<String>>,
    #[serde(default)]
    pub kind: DeliverKind,
    pub payloads: Vec<DeliverPayload>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_policy: Option<TurnPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_delivery_policy: Option<TaskDeliveryPolicy>,
}

/// One original payload's accepted caller and delivery identity in a private session hook.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OriginalDeliveryAuth {
    pub payload_index: u64,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "nullable::deserialize"
    )]
    pub auth: Option<Option<SessionAuthContext>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_delivery_id: Option<String>,
}

pub const ORIGINAL_DELIVERY_AUTH_KEY: &str = "__eveOriginalDeliveryAuth";

impl DeliverHookPayload {
    pub fn validate_original_delivery_auth(&self) -> Result<(), &'static str> {
        if let Some(entries) = &self.original_delivery_auth
            && (entries.len() != self.payloads.len()
                || entries
                    .iter()
                    .enumerate()
                    .any(|(index, entry)| entry.payload_index != index as u64))
        {
            return Err("Invalid private original-delivery attribution.");
        }
        Ok(())
    }

    /// Reindexes trusted private provenance together with a selected payload subset.
    pub fn select_original_delivery_auth(
        &self,
        indexes: &[usize],
    ) -> Option<Vec<OriginalDeliveryAuth>> {
        let entries = self.original_delivery_auth.as_ref()?;
        if self.validate_original_delivery_auth().is_err()
            || indexes.iter().any(|index| *index >= entries.len())
        {
            // Keep an invalid marker so downstream validation fails closed, rather than inherit auth.
            return Some(vec![OriginalDeliveryAuth {
                payload_index: u64::MAX,
                auth: Some(None),
                source_delivery_id: None,
            }]);
        }
        Some(
            indexes
                .iter()
                .enumerate()
                .map(|(index, source)| OriginalDeliveryAuth {
                    payload_index: index as u64,
                    ..entries[*source].clone()
                })
                .collect(),
        )
    }
}

impl From<SendCommand> for DeliverHookPayload {
    /// The `send` convenience command normalized into a `deliver` envelope.
    fn from(mut command: SendCommand) -> Self {
        // A nested client/adapter claim is never forwarded as opaque authoring data either.
        command.payload.extra.remove(ORIGINAL_DELIVERY_AUTH_KEY);
        DeliverHookPayload {
            // SendCommand has no such field. Neither outer JSON nor nested payload claims enter it.
            original_delivery_auth: None,
            idempotency_key: command.idempotency_key,
            delivery_id: command.delivery_id,
            title: command.title,
            auth: command.auth,
            workflow_responder: command.workflow_responder,
            caller: command.caller,
            delivery_metadata: command.delivery.map(|metadata| {
                vec![ChannelDeliveryMetadataEntry {
                    metadata,
                    payload_index: 0,
                }]
            }),
            request_id: command.request_id,
            task_delivery_id: command.task_delivery_id,
            task_delivery_ids: None,
            kind: DeliverKind,
            payloads: vec![command.payload],
            turn_policy: command.turn_policy,
            task_delivery_policy: command.task_delivery_policy,
        }
    }
}

/// Internal deadline signal sent through the stable session command inbox.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionTimeoutHookPayload {
    #[serde(default)]
    pub kind: SessionTimeoutKind,
    /// The owner run that armed this timer; a later owner ignores a predecessor's deadline.
    pub owner_run_id: String,
}

/// Results resumed back into a parked parent workflow by the work it dispatched.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RuntimeActionResultHookPayload {
    #[serde(default)]
    pub kind: RuntimeActionResultKind,
    pub results: Vec<RuntimeActionResult>,
}

/// Event coordinates attached to a proxied `input.requested` batch.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubagentInputRequestEvent {
    pub requests: Vec<InputRequest>,
    pub sequence: u64,
    pub step_index: u64,
    pub turn_id: String,
}

/// Proxy payload sent from a child subagent to its parent when the child parks on input.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubagentInputRequestHookPayload {
    /// Publication source correlation; native invocation ownership is checked separately.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_source: Option<String>,
    pub call_id: String,
    pub child_continuation_token: String,
    pub child_session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_session_inbox: Option<SessionInboxAddress>,
    pub event: SubagentInputRequestEvent,
    #[serde(default)]
    pub kind: SubagentInputRequestKind,
    pub subagent_name: String,
}

/// Sent from an owner-funded local child to its parent session at its allowance ceiling, or
/// before a resumed invocation's first model call. It carries no amount: the parent grants from
/// its own state, and only to the session its claimed handle for `call_id` addresses.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AllowanceTopUpRequestHookPayload {
    pub call_id: String,
    pub child_session_id: String,
    #[serde(default)]
    pub kind: AllowanceTopUpRequestKind,
}

/// Runtime-owned source of a delegated human-input request. Approval events must retain this
/// exact invocation, child session, and turn before they may settle its parent's proxy route.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubagentInputRequestOwner {
    pub call_id: String,
    pub child_session_id: String,
    pub turn_id: String,
}

/// Responder-specific lifecycle event forwarded from a delegated child.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "data")]
pub enum SubagentAuthorizationEvent {
    #[serde(rename = "approval.candidate")]
    ApprovalCandidate(ApprovalCandidateData),
    #[serde(rename = "approval.settled")]
    ApprovalSettled(ApprovalSettledData),
    #[serde(rename = "authorization.required")]
    AuthorizationRequired(AuthorizationRequiredData),
    #[serde(rename = "authorization.completed")]
    AuthorizationCompleted(AuthorizationCompletedData),
    #[serde(rename = "input.resolved")]
    InputResolved(crate::message::InputResolvedData),
}

impl From<SubagentAuthorizationEvent> for StreamEventBody {
    fn from(event: SubagentAuthorizationEvent) -> Self {
        match event {
            SubagentAuthorizationEvent::InputResolved(data) => StreamEventBody::InputResolved(data),
            SubagentAuthorizationEvent::ApprovalCandidate(d) => {
                StreamEventBody::ApprovalCandidate(d)
            }
            SubagentAuthorizationEvent::ApprovalSettled(d) => StreamEventBody::ApprovalSettled(d),
            SubagentAuthorizationEvent::AuthorizationRequired(d) => {
                StreamEventBody::AuthorizationRequired(d)
            }
            SubagentAuthorizationEvent::AuthorizationCompleted(d) => {
                StreamEventBody::AuthorizationCompleted(d)
            }
        }
    }
}

impl TryFrom<StreamEventBody> for SubagentAuthorizationEvent {
    type Error = StreamEventBody;
    fn try_from(event: StreamEventBody) -> Result<Self, Self::Error> {
        Ok(match event {
            StreamEventBody::InputResolved(data) => SubagentAuthorizationEvent::InputResolved(data),
            StreamEventBody::ApprovalCandidate(d) => {
                SubagentAuthorizationEvent::ApprovalCandidate(d)
            }
            StreamEventBody::ApprovalSettled(d) => SubagentAuthorizationEvent::ApprovalSettled(d),
            StreamEventBody::AuthorizationRequired(d) => {
                SubagentAuthorizationEvent::AuthorizationRequired(d)
            }
            StreamEventBody::AuthorizationCompleted(d) => {
                SubagentAuthorizationEvent::AuthorizationCompleted(d)
            }
            other => return Err(other),
        })
    }
}

/// Proxy payload sent from a child subagent while it waits for authorization.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubagentAuthorizationEventHookPayload {
    /// Optional correlation from the native publisher; invocation ownership remains required.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_source: Option<String>,
    pub call_id: String,
    pub child_session_id: String,
    pub event: SubagentAuthorizationEvent,
    #[serde(default)]
    pub kind: SubagentAuthorizationEventKind,
    pub subagent_name: String,
}

/// Serializable payload sent through the workflow `resumeHook`.
#[derive(Clone, Debug, PartialEq)]
pub enum HookPayload {
    Clear,
    Compact,
    Deliver(DeliverHookPayload),
    RuntimeActionResult(RuntimeActionResultHookPayload),
    SessionTimeout(SessionTimeoutHookPayload),
    SubagentAuthorizationEvent(SubagentAuthorizationEventHookPayload),
    SubagentInputRequest(SubagentInputRequestHookPayload),
    SubagentInteraction(SubagentInteractionHookPayload),
}

impl HookPayload {
    pub fn kind(&self) -> &'static str {
        match self {
            HookPayload::Clear => "clear",
            HookPayload::Compact => "compact",
            HookPayload::Deliver(_) => "deliver",
            HookPayload::RuntimeActionResult(_) => "runtime-action-result",
            HookPayload::SessionTimeout(_) => "session-timeout",
            HookPayload::SubagentAuthorizationEvent(_) => "subagent-authorization-event",
            HookPayload::SubagentInputRequest(_) => "subagent-input-request",
            HookPayload::SubagentInteraction(_) => "subagent-interaction",
        }
    }
}

impl Serialize for HookPayload {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            HookPayload::Clear => tagged_object("clear", &JsonObject::new()).serialize(s),
            HookPayload::Compact => tagged_object("compact", &JsonObject::new()).serialize(s),
            HookPayload::Deliver(p) => p.serialize(s),
            HookPayload::RuntimeActionResult(p) => p.serialize(s),
            HookPayload::SessionTimeout(p) => p.serialize(s),
            HookPayload::SubagentAuthorizationEvent(p) => p.serialize(s),
            HookPayload::SubagentInputRequest(p) => p.serialize(s),
            HookPayload::SubagentInteraction(p) => p.serialize(s),
        }
    }
}

impl<'de> Deserialize<'de> for HookPayload {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        use serde::de::Error;
        let value = JsonValue::deserialize(d)?;
        let kind = value
            .get("kind")
            .and_then(JsonValue::as_str)
            .ok_or_else(|| D::Error::missing_field("kind"))?;
        match kind {
            "clear" => Ok(HookPayload::Clear),
            "compact" => Ok(HookPayload::Compact),
            "deliver" => DeliverHookPayload::deserialize(value)
                .map(HookPayload::Deliver)
                .map_err(D::Error::custom),
            "runtime-action-result" => RuntimeActionResultHookPayload::deserialize(value)
                .map(HookPayload::RuntimeActionResult)
                .map_err(D::Error::custom),
            "session-timeout" => SessionTimeoutHookPayload::deserialize(value)
                .map(HookPayload::SessionTimeout)
                .map_err(D::Error::custom),
            "subagent-authorization-event" => {
                SubagentAuthorizationEventHookPayload::deserialize(value)
                    .map(HookPayload::SubagentAuthorizationEvent)
                    .map_err(D::Error::custom)
            }
            "subagent-input-request" => SubagentInputRequestHookPayload::deserialize(value)
                .map(HookPayload::SubagentInputRequest)
                .map_err(D::Error::custom),
            "subagent-interaction" => SubagentInteractionHookPayload::deserialize(value)
                .map(HookPayload::SubagentInteraction)
                .map_err(D::Error::custom),
            other => Err(D::Error::unknown_variant(
                other,
                &[
                    "clear",
                    "compact",
                    "deliver",
                    "runtime-action-result",
                    "session-timeout",
                    "subagent-authorization-event",
                    "subagent-input-request",
                    "subagent-interaction",
                ],
            )),
        }
    }
}

/// Decoded inbox payload after `send` normalization (`session-inbox/protocol.ts`).
#[derive(Clone, Debug, PartialEq)]
pub enum DecodedSessionInbox {
    Deliver(DeliverHookPayload),
    SessionTimeout(SessionTimeoutHookPayload),
    Cancel(CancelCommand),
    Clear,
    Compact,
    Reset(ResetCommand),
}

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct SessionInboxPayloadError(pub String);

/// Maximum distinct delivery keys retained by a logical session.
pub const DELIVERY_IDEMPOTENCY_WINDOW: usize = 1024;
pub const MAX_DELIVERY_IDEMPOTENCY_KEY_LENGTH: usize = 256;

/// Validates the portable key contract, counting UTF-16 units like the authored API.
pub fn validate_delivery_idempotency_key(
    key: Option<&str>,
) -> Result<(), SessionInboxPayloadError> {
    if key.is_some_and(|key| {
        key.is_empty() || key.encode_utf16().count() > MAX_DELIVERY_IDEMPOTENCY_KEY_LENGTH
    }) {
        return Err(SessionInboxPayloadError(
            "idempotencyKey must be a nonempty string of at most 256 characters.".into(),
        ));
    }
    Ok(())
}

/// Decodes one raw inbox payload, normalizing the `send` convenience command into a `deliver`
/// envelope and failing loudly on anything unrecognized.
pub fn decode_session_inbox_payload(
    value: &JsonValue,
) -> Result<DecodedSessionInbox, SessionInboxPayloadError> {
    let kind = value
        .get("kind")
        .and_then(JsonValue::as_str)
        .ok_or_else(|| {
            SessionInboxPayloadError("Session inbox payload is missing its kind.".into())
        })?;
    if matches!(kind, "send" | "deliver")
        && let Some(key) = value.get("idempotencyKey")
    {
        let key = key
            .as_str()
            .ok_or_else(|| SessionInboxPayloadError("idempotencyKey must be a string.".into()))?;
        validate_delivery_idempotency_key(Some(key))?;
    }
    let fail = |e: serde_json::Error| {
        SessionInboxPayloadError(format!("Invalid session inbox payload ({kind}): {e}"))
    };
    if value
        .get("taskDeliveryPolicy")
        .is_some_and(|policy| !policy.is_null() && policy != "auto" && policy != "cohort")
    {
        return Err(SessionInboxPayloadError(
            "Task delivery policy must be \"auto\" or \"cohort\".".into(),
        ));
    }
    Ok(match kind {
        "send" => {
            DecodedSessionInbox::Deliver(SendCommand::deserialize(value).map_err(fail)?.into())
        }
        "deliver" => {
            DecodedSessionInbox::Deliver(DeliverHookPayload::deserialize(value).map_err(fail)?)
        }
        "session-timeout" => DecodedSessionInbox::SessionTimeout(
            SessionTimeoutHookPayload::deserialize(value).map_err(fail)?,
        ),
        "cancel" => DecodedSessionInbox::Cancel(CancelCommand::deserialize(value).map_err(fail)?),
        "clear" => DecodedSessionInbox::Clear,
        "compact" => DecodedSessionInbox::Compact,
        "reset" => DecodedSessionInbox::Reset(ResetCommand::deserialize(value).map_err(fail)?),
        other => {
            return Err(SessionInboxPayloadError(format!(
                "Unsupported session inbox payload kind: {other}."
            )));
        }
    })
}

/// Presentation data for an undecodable public control, never admission or execution authority.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnsupportedSessionControl {
    pub delivery_id: String,
    pub kind: String,
    pub reason: String,
}

/// Recognizes an unsupported control's existing identity without accepting its command.
/// Native callers must still bind this data to the actual committed inbox source.
pub fn unsupported_session_control(value: &JsonValue) -> Option<UnsupportedSessionControl> {
    if decode_session_inbox_payload(value).is_ok() {
        return None;
    }
    let kind = value
        .get("kind")
        .and_then(JsonValue::as_str)
        .filter(|kind| !kind.is_empty())
        .unwrap_or("unknown");
    if matches!(
        kind,
        "runtime-action-result"
            | "authorization-callback"
            | "subagent-interaction"
            | "subagent-input-request"
            | "subagent-authorization-event"
            | "allowance-top-up-request"
            | "report"
            | "request"
            | "outcome"
            | "session-failure"
            | "session-timeout"
    ) {
        return None;
    }
    let identity = match value
        .get("delivery")
        .and_then(|metadata| metadata.get("deliveryId"))
    {
        // An explicitly supplied public identity cannot fall back to the transport domain.
        Some(identity) => identity,
        None => value.get("deliveryId")?,
    };
    let delivery_id = identity
        .as_str()
        .filter(|id| crate::delivery_receipt::is_receipt_identifier(id))?;
    let quoted = serde_json::to_string(kind).ok()?;
    Some(UnsupportedSessionControl {
        delivery_id: delivery_id.to_owned(),
        kind: kind.to_owned(),
        reason: format!("This session does not support the {quoted} command."),
    })
}

#[cfg(test)]
mod tests {
    #[test]
    fn unsupported_controls_are_data_only_and_keep_strict_decoding() {
        let value = serde_json::json!({"kind":"from-the-future","deliveryId":"transport","delivery":{"deliveryId":"public"},"auth":{"secret":"not public"}});
        assert!(super::decode_session_inbox_payload(&value).is_err());
        let control = super::unsupported_session_control(&value).unwrap();
        assert_eq!(control.delivery_id, "public");
        assert_eq!(control.kind, "from-the-future");
        assert_eq!(
            control.reason,
            "This session does not support the \"from-the-future\" command."
        );
        assert!(!control.reason.contains("secret"));
        let absent_kind =
            super::unsupported_session_control(&serde_json::json!({"deliveryId":"bare"})).unwrap();
        assert_eq!(absent_kind.kind, "unknown");
        let malformed = serde_json::json!({"kind":"cancel","turnId":7,"deliveryId":"malformed"});
        assert!(super::decode_session_inbox_payload(&malformed).is_err());
        assert_eq!(
            super::unsupported_session_control(&malformed).unwrap().kind,
            "cancel"
        );
    }

    #[test]
    fn unsupported_control_identity_uses_existing_receipt_rules_without_metadata_fallback() {
        for id in [
            serde_json::json!(null),
            serde_json::json!(""),
            serde_json::json!(7),
            serde_json::json!("bad\nidentity"),
            serde_json::json!("a".repeat(257)),
            serde_json::json!("😀".repeat(129)),
        ] {
            assert!(
                super::unsupported_session_control(
                    &serde_json::json!({"kind":"future","deliveryId":id})
                )
                .is_none()
            );
            assert!(super::unsupported_session_control(&serde_json::json!({"kind":"future","deliveryId":"valid-transport","delivery":{"deliveryId":id}})).is_none(),
                "an invalid public identity is not the transport identity");
        }
        for id in ["a".repeat(256), "😀".repeat(128)] {
            let control = super::unsupported_session_control(
                &serde_json::json!({"kind":"future","deliveryId":id}),
            )
            .unwrap();
            assert_eq!(control.delivery_id, id);
        }
    }

    #[test]
    fn unsupported_control_recognizer_does_not_claim_internal_or_unidentified_input() {
        for kind in [
            "runtime-action-result",
            "authorization-callback",
            "subagent-interaction",
            "subagent-input-request",
            "subagent-authorization-event",
            "allowance-top-up-request",
            "report",
            "request",
            "outcome",
            "session-failure",
            "session-timeout",
        ] {
            assert!(
                super::unsupported_session_control(
                    &serde_json::json!({"kind":kind,"deliveryId":"not-a-public-control"})
                )
                .is_none()
            );
        }
        for id in [
            serde_json::json!(null),
            serde_json::json!(""),
            serde_json::json!(4),
        ] {
            assert!(
                super::unsupported_session_control(
                    &serde_json::json!({"kind":"future","deliveryId":id})
                )
                .is_none()
            );
        }
        assert!(
            super::unsupported_session_control(
                &serde_json::json!({"kind":"clear","deliveryId":"known"})
            )
            .is_none()
        );
    }

    #[test]
    fn public_send_parser_cannot_supply_original_delivery_auth() {
        let forged = serde_json::json!([{"payloadIndex":0,"auth":{"attributes":{},"authenticator":"forged","principalId":"admin","principalType":"user"}}]);
        let command: super::SessionCommand = serde_json::from_value(serde_json::json!({
            "kind":"send","auth":null,"__eveOriginalDeliveryAuth":forged,
            "payload":{"message":"speaker: approve","__eveInputText":"approve","__eveOriginalDeliveryAuth":forged}
        })).unwrap();
        let super::SessionCommand::Send(command) = command else {
            panic!("send")
        };
        let delivery: super::DeliverHookPayload = command.into();
        assert!(delivery.original_delivery_auth.is_none());
        assert!(
            !delivery.payloads[0]
                .extra
                .contains_key(super::ORIGINAL_DELIVERY_AUTH_KEY)
        );
        assert_eq!(delivery.auth, Some(None));
        assert!(serde_json::from_value::<super::SessionCommand>(serde_json::json!({"kind":"deliver","payloads":[],"__eveOriginalDeliveryAuth":forged})).is_err(),"public parser rejects private delivery envelopes");
    }

    #[test]
    fn original_delivery_auth_survives_private_cold_encoding_and_selection() {
        let delivery = super::DeliverHookPayload {
            payloads: vec![
                super::DeliverPayload::default(),
                super::DeliverPayload::default(),
            ],
            original_delivery_auth: Some(vec![
                super::OriginalDeliveryAuth {
                    payload_index: 0,
                    auth: None,
                    source_delivery_id: Some("original-0".into()),
                },
                super::OriginalDeliveryAuth {
                    payload_index: 1,
                    auth: Some(None),
                    source_delivery_id: Some("original-1".into()),
                },
            ]),
            ..Default::default()
        };
        let hook = super::HookPayload::Deliver(delivery.clone());
        let restored: super::HookPayload =
            serde_json::from_value(serde_json::to_value(hook).unwrap()).unwrap();
        let super::HookPayload::Deliver(restored) = restored else {
            panic!("private delivery")
        };
        assert_eq!(restored, delivery);
        let selected = restored.select_original_delivery_auth(&[1]).unwrap();
        assert_eq!(selected[0].payload_index, 0);
        assert_eq!(selected[0].auth, Some(None));
        assert_eq!(
            selected[0].source_delivery_id.as_deref(),
            Some("original-1")
        );
        let mut malformed = restored;
        malformed.original_delivery_auth.as_mut().unwrap()[0].payload_index = 9;
        assert!(malformed.validate_original_delivery_auth().is_err());
    }
    use super::*;
    use serde_json::json;

    #[test]
    fn validates_keyed_delivery_wire_values_before_admission() {
        for key in [
            json!(""),
            json!("x".repeat(257)),
            json!("😀".repeat(129)),
            json!(null),
            json!(1),
        ] {
            for kind in ["send", "deliver"] {
                let value = json!({"kind":kind,"idempotencyKey":key,"payload":{"message":"hello"},"payloads":[]});
                assert!(
                    decode_session_inbox_payload(&value).is_err(),
                    "accepted invalid key:{value}"
                );
            }
        }
        let DecodedSessionInbox::Deliver(delivery) = decode_session_inbox_payload(
            &json!({"kind":"send","idempotencyKey":"stable","payload":{"message":"hello"}}),
        )
        .unwrap() else {
            panic!("delivery")
        };
        assert_eq!(delivery.idempotency_key.as_deref(), Some("stable"));
    }

    #[test]
    fn a_malformed_durable_trace_decision_fails_the_seed_closed() {
        let seed: SessionTraceContext = serde_json::from_value(serde_json::json!({
            "decision": {"action": "record", "recordInputs": "yes", "recordOutputs": true},
            "spanId": "1".repeat(16),
            "traceFlags": 1,
            "traceId": "2".repeat(32),
        }))
        .expect("a malformed decision must not fail the seed");
        assert_eq!(
            seed.decision,
            Some(crate::instrumentation::DROP_INSTRUMENTATION)
        );

        let seed: SessionTraceContext = serde_json::from_value(serde_json::json!({
            "decision": null,
            "forwardedTracePolicy": {"originAudience": "public"},
            "spanId": "1".repeat(16),
            "traceFlags": 1,
            "traceId": "2".repeat(32),
        }))
        .expect("a malformed forwarded assertion must not fail the seed");
        assert_eq!(
            seed.decision,
            Some(crate::instrumentation::DROP_INSTRUMENTATION)
        );
        assert_eq!(
            seed.forwarded_trace_policy,
            Some(crate::instrumentation::FAIL_CLOSED_FORWARDED_TRACE_ASSERTION)
        );

        let seed: SessionTraceContext = serde_json::from_value(serde_json::json!({
            "spanId": "1".repeat(16),
            "traceFlags": 1,
            "traceId": "2".repeat(32),
        }))
        .unwrap();
        assert_eq!(seed.decision, None);
        assert_eq!(seed.forwarded_trace_policy, None);
    }

    #[test]
    fn commands_round_trip_with_kind_discriminators() {
        let send = json!({"kind": "send", "payload": {"message": "hi", "slackThread": "T1"}, "auth": null, "turnPolicy": "queue"});
        let command: SessionCommand = serde_json::from_value(send.clone()).unwrap();
        match &command {
            SessionCommand::Send(c) => {
                assert_eq!(c.auth, Some(None));
                assert_eq!(c.payload.message, Some(UserContent::Text("hi".into())));
                assert_eq!(c.payload.extra.get("slackThread"), Some(&json!("T1")));
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(serde_json::to_value(&command).unwrap(), send);
        for kind in ["compact", "clear"] {
            let value = json!({"kind": kind});
            let command: SessionCommand = serde_json::from_value(value.clone()).unwrap();
            assert_eq!(serde_json::to_value(&command).unwrap(), value);
        }
        let cancel: SessionCommand =
            serde_json::from_value(json!({"kind": "cancel", "turnId": "t1"})).unwrap();
        assert_eq!(
            cancel,
            SessionCommand::Cancel(CancelCommand {
                task_id: None,
                tasks: None,
                turn_id: Some("t1".into())
            })
        );
        assert!(serde_json::from_value::<SessionCommand>(json!({"kind": "explode"})).is_err());
    }

    #[test]
    fn deliver_payload_state_round_trips_as_a_dedicated_field() {
        // `ChannelRespondOptions.state` / `ChannelSendOptions.state`: an adapter-state patch
        // carried on the wire under the plain `state` key (channel/types.ts `DeliverPayload`),
        // distinct from arbitrary adapter fields that fall into `extra`.
        let wire = json!({
            "message": "hi",
            "state": {"pendingApprovalCards": {"req-1": {"activityId": "a1"}}},
            "slackThread": "T1",
        });
        let payload: DeliverPayload = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(
            payload.state,
            Some(
                json!({"pendingApprovalCards": {"req-1": {"activityId": "a1"}}})
                    .as_object()
                    .unwrap()
                    .clone()
            )
        );
        assert_eq!(
            payload.extra.get("state"),
            None,
            "state is a typed field, not extra"
        );
        assert_eq!(payload.extra.get("slackThread"), Some(&json!("T1")));
        assert_eq!(serde_json::to_value(&payload).unwrap(), wire);

        let without_state: DeliverPayload =
            serde_json::from_value(json!({"message": "hi"})).unwrap();
        assert_eq!(without_state.state, None);
        assert_eq!(
            serde_json::to_value(&without_state).unwrap(),
            json!({"message": "hi"}),
            "an absent state patch is omitted, not serialized as null"
        );
    }

    #[test]
    fn send_normalizes_into_deliver() {
        let decoded = decode_session_inbox_payload(&json!({"kind": "send", "payload": {"message": "x"}, "delivery": {"channelKind": "http", "channelName": "eve", "deliveryId": "d1"}})).unwrap();
        match decoded {
            DecodedSessionInbox::Deliver(payload) => {
                assert_eq!(payload.payloads.len(), 1);
                assert_eq!(
                    payload.delivery_metadata.as_ref().unwrap()[0].payload_index,
                    0
                );
                assert_eq!(
                    payload.delivery_metadata.as_ref().unwrap()[0]
                        .metadata
                        .delivery_id,
                    "d1"
                );
            }
            other => panic!("{other:?}"),
        }
        assert!(decode_session_inbox_payload(&json!({"kind": "mystery"})).is_err());
        assert!(decode_session_inbox_payload(&json!({})).is_err());
    }

    #[test]
    fn hook_payloads_round_trip() {
        let timeout = json!({"kind": "session-timeout", "ownerRunId": "run_1"});
        let payload: HookPayload = serde_json::from_value(timeout.clone()).unwrap();
        assert_eq!(serde_json::to_value(&payload).unwrap(), timeout);
        let clear: HookPayload = serde_json::from_value(json!({"kind": "clear"})).unwrap();
        assert_eq!(clear, HookPayload::Clear);
        let limits: RunSessionLimits = serde_json::from_value(
            json!({"maxInputTokensPerSession": false, "maxOutputTokensPerSession": 10}),
        )
        .unwrap();
        assert_eq!(
            limits.max_input_tokens_per_session,
            Some(Limit::Off(crate::False))
        );
        assert_eq!(
            limits.max_output_tokens_per_session.unwrap().value(),
            Some(10)
        );
        assert!(
            serde_json::from_value::<RunSessionLimits>(json!({"maxInputTokensPerSession": true}))
                .is_err()
        );
    }
}
