//! The Slack channel factory and its authoring surface
//! (`public/channels/slack/slackChannel.ts`).
//!
//! [`slack_channel`] wires up the webhook route, mention dispatch, interaction handling, and a
//! baseline set of typing / error / connection-auth event handlers. Defaults apply per field: set
//! [`SlackChannelConfig::on_app_mention`] to fully replace the default mention pipeline (auth
//! derivation plus the `"Thinking..."` typing indicator), or one [`SlackChannelEvents`] handler to
//! replace only that event. When [`SlackChannelConfig::on_event`] is authored it becomes the
//! fallback ahead of unsupplied mention and DM defaults; otherwise unsupplied fields keep their
//! defaults.

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_channel::adapter_context::SharedAdapterState;
use adam_channel::channel_operations::{ChannelFrom, ChannelResolveSession};
use adam_channel::compiled_channel::Channel;
use adam_channel::define_channel::ChannelContext;
use adam_channel::session::Session;
use adam_channel::upload_policy::UploadPolicyInput;
use adam_definitions::context::SessionContext;
use adam_protocol::{
    ActionPartialData, ActionResultData, ActionsRequestedData, ApprovalCandidateData,
    ApprovalSettledData, AuthorizationCompletedData, AuthorizationRequiredData, ChannelAudience,
    InputRequest, InputRequestedData, InputResponse, JsonObject, JsonValue, MessageAppendedData,
    MessageCompletedData, ReasoningAppendedData, ReasoningCompletedData, SessionAuthContext,
    SessionFailedData, SessionWaitingData, TurnCancelledData, TurnCompletedData, TurnFailedData,
    TurnPolicy, TurnStartedData, UserContent,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::api::{SlackBotToken, SlackHandle, SlackThread, SlackTransport, SlackWorkspaceHandle};
use crate::card::CardElement;
use crate::clock::SharedClock;
use crate::inbound::{SlackEventEnvelope, SlackMessage};
use crate::session_operations::SlackSessionOperations;
use crate::thread::LoadThreadContextMessagesOptions;
use crate::verify::SlackWebhookVerifierFn;
use crate::{BoxError, BoxFuture};

#[path = "native_delivery.rs"]
mod native_delivery;

/// Concrete return type of [`slack_channel`].
pub type SlackChannel = Channel;

/// Workflow run title used for turns that originate in a DM or private channel, so a private
/// conversation's text never leaks into a run listing.
pub const PRIVATE_SLACK_RUN_TITLE: &str = "Private message";

// ---------------------------------------------------------------------------------------------
// Durable state
// ---------------------------------------------------------------------------------------------

/// A pending, unanswered interactive HITL card.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SlackPendingApprovalCard {
    /// Channel containing the approval card; differs from the session channel for DM delivery.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_channel_id: Option<String>,
    /// The blocks the card was posted with, replayed on the answered-card update.
    pub message_blocks: Vec<JsonValue>,
    /// Slack message ts of the card.
    pub message_ts: String,
}

/// JSON-serializable per-session state, stored verbatim across workflow step boundaries.
///
/// Keys stay camelCase exactly as eve serializes them so durable state written by an eve
/// deployment rehydrates unchanged.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct SlackChannelState {
    /// Audience classification captured before the session is dispatched.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub audience: Option<ChannelAudience>,
    /// Slack channel id seeded by the inbound mention.
    pub channel_id: Option<String>,
    /// Slack thread root ts.
    pub thread_ts: Option<String>,
    /// Slack team id, when the inbound event carried one.
    pub team_id: Option<String>,
    /// Slack message ts that triggered the active turn.
    pub triggering_message_ts: Option<String>,
    /// Slack workspace whose app installation supplies this session's credentials.
    pub installation_team_id: Option<String>,
    /// Slack user id of the actor that triggered the current session/turn.
    ///
    /// Captured on every inbound mention so default handlers (for example
    /// `authorization.required`) can target ephemeral feedback at the right user without
    /// re-parsing the mention payload.
    pub triggering_user_id: Option<String>,
    /// Buffered text from a `message.completed` event whose finish reason was `tool-calls`.
    ///
    /// The default `actions.requested` handler uses its first non-empty line as the next typing
    /// indicator, surfacing the model's pre-tool narration instead of the action label. Cleared at
    /// `turn.started` and after use.
    pub pending_tool_call_message: Option<String>,
    /// When the default `reasoning.appended` handler last pushed a typing indicator.
    pub last_reasoning_typing_at_ms: Option<i64>,
    /// The typing indicator that handler last pushed.
    pub last_reasoning_typing_status: Option<String>,
    /// Connection name to Slack message ts. Each entry is the public link-free status post created
    /// by the default `authorization.required` handler; the matching `authorization.completed`
    /// handler edits it in place to surface the resolution outcome.
    ///
    /// Never `skip_serializing_if`-omitted: eve's raw state object always carries this key (empty
    /// object when there is nothing pending), and `update_slack_state`'s merge loop only inserts
    /// keys present in a mutation's serialized output, so an omitted-when-empty map would leave a
    /// stale non-empty value sitting in raw adapter state after the last entry is removed.
    pub pending_auth_message_ts: BTreeMap<String, String>,
    /// Pending interactive cards, keyed by input-request id. See
    /// [`Self::pending_auth_message_ts`] for why this is never `skip_serializing_if`-omitted.
    pub pending_approval_cards: BTreeMap<String, SlackPendingApprovalCard>,
    /// Admitted principal to verified Slack recipient, retained across later speakers in this thread.
    pub slack_users_by_principal: BTreeMap<String, String>,
    /// A failed final reply is reported once to the model on the next message delivery.
    pub undelivered_reply_error_id: Option<String>,
}

impl SlackChannelState {
    /// The literal eve seeds `defineChannel({ state })` with. Every nullable scalar is present and
    /// `null`, and every map is present and empty, so an eve-written snapshot and an adam-written
    /// one have the same key set.
    pub fn initial_state() -> JsonObject {
        serde_json::from_value(serde_json::json!({
            "channelId": JsonValue::Null,
            "threadTs": JsonValue::Null,
            "teamId": JsonValue::Null,
            "installationTeamId": JsonValue::Null,
            "triggeringUserId": JsonValue::Null,
            "triggeringMessageTs": JsonValue::Null,
            "pendingToolCallMessage": JsonValue::Null,
            "lastReasoningTypingAtMs": JsonValue::Null,
            "lastReasoningTypingStatus": JsonValue::Null,
            "pendingAuthMessageTs": {},
            "pendingApprovalCards": {},
            "slackUsersByPrincipal": {},
            "undeliveredReplyErrorId": JsonValue::Null,
        }))
        .expect("literal state object")
    }

    /// Reads the typed state out of a raw adapter-state snapshot, tolerating unknown keys.
    pub fn from_json_object(state: &JsonObject) -> Self {
        serde_json::from_value(JsonValue::Object(state.clone())).unwrap_or_default()
    }

    /// Serializes the typed state back into a raw adapter-state snapshot.
    pub fn to_json_object(&self) -> JsonObject {
        match serde_json::to_value(self) {
            Ok(JsonValue::Object(object)) => object,
            _ => JsonObject::new(),
        }
    }
}

/// Reads the typed Slack state out of live adapter state.
pub fn read_slack_state(state: &SharedAdapterState) -> SlackChannelState {
    SlackChannelState::from_json_object(&state.lock())
}

/// Read-modify-writes the live adapter state, leaving keys the typed shape does not know about
/// untouched.
pub fn update_slack_state(state: &SharedAdapterState, mutate: impl FnOnce(&mut SlackChannelState)) {
    let mut guard = state.lock();
    let mut typed = SlackChannelState::from_json_object(&guard);
    mutate(&mut typed);
    for (key, value) in typed.to_json_object() {
        guard.insert(key, value);
    }
}

/// Per-session metadata attached to tracing spans, projected by the channel's `metadata(state)`
/// hook. Fields mirror the inbound mention and are `null` until an inbound event seeds them.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SlackInstrumentationMetadata {
    /// Slack channel id.
    pub channel_id: Option<String>,
    /// Slack team id.
    pub team_id: Option<String>,
    /// Slack thread root ts.
    pub thread_ts: Option<String>,
    /// Slack user id that triggered the active turn.
    pub triggering_user_id: Option<String>,
}

// ---------------------------------------------------------------------------------------------
// Credentials, targets and contexts
// ---------------------------------------------------------------------------------------------

/// Slack channel credentials: outbound bot token plus inbound webhook verification. Any field may
/// be omitted to fall back to its environment-variable / signing-secret default.
#[derive(Clone, Default)]
pub struct SlackChannelCredentials {
    /// Bot token for all outbound Slack Web API calls. Providers receive the app installation
    /// workspace id when Slack supplies one. Falls back to `SLACK_BOT_TOKEN` when omitted.
    pub bot_token: Option<SlackBotToken>,
    /// Signing secret used to HMAC-verify inbound webhook requests. Falls back to
    /// `SLACK_SIGNING_SECRET` when neither this nor [`Self::webhook_verifier`] is supplied.
    /// A plain string converts with `.into()`; a resolver is called on every inbound request, so
    /// a rotated secret applies without a restart.
    pub signing_secret: Option<crate::verify::SlackSigningSecret>,
    /// Custom inbound webhook verifier. When supplied, adam skips the `SLACK_SIGNING_SECRET`
    /// fallback and delegates to it. Typically set by integrations that authenticate webhooks
    /// out-of-band.
    pub webhook_verifier: Option<SlackWebhookVerifierFn>,
}

impl std::fmt::Debug for SlackChannelCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SlackChannelCredentials")
            .field("botToken", &self.bot_token.is_some())
            .field("signingSecret", &self.signing_secret.is_some())
            .field("webhookVerifier", &self.webhook_verifier.is_some())
            .finish()
    }
}

/// Pre-agent post issued by `slack_channel().receive` when the caller provides
/// [`SlackReceiveTarget::initial_message`]. Mirrors `ctx.thread.post`'s card variant.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SlackInitialMessage {
    /// The card posted as the thread root.
    pub card: CardElement,
    /// Overrides the text extracted from the card's children.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fallback_text: Option<String>,
}

/// Target accepted by `ctx.to(slack, target)` from route and schedule handlers.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SlackReceiveTarget {
    /// Slack channel id. Required — `receive` rejects an empty one with eve's message rather than
    /// a deserialization error, so a caller that omits it gets the same guidance eve gives.
    #[serde(default)]
    pub channel_id: String,
    /// Existing thread root. Mutually exclusive with [`Self::initial_message`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_ts: Option<String>,
    /// Audience for proactive receives. Omit to leave `unknown`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audience: Option<ChannelAudience>,
    /// Slack workspace whose app installation supplies credentials for this send.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub installation_team_id: Option<String>,
    /// Message posted into the Slack channel before the agent runs. The post becomes the thread
    /// root and the first turn is threaded under it, giving cross-channel handoffs a visible
    /// context anchor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_message: Option<SlackInitialMessage>,
}

/// Slack thread identity used by workspace-scoped inbound helpers.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SlackSessionTarget {
    /// Slack channel id.
    pub channel_id: String,
    /// Slack thread root ts.
    pub thread_ts: String,
}

/// Base Slack context for inbound webhook handlers. These hooks run before the runtime hydrates
/// session state, so `state` is absent here.
#[derive(Clone, Debug)]
pub struct SlackContext {
    /// Thread-scoped operations.
    pub thread: SlackThread,
    /// Slack identity plus the raw-API escape hatch.
    pub slack: SlackHandle,
}

/// Channel-owned Slack context returned by the definition's `context()` factory, handed to
/// `deliver` and to every event handler as [`SlackEventContext`].
#[derive(Clone, Debug)]
pub struct SlackChannelContext {
    /// Thread-scoped operations.
    pub thread: SlackThread,
    /// Slack identity plus the raw-API escape hatch.
    pub slack: SlackHandle,
    /// Live adapter state.
    pub state: SharedAdapterState,
}

impl SlackChannelContext {
    /// Typed snapshot of the current adapter state (eve's `channel.state`).
    pub fn state(&self) -> SlackChannelState {
        read_slack_state(&self.state)
    }

    /// Read-modify-write the current adapter state.
    pub fn update_state(&self, mutate: impl FnOnce(&mut SlackChannelState)) {
        update_slack_state(&self.state, mutate);
    }
}

/// Slack context handed to `events[type]` handlers: [`SlackChannelContext`] plus continuation
/// routing and the live session handle.
pub type SlackEventContext = ChannelContext<SlackChannelContext>;

/// Delivery surface handed to `authorization.required` overrides.
///
/// The connection challenge is a credential: anyone who completes the sign-in binds their identity
/// to this session's connection. So the only delivery capabilities here are private ones — an
/// ephemeral reply in the thread or a direct message. There is deliberately no public `post`, no
/// raw `slack.request` escape hatch, and no full thread handle. An override can change the words,
/// not the audience.
#[derive(Clone, Debug)]
pub struct SlackAuthorizationEventContext {
    thread: SlackThread,
    /// Hydrated per-session state; resolve the event principal in `slack_users_by_principal`.
    pub state: SlackChannelState,
}

impl SlackAuthorizationEventContext {
    /// Ephemeral message in the current thread, visible only to `user_id`.
    pub async fn post_ephemeral(
        &self,
        user_id: &str,
        message: impl Into<crate::api::SlackPostInput>,
    ) -> Result<crate::api::SlackPostedMessage, BoxError> {
        self.thread.post_ephemeral(user_id, message).await
    }

    /// Direct message to `user_id`'s IM conversation with the bot (requires the `im:write` scope).
    pub async fn post_direct_message(
        &self,
        user_id: &str,
        message: impl Into<crate::api::SlackPostInput>,
    ) -> Result<crate::api::SlackPostedMessage, BoxError> {
        self.thread.post_direct_message(user_id, message).await
    }
}

/// Message-scoped context handed to `on_message`, `on_app_mention` and `on_direct_message`.
#[derive(Clone)]
pub struct SlackInboundMessageContext {
    /// Thread-scoped operations.
    pub thread: SlackThread,
    /// Slack identity plus the raw-API escape hatch.
    pub slack: SlackHandle,
    /// Current-owner session operations bound to this thread.
    pub operations: SlackSessionOperations,
    is_bot_mentioned: bool,
    is_dm_or_private_channel: Arc<dyn Fn() -> BoxFuture<'static, bool> + Send + Sync>,
}

impl std::fmt::Debug for SlackInboundMessageContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SlackInboundMessageContext")
            .field("slack", &self.slack)
            .field("isBotMentioned", &self.is_bot_mentioned)
            .finish_non_exhaustive()
    }
}

impl SlackInboundMessageContext {
    /// Whether the inbound message belongs to a DM, group DM or private channel. Unknown
    /// conversation types fail closed and return `true`.
    pub async fn is_dm_or_private_channel(&self) -> bool {
        (self.is_dm_or_private_channel)().await
    }

    /// Whether this message belongs to a thread with an active adam session.
    pub async fn is_subscribed(&self) -> Result<bool, BoxError> {
        Ok(self.operations.resolve_session().await?.is_some())
    }

    /// Whether the inbound event explicitly mentions this bot.
    pub fn is_bot_mentioned(&self) -> bool {
        self.is_bot_mentioned
    }
}

/// Interaction-scoped context handed to `slack_channel({ on_interaction })`.
#[derive(Clone)]
pub struct SlackInteractionContext {
    /// Thread-scoped operations.
    pub thread: SlackThread,
    /// Slack identity plus the raw-API escape hatch.
    pub slack: SlackHandle,
    /// Current-owner session operations bound to the interaction's thread.
    pub operations: SlackSessionOperations,
}

/// Workspace-scoped context handed to `slack_channel({ on_shortcut })`.
#[derive(Clone, Debug)]
pub struct SlackShortcutContext {
    /// Slack workspace identity and the raw Web API escape hatch.
    pub slack: SlackWorkspaceHandle,
}

/// Workspace-scoped context handed to `slack_channel({ on_slash_command })`.
#[derive(Clone, Debug)]
pub struct SlackSlashCommandContext {
    /// Slack workspace identity and the raw Web API escape hatch.
    pub slack: SlackWorkspaceHandle,
}

/// Context handed to `slack_channel({ on_input_response })` before adam resumes HITL.
#[derive(Clone, Debug)]
pub struct SlackInputResponseContext {
    /// Auth derived from the Slack user who submitted the signed interaction.
    pub default_auth: SessionAuthContext,
    /// Thread-scoped operations.
    pub thread: SlackThread,
    /// Slack identity plus the raw-API escape hatch.
    pub slack: SlackHandle,
}

// ---------------------------------------------------------------------------------------------
// Interactivity payload shapes
// ---------------------------------------------------------------------------------------------

/// Slack actor on an interactive payload, mirroring `body.user`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SlackInteractionUser {
    /// Slack user id.
    pub id: String,
    /// Modern canonical display handle.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub username: Option<String>,
    /// Legacy display handle, kept for older workspaces.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

impl SlackInteractionUser {
    /// `user.username ?? user.name`, the display handle eve threads into auth derivation.
    pub fn display_name(&self) -> Option<String> {
        self.username.clone().or_else(|| self.name.clone())
    }
}

/// One clicked component on a `block_actions` payload.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SlackInteractionAction {
    /// `action_id`.
    pub action_id: String,
    /// `value` on button payloads.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
    /// `block_id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub block_id: Option<String>,
    /// `selected_option.value` for radio / select / external-select widgets; `None` for buttons
    /// and multi-select widgets.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selected_option_value: Option<String>,
    /// `ts` of the Slack message hosting the clicked component. Required to update that message in
    /// place through `chat.update`, since `ctx.slack.thread_ts()` resolves to the thread root (not
    /// the clicked message) for components inside thread replies.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_ts: Option<String>,
    /// Display label of the clicked widget: `text.text` for buttons, `selected_option.text.text`
    /// for radio / static selects. Renders the answered card without re-fetching the request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    /// Slack actor who triggered the interaction. Always present, since Slack requires `user` on
    /// every `block_actions` payload.
    pub user: SlackInteractionUser,
}

/// Decoded Slack slash command invocation.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SlackSlashCommand {
    /// Configured command name, including its leading slash.
    pub command: String,
    /// Command arguments.
    pub text: String,
    /// Invoking user.
    pub user: SlackInteractionUser,
    /// Slack team id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub team_id: Option<String>,
    /// Slack channel id.
    pub channel_id: String,
    /// Slack channel name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_name: Option<String>,
    /// Enterprise grid id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enterprise_id: Option<String>,
    /// Whether this is an enterprise-wide install.
    pub is_enterprise_install: bool,
    /// Trigger id usable with `views.open`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger_id: Option<String>,
    /// Slack response URL.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response_url: Option<String>,
}

/// Message selected through a Slack message shortcut.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SlackShortcutMessage {
    /// Message text.
    pub text: String,
    /// Message ts.
    pub ts: String,
    /// Thread root ts, when the message is a reply.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_ts: Option<String>,
    /// Author user id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_id: Option<String>,
}

/// Decoded Slack message shortcut or global shortcut.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum SlackShortcut {
    /// A message shortcut.
    MessageAction {
        /// Configured callback id.
        #[serde(rename = "callbackId")]
        callback_id: String,
        /// Trigger id usable with `views.open`.
        #[serde(rename = "triggerId")]
        trigger_id: String,
        /// Invoking user.
        user: SlackInteractionUser,
        /// Slack team id.
        #[serde(rename = "teamId", default, skip_serializing_if = "Option::is_none")]
        team_id: Option<String>,
        /// Slack channel id.
        #[serde(rename = "channelId")]
        channel_id: String,
        /// The selected message.
        message: SlackShortcutMessage,
        /// Slack response URL.
        #[serde(
            rename = "responseUrl",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        response_url: Option<String>,
    },
    /// A global shortcut.
    Shortcut {
        /// Configured callback id.
        #[serde(rename = "callbackId")]
        callback_id: String,
        /// Trigger id usable with `views.open`.
        #[serde(rename = "triggerId")]
        trigger_id: String,
        /// Invoking user.
        user: SlackInteractionUser,
        /// Slack team id.
        #[serde(rename = "teamId", default, skip_serializing_if = "Option::is_none")]
        team_id: Option<String>,
    },
}

impl SlackShortcut {
    /// Slack's own discriminator (`message_action` / `shortcut`).
    pub fn type_name(&self) -> &'static str {
        match self {
            SlackShortcut::MessageAction { .. } => "message_action",
            SlackShortcut::Shortcut { .. } => "shortcut",
        }
    }

    /// Slack team id, when the payload carried one.
    pub fn team_id(&self) -> Option<&str> {
        match self {
            SlackShortcut::MessageAction { team_id, .. }
            | SlackShortcut::Shortcut { team_id, .. } => team_id.as_deref(),
        }
    }
}

/// Decoded adam-owned HITL response submitted through Slack interactivity.
#[derive(Clone, Debug, PartialEq)]
pub enum SlackInputResponseSubmission {
    /// A click on an interactive card.
    BlockActions {
        /// The validated responses this click produced.
        input_responses: Vec<InputResponse>,
        /// Every decoded action on the payload.
        actions: Vec<SlackInteractionAction>,
        /// `ts` of the Slack message hosting the card.
        message_ts: Option<String>,
        /// Slack actor.
        user: SlackInteractionUser,
    },
    /// A freeform-answer modal submission.
    ViewSubmission {
        /// The validated response the submission produced.
        input_responses: Vec<InputResponse>,
        /// `ts` of the Slack message hosting the card that opened the modal.
        message_ts: String,
        /// Slack actor.
        user: SlackInteractionUser,
    },
}

impl SlackInputResponseSubmission {
    /// The validated responses carried by either variant.
    pub fn input_responses(&self) -> &[InputResponse] {
        match self {
            SlackInputResponseSubmission::BlockActions {
                input_responses, ..
            }
            | SlackInputResponseSubmission::ViewSubmission {
                input_responses, ..
            } => input_responses,
        }
    }

    /// The Slack actor carried by either variant.
    pub fn user(&self) -> &SlackInteractionUser {
        match self {
            SlackInputResponseSubmission::BlockActions { user, .. }
            | SlackInputResponseSubmission::ViewSubmission { user, .. } => user,
        }
    }
}

/// Result of a Slack HITL response admission hook. `None` rejects the response and keeps the
/// request pending.
pub type SlackInputResponseResult = Option<SlackInputResponseAdmission>;

/// The accepted arm of [`SlackInputResponseResult`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SlackInputResponseAdmission {
    /// Auth the response resumes the session with.
    pub auth: Option<SessionAuthContext>,
}

/// Result of an `on_app_mention` / `on_direct_message` / `on_message` callback. `None` drops the
/// inbound message.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SlackMentionOutcome {
    /// Session auth for the dispatched turn. `None` dispatches anonymously.
    pub auth: Option<SessionAuthContext>,
    /// Context strings appended as user messages to session history before the delivery message.
    pub context: Vec<String>,
    /// Overrides the workflow run title without changing the message sent to the model.
    pub title: Option<String>,
}

/// `SlackMentionResult` / `SlackInboundResult`: `None` drops the message.
pub type SlackMentionResult = Option<SlackMentionOutcome>;

/// Alias of [`SlackMentionResult`] so DM handlers do not read in terms of "mention".
pub type SlackInboundResult = SlackMentionResult;

/// Where one input request is delivered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SlackApprovalChannel {
    /// The reviewer's IM conversation with the bot.
    DirectMessage,
    /// The session thread.
    Thread,
}

/// Input request passed to a [`SlackApprovalChannelResolver`].
pub type SlackApprovalRequest = InputRequest;

/// Chooses the Slack destination for one input request.
pub type SlackApprovalChannelResolver = Arc<
    dyn Fn(
            SlackApprovalRequest,
            Arc<dyn SessionContext>,
        ) -> BoxFuture<'static, SlackApprovalChannel>
        + Send
        + Sync,
>;

// ---------------------------------------------------------------------------------------------
// Event handlers
// ---------------------------------------------------------------------------------------------

/// One `events[type]` handler: `(data, channel, ctx)`.
pub type SlackEventHandler<T> = Arc<
    dyn Fn(
            T,
            SlackEventContext,
            Arc<dyn SessionContext>,
        ) -> BoxFuture<'static, Result<(), BoxError>>
        + Send
        + Sync,
>;

/// The `session.failed` handler receives only `data` and the channel context.
pub type SlackSessionFailedHandler = Arc<
    dyn Fn(SessionFailedData, SlackEventContext) -> BoxFuture<'static, Result<(), BoxError>>
        + Send
        + Sync,
>;

/// Bound access to adam's standard Slack input delivery.
pub type SlackInputRequestedDefaultDeliver =
    Arc<dyn Fn(InputRequestedData) -> BoxFuture<'static, Result<(), BoxError>> + Send + Sync>;

/// An `input.requested` override. It may pass selected requests to `default_deliver` while
/// rendering the rest itself; the default delivery honours
/// [`SlackChannelConfig::approval_channel`].
pub type SlackInputRequestedHandler = Arc<
    dyn Fn(
            InputRequestedData,
            SlackEventContext,
            Arc<dyn SessionContext>,
            SlackInputRequestedDefaultDeliver,
        ) -> BoxFuture<'static, Result<(), BoxError>>
        + Send
        + Sync,
>;

/// An `authorization.required` override. Unlike every other event handler it receives
/// [`SlackAuthorizationEventContext`] instead of the full [`SlackEventContext`] — see that type
/// for why.
pub type SlackAuthorizationRequiredHandler = Arc<
    dyn Fn(
            AuthorizationRequiredData,
            SlackAuthorizationEventContext,
            Arc<dyn SessionContext>,
        ) -> BoxFuture<'static, Result<(), BoxError>>
        + Send
        + Sync,
>;

macro_rules! slack_channel_events {
    ($( $field:ident : $data:ty ),* $(,)?) => {
        /// Per-event Slack handlers keyed by harness stream-event type, passed to
        /// `slack_channel({ events })`. Each field is optional; supplying one replaces only that
        /// event's built-in default (see [`crate::defaults::default_events`]).
        #[derive(Clone, Default)]
        pub struct SlackChannelEvents {
            $(
                /// Overrides this event's built-in default.
                pub $field: Option<SlackEventHandler<$data>>,
            )*
            /// Overrides the `session.failed` default.
            pub session_failed: Option<SlackSessionFailedHandler>,
            /// Overrides the `session.completed` default.
            pub session_completed: Option<SlackEventHandler<()>>,
            /// Overrides the `input.requested` default.
            pub input_requested: Option<SlackInputRequestedHandler>,
            /// Overrides the `authorization.required` default.
            pub authorization_required: Option<SlackAuthorizationRequiredHandler>,
        }

        /// Full-context variant of [`SlackChannelEvents`] consumed by the channel internals.
        ///
        /// adam's default `authorization.required` handler keeps the full [`SlackEventContext`]
        /// because it owns the public link-free status while user overrides stay private-only;
        /// the factory adapts user overrides into this shape with
        /// [`constrain_authorization_required`].
        #[derive(Clone, Default)]
        pub struct SlackChannelInternalEvents {
            $(
                /// Handler for this event.
                pub $field: Option<SlackEventHandler<$data>>,
            )*
            /// Handler for `session.failed`.
            pub session_failed: Option<SlackSessionFailedHandler>,
            /// Handler for `session.completed`.
            pub session_completed: Option<SlackEventHandler<()>>,
            /// Handler for `input.requested`, already bound to its default deliver.
            pub input_requested: Option<SlackEventHandler<InputRequestedData>>,
            /// Handler for `authorization.required`, with the full channel context.
            pub authorization_required: Option<SlackEventHandler<AuthorizationRequiredData>>,
        }
    };
}

slack_channel_events! {
    approval_candidate: ApprovalCandidateData,
    approval_settled: ApprovalSettledData,
    turn_started: TurnStartedData,
    actions_requested: ActionsRequestedData,
    action_partial: ActionPartialData,
    action_result: ActionResultData,
    message_completed: MessageCompletedData,
    message_appended: MessageAppendedData,
    reasoning_appended: ReasoningAppendedData,
    reasoning_completed: ReasoningCompletedData,
    turn_failed: TurnFailedData,
    turn_completed: TurnCompletedData,
    turn_cancelled: TurnCancelledData,
    session_waiting: SessionWaitingData,
    authorization_completed: AuthorizationCompletedData,
}

/// Adapts a user-supplied `authorization.required` override to the full internal event signature
/// while handing it only the private-delivery surface ([`SlackAuthorizationEventContext`]).
///
/// Override code never receives `thread.post` or the raw `slack.request` escape hatch, so the
/// challenge it renders cannot be addressed to the shared thread.
pub fn constrain_authorization_required(
    handler: SlackAuthorizationRequiredHandler,
) -> SlackEventHandler<AuthorizationRequiredData> {
    Arc::new(move |data, channel, ctx| {
        let constrained = SlackAuthorizationEventContext {
            thread: channel.channel.thread.clone(),
            state: channel.channel.state(),
        };
        handler(data, constrained, ctx)
    })
}

// ---------------------------------------------------------------------------------------------
// Imperative surfaces handed to authored hooks
// ---------------------------------------------------------------------------------------------

/// Options for one turn requested by a generic Slack event handler.
#[derive(Clone, Debug, Default)]
pub struct SlackEventSendOptions {
    /// Prior plain user/assistant conversation, validated before receiver effects.
    pub history: Option<Vec<adam_protocol::SessionHistoryMessage>>,
    /// Durable caller context inserted before this delivery message.
    pub context: Option<Vec<String>>,
    /// Stable send key, remembered within the destination Session's recent-key window.
    pub idempotency_key: Option<String>,
    /// Session auth for the dispatched turn.
    pub auth: Option<SessionAuthContext>,
    /// Proactive target.
    pub target: SlackReceiveTarget,
    /// Overrides the workflow run title without changing the message sent to the model.
    pub title: Option<String>,
    /// Updates the session policy; omission preserves it.
    pub task_delivery_policy: Option<adam_protocol::TaskDeliveryPolicy>,
}

/// Options for answering pending input requests from a generic Slack event handler.
#[derive(Clone, Debug, Default)]
pub struct SlackEventRespondOptions {
    /// Session auth for the response.
    pub auth: Option<SessionAuthContext>,
    /// Thread whose pending requests are answered.
    pub target: SlackSessionTarget,
}

/// Imperative surface handed to `slack_channel({ on_event })`.
///
/// Generic Events API payloads are not necessarily tied to one thread, so the context exposes a
/// workspace API handle plus Slack-bound operations rather than the thread-scoped
/// [`SlackContext`] used by message handlers.
#[derive(Clone)]
pub struct SlackInboundEventContext {
    /// The complete signed Events API callback envelope.
    pub envelope: SlackEventEnvelope,
    /// Workspace-scoped Slack identity and raw Web API escape hatch.
    pub slack: SlackWorkspaceHandle,
    pub(crate) credentials: SlackChannelCredentials,
    pub(crate) from: ChannelFrom,
    pub(crate) installation_team_id: Option<String>,
    pub(crate) resolve_session: ChannelResolveSession,
    pub(crate) team_id: Option<String>,
    pub(crate) transport: SlackTransport,
    pub(crate) wait_until_tasks: Arc<parking_lot::Mutex<Vec<BoxFuture<'static, ()>>>>,
}

impl std::fmt::Debug for SlackInboundEventContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SlackInboundEventContext")
            .field("slack", &self.slack)
            .finish_non_exhaustive()
    }
}

impl SlackInboundEventContext {
    fn source_for(
        &self,
        target: &SlackSessionTarget,
    ) -> Result<adam_channel::channel_operations::ChannelSource, BoxError> {
        (self.from)(&crate::api::slack_continuation_token(
            &target.channel_id,
            &target.thread_ts,
        ))
    }

    /// Starts a turn on this Slack channel using the proactive send contract.
    pub async fn send(
        &self,
        message: impl Into<UserContent>,
        options: SlackEventSendOptions,
    ) -> Result<adam_channel::Delivery, BoxError> {
        receive_on_slack(
            ReceiveOnSlackInput {
                context: options.context,
                history: options.history,
                idempotency_key: options.idempotency_key,
                auth: options.auth,
                message: message.into(),
                target: options.target,
                title: options.title,
                task_delivery_policy: options.task_delivery_policy,
            },
            ReceiveOnSlackDeps {
                credentials: self.credentials.clone(),
                from: self.from.clone(),
                installation_team_id: self.installation_team_id.clone(),
                team_id: self.team_id.clone(),
                transport: self.transport.clone(),
                triggering_user_id: self
                    .envelope
                    .event()
                    .get("user")
                    .and_then(JsonValue::as_str)
                    .map(str::to_string),
            },
        )
        .await
    }

    /// Answers pending input requests on one Slack thread.
    pub async fn respond(
        &self,
        input_responses: Vec<InputResponse>,
        options: SlackEventRespondOptions,
    ) -> Result<Session, BoxError> {
        self.source_for(&options.target)?
            .respond(
                input_responses,
                adam_channel::channel_operations::ChannelRespondOptions {
                    state: Some(crate::auth::with_slack_principal(
                        JsonObject::new(),
                        options.auth.as_ref(),
                        self.envelope
                            .event()
                            .get("user")
                            .and_then(JsonValue::as_str),
                    )),
                    auth: options.auth,
                    ..Default::default()
                },
            )
            .await
    }

    /// Cancels the active turn for one Slack thread.
    pub async fn cancel(
        &self,
        target: &SlackSessionTarget,
        turn_id: Option<String>,
    ) -> Result<adam_protocol::CancelTurnResult, BoxError> {
        self.source_for(target)?.cancel(turn_id).await
    }

    /// Compacts the current session for one Slack thread.
    pub async fn compact(
        &self,
        target: &SlackSessionTarget,
    ) -> Result<adam_protocol::CompactSessionResult, BoxError> {
        self.source_for(target)?.compact().await
    }

    /// Clears the current session for one Slack thread.
    pub async fn clear(
        &self,
        target: &SlackSessionTarget,
    ) -> Result<adam_protocol::ClearSessionResult, BoxError> {
        self.source_for(target)?.clear().await
    }

    /// Ends the current session for one Slack thread without creating a replacement.
    pub async fn end(
        &self,
        target: &SlackSessionTarget,
        reason: Option<String>,
    ) -> Result<adam_protocol::EndSessionResult, BoxError> {
        self.source_for(target)?.end(reason).await
    }

    /// Compatibility entry point for ending the current Session.
    pub async fn reset(
        &self,
        target: &SlackSessionTarget,
        reason: Option<String>,
    ) -> Result<adam_protocol::ResetSessionResult, BoxError> {
        self.end(target, reason).await
    }

    /// Resolves the current session for one Slack thread.
    pub async fn resolve_session(
        &self,
        target: &SlackSessionTarget,
    ) -> Result<Option<Session>, BoxError> {
        (self.resolve_session)(&crate::api::slack_continuation_token(
            &target.channel_id,
            &target.thread_ts,
        ))
        .await
    }

    /// Keeps detached handler work alive after the Slack webhook is acknowledged.
    pub fn wait_until(&self, task: impl std::future::Future<Output = ()> + Send + 'static) {
        self.wait_until_tasks.lock().push(Box::pin(task));
    }
}

// ---------------------------------------------------------------------------------------------
// Config
// ---------------------------------------------------------------------------------------------

/// Handles a human-authored Slack message.
pub type SlackMessageHandler = Arc<
    dyn Fn(
            SlackInboundMessageContext,
            SlackMessage,
        ) -> BoxFuture<'static, Result<SlackMentionResult, BoxError>>
        + Send
        + Sync,
>;

/// Open-ended Slack Events API payload handed to `slack_channel({ on_event })`
/// (eve's `inbound.ts` `SlackEvent`).
///
/// `type` is Slack's event discriminator and every event-specific field passes through unchanged
/// from the signed webhook body, so adam models it as the raw JSON object.
pub type SlackEvent = JsonObject;

/// Fallback handler for signed Slack Events API callbacks.
pub type SlackEventFallbackHandler = Arc<
    dyn Fn(SlackInboundEventContext, SlackEvent) -> BoxFuture<'static, Result<(), BoxError>>
        + Send
        + Sync,
>;

/// Handler for Slack `block_actions` callbacks not consumed by the framework's HITL pipeline.
pub type SlackInteractionHandler = Arc<
    dyn Fn(
            SlackInteractionAction,
            SlackInteractionContext,
        ) -> BoxFuture<'static, Result<(), BoxError>>
        + Send
        + Sync,
>;

/// Handler for Slack message and global shortcuts.
pub type SlackShortcutHandler = Arc<
    dyn Fn(SlackShortcut, SlackShortcutContext) -> BoxFuture<'static, Result<(), BoxError>>
        + Send
        + Sync,
>;

/// Handler for Slack slash commands configured with this channel's webhook route.
pub type SlackSlashCommandHandler = Arc<
    dyn Fn(SlackSlashCommand, SlackSlashCommandContext) -> BoxFuture<'static, Result<(), BoxError>>
        + Send
        + Sync,
>;

/// Authorizes an adam-owned HITL answer before the pending input resolves.
pub type SlackInputResponseHandler = Arc<
    dyn Fn(
            SlackInputResponseContext,
            SlackInputResponseSubmission,
        ) -> BoxFuture<'static, Result<SlackInputResponseResult, BoxError>>
        + Send
        + Sync,
>;

/// Everything `slack_channel(...)` accepts.
#[derive(Clone)]
pub struct SlackChannelConfig {
    /// Bot token and inbound verification.
    pub credentials: SlackChannelCredentials,
    /// Display name for the bot, carried for authoring convenience.
    pub bot_name: Option<String>,
    /// Chooses where each input request is delivered. Direct-message requests go to the Slack user
    /// who triggered the active turn; the session thread names that reviewer without exposing the
    /// request. Defaults to the thread when omitted.
    pub approval_channel: Option<SlackApprovalChannelResolver>,
    /// Presentation-only activity rendered without starting parent turns.
    pub activity: Vec<crate::activity::SlackActivityRenderer>,
    /// Overrides the default webhook route path ([`crate::SLACK_CHANNEL_DEFAULT_ROUTE`]).
    pub route: Option<String>,
    /// Policy for accepted messages that arrive while a turn is active.
    pub turn_policy: Option<TurnPolicy>,
    /// Inbound upload policy applied to file attachments before they reach the harness.
    pub upload_policy: UploadPolicyInput,
    /// Adds earlier replies from the current Slack thread to each triggering turn. Omit to avoid
    /// fetching thread history.
    pub thread_context: Option<LoadThreadContextMessagesOptions>,
    /// Handles human-authored Slack messages. The specialized [`Self::on_app_mention`] and
    /// [`Self::on_direct_message`] handlers take precedence for their event types.
    pub on_message: Option<SlackMessageHandler>,
    /// Invoked when a Slack `app_mention` event arrives.
    pub on_app_mention: Option<SlackMessageHandler>,
    /// Invoked on a direct message: a Slack `message` event with `channel_type: "im"`.
    pub on_direct_message: Option<SlackMessageHandler>,
    /// Fallback handler for signed Slack Events API callbacks.
    pub on_event: Option<SlackEventFallbackHandler>,
    /// Handler for non-HITL `block_actions` callbacks.
    pub on_interaction: Option<SlackInteractionHandler>,
    /// Handler for Slack shortcuts.
    pub on_shortcut: Option<SlackShortcutHandler>,
    /// Handler for Slack slash commands.
    pub on_slash_command: Option<SlackSlashCommandHandler>,
    /// Authorizes an adam-owned HITL answer before the pending input resolves.
    pub on_input_response: Option<SlackInputResponseHandler>,
    /// Per-event overrides.
    pub events: SlackChannelEvents,
    /// HTTP transport for every outbound Slack Web API call. adam threads this explicitly where
    /// eve reaches for the ambient `fetch`, so tests can point the channel at a mock server.
    pub transport: SlackTransport,
    /// Configured file base a download URL is also authorized against, alongside Slack's own
    /// hosts (`SlackTransportOptions.fileBaseUrl`, falling back to `apiBaseUrl`; the caller
    /// resolves that fallback before setting this field). `None` — the default — means only
    /// [`crate::attachments::is_slack_file_url`] authorizes a download.
    pub file_base_url: Option<String>,
    /// Clock seam used for inbound signature skew and the typing-indicator throttle, replacing
    /// eve's ambient `Date.now()`.
    pub clock: SharedClock,
}

impl Default for SlackChannelConfig {
    fn default() -> Self {
        Self {
            credentials: SlackChannelCredentials::default(),
            bot_name: None,
            approval_channel: None,
            activity: Vec::new(),
            route: None,
            turn_policy: None,
            upload_policy: UploadPolicyInput::Default,
            thread_context: None,
            on_message: None,
            on_app_mention: None,
            on_direct_message: None,
            on_event: None,
            on_interaction: None,
            on_shortcut: None,
            on_slash_command: None,
            on_input_response: None,
            events: SlackChannelEvents::default(),
            transport: SlackTransport::default(),
            file_base_url: None,
            clock: crate::clock::system_clock(),
        }
    }
}

impl std::fmt::Debug for SlackChannelConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SlackChannelConfig")
            .field("credentials", &self.credentials)
            .field("route", &self.route)
            .field("turnPolicy", &self.turn_policy)
            .field("transport", &self.transport)
            .finish_non_exhaustive()
    }
}

/// `defaultOnInputResponse`: accept the response with the submitting user's auth.
pub fn default_on_input_response(ctx: &SlackInputResponseContext) -> SlackInputResponseResult {
    Some(SlackInputResponseAdmission {
        auth: Some(ctx.default_auth.clone()),
    })
}

// ---------------------------------------------------------------------------------------------
// Proactive receive
// ---------------------------------------------------------------------------------------------

/// Arguments for [`receive_on_slack`].
#[derive(Clone, Debug)]
pub struct ReceiveOnSlackInput {
    /// Prior plain user/assistant conversation, validated before receiver effects.
    pub history: Option<Vec<adam_protocol::SessionHistoryMessage>>,
    /// Durable caller context inserted before this delivery message.
    pub context: Option<Vec<String>>,
    /// Optional validated recent-window delivery key forwarded to the native Session.
    pub idempotency_key: Option<String>,
    /// Session auth for the dispatched turn.
    pub auth: Option<SessionAuthContext>,
    /// The message delivered to the agent.
    pub message: UserContent,
    /// Proactive target.
    pub target: SlackReceiveTarget,
    /// Workflow run title.
    pub title: Option<String>,
    /// Updates the session policy; omission preserves it.
    pub task_delivery_policy: Option<adam_protocol::TaskDeliveryPolicy>,
}

/// Dependencies for [`receive_on_slack`].
#[derive(Clone)]
pub struct ReceiveOnSlackDeps {
    /// Slack credentials.
    pub credentials: SlackChannelCredentials,
    /// Request-scoped `from` operation.
    pub from: ChannelFrom,
    /// Installation workspace inherited from an inbound trigger.
    pub installation_team_id: Option<String>,
    /// Slack team id seeded into session state, when the trigger carried one.
    pub team_id: Option<String>,
    /// HTTP transport.
    pub transport: SlackTransport,
    /// Slack user id seeded into session state, when the trigger carried one.
    pub triggering_user_id: Option<String>,
}

/// Shared proactive Slack receive path used by both the channel's public `receive` hook and the
/// pre-bound `send` function exposed to `on_event`.
pub async fn receive_on_slack(
    input: ReceiveOnSlackInput,
    deps: ReceiveOnSlackDeps,
) -> Result<adam_channel::Delivery, BoxError> {
    receive_on_slack_with_schema(input, deps, None).await
}

async fn receive_on_slack_with_schema(
    input: ReceiveOnSlackInput,
    deps: ReceiveOnSlackDeps,
    output_schema: Option<adam_protocol::JsonObject>,
) -> Result<adam_channel::Delivery, BoxError> {
    adam_protocol::session::validate_delivery_idempotency_key(input.idempotency_key.as_deref())?;
    adam_protocol::validate_session_history(input.history.as_deref().unwrap_or_default())?;
    let channel_id = input.target.channel_id.clone();
    if channel_id.is_empty() {
        return Err("slack_channel().receive requires target.channel_id.".into());
    }
    let requested_thread_ts = input.target.thread_ts.clone().unwrap_or_default();
    let probe = (deps.from)(&crate::api::slack_continuation_token(
        &channel_id,
        &requested_thread_ts,
    ))?;
    if !probe.address().supports_delivery_publication() {
        return Err(adam_channel::delivery::DeliveryRuntimeError::UnsupportedProfile.into());
    }
    let installation_team_id = input
        .target
        .installation_team_id
        .clone()
        .or_else(|| deps.installation_team_id.clone());
    if input.target.initial_message.is_some() && !requested_thread_ts.is_empty() {
        return Err(
            "slack_channel().receive: `thread_ts` and `initial_message` are mutually exclusive."
                .into(),
        );
    }

    let mut thread_ts = requested_thread_ts;
    if let Some(initial_message) = &input.target.initial_message {
        let binding = crate::api::build_slack_binding(crate::api::SlackBindingInput {
            bot_token: deps.credentials.bot_token.clone(),
            channel_id: channel_id.clone(),
            thread_ts: String::new(),
            installation_team_id: installation_team_id.clone(),
            team_id: deps.team_id.clone(),
            transport: deps.transport.clone(),
            ..Default::default()
        });
        let posted = binding
            .thread
            .post(crate::api::SlackPostInput::card(
                initial_message.card.clone(),
                initial_message.fallback_text.clone(),
            ))
            .await?;
        thread_ts = posted.id;
    }

    // Keep actual Slack anchors. A key only stabilizes an otherwise threadless recipient;
    // posting an initial message remains a separate, potentially repeated external effect.
    let continuation_thread_ts = if !thread_ts.is_empty() {
        thread_ts.clone()
    } else if input.target.initial_message.is_none() {
        match input.idempotency_key.as_deref() {
            Some(key) => format!("key-{}", &hex::encode(Sha256::digest(key.as_bytes()))[..32]),
            None => uuid_v4(),
        }
    } else {
        uuid_v4()
    };

    let mut state = JsonObject::new();
    state.insert(
        "channelId".to_string(),
        JsonValue::String(channel_id.clone()),
    );
    state.insert(
        "installationTeamId".to_string(),
        optional_string(installation_team_id),
    );
    state.insert(
        "threadTs".to_string(),
        optional_string(Some(thread_ts.clone()).filter(|ts| !ts.is_empty())),
    );
    state.insert("teamId".to_string(), optional_string(deps.team_id.clone()));
    state.insert(
        "triggeringUserId".to_string(),
        optional_string(deps.triggering_user_id.clone()),
    );
    if let Some(audience) = input.target.audience {
        state.insert(
            "audience".to_string(),
            serde_json::to_value(audience).unwrap_or(JsonValue::Null),
        );
    }

    let state = crate::auth::with_slack_principal(
        state,
        input.auth.as_ref(),
        deps.triggering_user_id.as_deref(),
    );
    (deps.from)(&crate::api::slack_continuation_token(
        &channel_id,
        &continuation_thread_ts,
    ))?
    .send_delivery(
        input.message,
        adam_channel::channel_operations::ChannelSendOptions {
            context: input.context,
            history: input.history,
            idempotency_key: input.idempotency_key,
            auth: input.auth,
            output_schema,
            state: Some(state),
            title: input.title,
            task_delivery_policy: input.task_delivery_policy,
            ..Default::default()
        },
    )
    .await
}

fn optional_string(value: Option<String>) -> JsonValue {
    match value {
        Some(value) => JsonValue::String(value),
        None => JsonValue::Null,
    }
}

/// `crypto.randomUUID()`: a placeholder continuation identity for a threadless proactive run.
///
/// `clippy.toml` bans `Ulid::new` in this crate, and the value is a throwaway address that the
/// channel aliases away as soon as Slack assigns the real `ts`, so a v4 UUID from `uuid` matches
/// eve exactly.
fn uuid_v4() -> String {
    uuid::Uuid::new_v4().to_string()
}

// ---------------------------------------------------------------------------------------------
// The channel factory
// ---------------------------------------------------------------------------------------------

/// Rebuilds the per-step Slack context from durable state (`rebuildSlackContext`).
///
/// The binding's auto-anchor callback writes the adopted `ts` back into state and adds a session
/// continuation alias, so a threadless proactive session becomes addressable by its real Slack
/// thread as soon as the first post lands.
pub fn rebuild_slack_context(
    state: SharedAdapterState,
    session: adam_channel::session::SessionHandle,
    credentials: &SlackChannelCredentials,
    transport: &SlackTransport,
) -> SlackChannelContext {
    let typed = read_slack_state(&state);
    let anchor_state = state.clone();
    let anchor_session = session.clone();
    let binding = crate::api::build_slack_binding(crate::api::SlackBindingInput {
        bot_token: credentials.bot_token.clone(),
        channel_id: typed.channel_id.clone().unwrap_or_default(),
        thread_ts: typed.thread_ts.clone().unwrap_or_default(),
        installation_team_id: typed.installation_team_id.clone(),
        team_id: typed.team_id.clone(),
        transport: transport.clone(),
        on_thread_ts_changed: Some(Arc::new(move |ts: &str| {
            let ts = ts.to_string();
            let channel_id = {
                let mut guard = anchor_state.lock();
                guard.insert("threadTs".to_string(), JsonValue::String(ts.clone()));
                guard
                    .get("channelId")
                    .and_then(JsonValue::as_str)
                    .filter(|channel_id| !channel_id.is_empty())
                    .map(str::to_string)
            };
            if let Some(channel_id) = channel_id
                && let Some(continuation) = anchor_session.continuation()
                && let Err(error) =
                    continuation.alias(&crate::api::slack_continuation_token(&channel_id, &ts))
            {
                tracing::warn!(error = %error, "slack continuation alias failed");
            }
        })),
        ..Default::default()
    });
    SlackChannelContext {
        thread: binding.thread,
        slack: binding.slack,
        state,
    }
}

/// `shouldDropSlackHttpTimeoutRetry(headers)`: Slack re-delivers on its own 3s timeout, and the
/// original delivery is already running, so a timeout retry is dropped without dispatching.
pub fn should_drop_slack_http_timeout_retry(request: &adam_channel::http::ChannelRequest) -> bool {
    let retry = crate::chat_adapter_slack::webhook::read_slack_retry_info(request);
    retry.num.is_some_and(|num| num >= 1) && retry.reason.as_deref() == Some("http_timeout")
}

/// `isSelfAuthoredSlackMessage(identity, message)`.
pub fn is_self_authored_slack_message(
    app_id: Option<&str>,
    bot_user_id: Option<&str>,
    message: &SlackMessage,
) -> bool {
    if let (Some(bot_user_id), Some(author)) = (bot_user_id, message.author.as_ref())
        && author.user_id == bot_user_id
    {
        return true;
    }
    // App-authored message events can omit `user`, so match Slack's app identity as a fallback.
    // Other bots keep flowing to authored on_message handlers.
    app_id.is_some_and(|app_id| {
        message
            .raw
            .get("app_id")
            .and_then(JsonValue::as_str)
            .is_some_and(|raw_app_id| raw_app_id == app_id)
    })
}

/// Slack channel factory.
pub fn slack_channel(config: SlackChannelConfig) -> SlackChannel {
    try_slack_channel(config).unwrap_or_else(|error| panic!("{error}"))
}

/// [`slack_channel`] returning definition errors (invalid activity renderers, CORS) instead of
/// panicking.
pub fn try_slack_channel(config: SlackChannelConfig) -> Result<SlackChannel, BoxError> {
    use adam_channel::define_channel::{ChannelDefinition, try_define_channel};

    let upload_policy =
        adam_channel::upload_policy::merge_upload_policy(config.upload_policy.clone(), None)?;
    let activity_renderers = crate::activity::build_slack_activity_renderers(
        config.credentials.bot_token.clone(),
        config.transport.clone(),
        &config.activity,
    )?;
    let activity_owns_typing_status = crate::activity::has_slack_activity_status(&config.activity);
    let on_input_response = config.on_input_response.clone().unwrap_or_else(|| {
        Arc::new(|ctx: SlackInputResponseContext, _submission| {
            let result = default_on_input_response(&ctx);
            Box::pin(async move { Ok(result) })
        })
    });

    let text_responses_disabled =
        config.on_input_response.is_some() || config.approval_channel.is_some();
    let defaults = crate::defaults::default_events(config.clock.clone());
    let merged = merge_slack_events(&config, defaults, activity_owns_typing_status);

    let handled_events = Arc::new(crate::utils::HandledEvents::new());
    let route_config = config.clone();
    let route_on_input_response = on_input_response.clone();
    let route_upload_policy = upload_policy.clone();
    let route_handled_events = handled_events.clone();
    let route_path = config
        .route
        .clone()
        .unwrap_or_else(|| crate::SLACK_CHANNEL_DEFAULT_ROUTE.to_string());

    let context_credentials = config.credentials.clone();
    let context_transport = config.transport.clone();
    let receive_credentials = config.credentials.clone();
    let receive_transport = config.transport.clone();

    let fetch_file = crate::attachments::create_slack_fetch_file_with_policy(
        config.credentials.bot_token.clone(),
        config.transport.client.clone(),
        config.transport.env.clone(),
        None,
        config.file_base_url.clone(),
        upload_policy.clone(),
    );

    let definition =
        ChannelDefinition::<SlackChannelContext>::new(vec![adam_channel::routes::post(
            route_path,
            move |request, args| {
                let config = route_config.clone();
                let on_input_response = route_on_input_response.clone();
                let upload_policy = route_upload_policy.clone();
                let handled_events = route_handled_events.clone();
                async move {
                    handle_slack_post(
                        request,
                        args,
                        &config,
                        &on_input_response,
                        &upload_policy,
                        &handled_events,
                    )
                    .await
                }
            },
        )])
        .kind_hint("slack")
        .state(SlackChannelState::initial_state())
        .fetch_file(fetch_file)
        .metadata(|state| {
            let typed = SlackChannelState::from_json_object(state);
            Ok(serde_json::to_value(SlackInstrumentationMetadata {
                channel_id: typed.channel_id,
                team_id: typed.team_id,
                thread_ts: typed.thread_ts,
                triggering_user_id: typed.triggering_user_id,
            })?)
        })
        .audience(|input| {
            Ok(input
                .state
                .as_ref()
                .map(SlackChannelState::from_json_object)
                .and_then(|state| state.audience)
                .unwrap_or(ChannelAudience::Unknown))
        })
        .context(move |state, session| {
            Ok(rebuild_slack_context(
                state,
                session,
                &context_credentials,
                &context_transport,
            ))
        })
        .receive(move |input, ctx| {
            let credentials = receive_credentials.clone();
            let transport = receive_transport.clone();
            async move {
                let target: SlackReceiveTarget = input.target_as()?;
                receive_on_slack_with_schema(
                    ReceiveOnSlackInput {
                        context: input.context,
                        history: input.history,
                        idempotency_key: input.idempotency_key,
                        task_delivery_policy: None,
                        auth: input.auth,
                        message: input.message,
                        target,
                        title: input.title,
                    },
                    ReceiveOnSlackDeps {
                        credentials,
                        from: ctx.from.clone(),
                        installation_team_id: None,
                        team_id: None,
                        transport,
                        triggering_user_id: None,
                    },
                    input.output_schema,
                )
                .await
            }
        })
        .events(build_channel_events(merged))
        .turn_policy(
            config
                .turn_policy
                .unwrap_or(adam_protocol::DEFAULT_TURN_POLICY),
        );

    let definition = if config.upload_policy != UploadPolicyInput::Default {
        definition.upload_policy(config.upload_policy.clone())
    } else {
        definition
    };
    let channel = try_define_channel(definition)?;
    let mut channel = channel;
    {
        let compiled = Arc::get_mut(&mut channel)
            .ok_or("Slack channel was shared before native delivery binding")?;
        native_delivery::bind(
            compiled,
            config.credentials.clone(),
            config.transport.clone(),
            text_responses_disabled,
        );
        adam_channel::compiled_channel::set_channel_activity_renderers(
            compiled,
            adam_channel::activity_renderer::ChannelActivityPresentation {
                destination: Arc::new(|state: Option<&JsonObject>| {
                    let typed = state
                        .map(SlackChannelState::from_json_object)
                        .unwrap_or_default();
                    let mut destination = JsonObject::new();
                    destination.insert("channelId".into(), optional_string(typed.channel_id));
                    destination.insert(
                        "installationTeamId".into(),
                        optional_string(typed.installation_team_id),
                    );
                    destination.insert("teamId".into(), optional_string(typed.team_id));
                    destination.insert("threadTs".into(), optional_string(typed.thread_ts));
                    destination.insert(
                        "triggeringUserId".into(),
                        optional_string(typed.triggering_user_id),
                    );
                    destination
                }),
                renderers: activity_renderers,
            },
        );
    }
    Ok(channel)
}

fn merge_pending_approval_cards(channel: &SlackEventContext, cards: &JsonObject) {
    channel.channel.update_state(|state| {
        for (request_id, card) in cards {
            if let Ok(card) = serde_json::from_value::<SlackPendingApprovalCard>(card.clone()) {
                state
                    .pending_approval_cards
                    .insert(request_id.clone(), card);
            }
        }
    });
}

fn merge_slack_principals(
    channel: &SlackEventContext,
    responders: &JsonObject,
    stamped_user: Option<&str>,
) {
    if responders.len() != 1 {
        return;
    }
    let Some(stamped_user) = stamped_user.filter(|user| !user.is_empty()) else {
        return;
    };
    channel.channel.update_state(|state| {
        for (principal_id, user_id) in responders {
            if let Some(user_id) = user_id.as_str().filter(|user| *user == stamped_user)
                && !principal_id.is_empty()
            {
                state
                    .slack_users_by_principal
                    .insert(principal_id.clone(), user_id.to_string());
            }
        }
    });
}

/// `{ ...defaultEvents, ...config.events }` plus adam's framework-owned wrappers.
fn merge_slack_events(
    config: &SlackChannelConfig,
    defaults: SlackChannelInternalEvents,
    activity_owns_typing_status: bool,
) -> SlackChannelInternalEvents {
    let events = &config.events;
    let candidate_handler = events
        .approval_candidate
        .clone()
        .or_else(|| defaults.approval_candidate.clone())
        .expect("default approval.candidate handler");
    let turn_started_handler = events.turn_started.clone().unwrap_or_else(|| {
        if activity_owns_typing_status {
            crate::defaults::clear_slack_turn_state()
        } else {
            defaults
                .turn_started
                .clone()
                .expect("default turn.started handler")
        }
    });
    let reasoning_handler = events.reasoning_appended.clone().unwrap_or_else(|| {
        if activity_owns_typing_status {
            crate::defaults::ignore_slack_activity_event()
        } else {
            defaults
                .reasoning_appended
                .clone()
                .expect("default reasoning.appended handler")
        }
    });
    let actions_handler = events.actions_requested.clone().unwrap_or_else(|| {
        if activity_owns_typing_status {
            crate::defaults::ignore_slack_activity_event()
        } else {
            defaults
                .actions_requested
                .clone()
                .expect("default actions.requested handler")
        }
    });
    let message_completed_handler = events.message_completed.clone().unwrap_or_else(|| {
        if activity_owns_typing_status {
            crate::defaults::activity_owned_message_completed()
        } else {
            defaults
                .message_completed
                .clone()
                .expect("default message.completed handler")
        }
    });

    let default_input_requested =
        crate::defaults::default_input_requested_handler(config.approval_channel.clone());
    let input_requested = match events.input_requested.clone() {
        None => default_input_requested,
        Some(override_handler) => {
            let default_input_requested = default_input_requested.clone();
            Arc::new(
                move |data: InputRequestedData,
                      channel: SlackEventContext,
                      ctx: Arc<dyn SessionContext>| {
                    let override_handler = override_handler.clone();
                    let default_input_requested = default_input_requested.clone();
                    let default_channel = channel.clone();
                    let default_ctx = ctx.clone();
                    let default_deliver: SlackInputRequestedDefaultDeliver =
                        Arc::new(move |next_data: InputRequestedData| {
                            default_input_requested(
                                next_data,
                                default_channel.clone(),
                                default_ctx.clone(),
                            )
                        });
                    override_handler(data, channel, ctx, default_deliver)
                },
            ) as SlackEventHandler<InputRequestedData>
        }
    };

    let authorization_required = match events.authorization_required.clone() {
        None => defaults.authorization_required.clone(),
        Some(override_handler) => Some(constrain_authorization_required(override_handler)),
    };

    let wrapped_turn_started: SlackEventHandler<TurnStartedData> = Arc::new(
        move |data: TurnStartedData, channel: SlackEventContext, ctx: Arc<dyn SessionContext>| {
            let turn_started_handler = turn_started_handler.clone();
            Box::pin(async move {
                if let Some(triggering_user_id) = crate::auth::slack_user_id_from_auth_context(
                    ctx.session().auth.current.as_ref(),
                ) {
                    channel.channel.update_state(|state| {
                        state.triggering_user_id = Some(triggering_user_id);
                    });
                }
                turn_started_handler(data, channel, ctx).await
            })
        },
    );

    SlackChannelInternalEvents {
        approval_candidate: Some(candidate_handler),
        approval_settled: events
            .approval_settled
            .clone()
            .or(defaults.approval_settled),
        turn_started: Some(wrapped_turn_started),
        actions_requested: Some(actions_handler),
        action_partial: events.action_partial.clone().or(defaults.action_partial),
        action_result: events.action_result.clone().or(defaults.action_result),
        message_completed: Some(crate::reply_delivery::with_final_reply_delivery(
            message_completed_handler,
        )),
        message_appended: events
            .message_appended
            .clone()
            .or(defaults.message_appended),
        reasoning_appended: Some(reasoning_handler),
        reasoning_completed: events
            .reasoning_completed
            .clone()
            .or(defaults.reasoning_completed),
        turn_failed: events.turn_failed.clone().or(defaults.turn_failed),
        turn_completed: events.turn_completed.clone().or(defaults.turn_completed),
        turn_cancelled: events.turn_cancelled.clone().or(defaults.turn_cancelled),
        session_waiting: events.session_waiting.clone().or(defaults.session_waiting),
        authorization_completed: events
            .authorization_completed
            .clone()
            .or(defaults.authorization_completed),
        session_failed: events.session_failed.clone().or(defaults.session_failed),
        session_completed: events
            .session_completed
            .clone()
            .or(defaults.session_completed),
        input_requested: Some(input_requested),
        authorization_required,
    }
}

macro_rules! attach_event {
    ($events:ident, $merged:ident, $field:ident) => {
        if let Some(handler) = $merged.$field.clone() {
            $events = $events.$field(move |data, channel, ctx| {
                let handler = handler.clone();
                async move { handler(data, channel, ctx).await }
            });
        }
    };
}

fn build_channel_events(
    merged: SlackChannelInternalEvents,
) -> adam_channel::define_channel::ChannelEvents<SlackChannelContext> {
    use adam_channel::define_channel::ChannelEvents;
    let mut events = ChannelEvents::<SlackChannelContext>::default();
    attach_event!(events, merged, approval_candidate);
    attach_event!(events, merged, approval_settled);
    attach_event!(events, merged, turn_started);
    attach_event!(events, merged, actions_requested);
    attach_event!(events, merged, action_partial);
    attach_event!(events, merged, action_result);
    attach_event!(events, merged, message_completed);
    attach_event!(events, merged, message_appended);
    attach_event!(events, merged, reasoning_appended);
    attach_event!(events, merged, reasoning_completed);
    attach_event!(events, merged, turn_failed);
    attach_event!(events, merged, turn_completed);
    attach_event!(events, merged, turn_cancelled);
    attach_event!(events, merged, session_waiting);
    attach_event!(events, merged, authorization_completed);
    if let Some(handler) = merged.input_requested.clone() {
        events = events.input_requested(move |data, channel, ctx| {
            let handler = handler.clone();
            async move { handler(data, channel, ctx).await }
        });
    }
    if let Some(handler) = merged.authorization_required.clone() {
        events = events.authorization_required(move |data, channel, ctx| {
            let handler = handler.clone();
            async move { handler(data, channel, ctx).await }
        });
    }
    if let Some(handler) = merged.session_failed.clone() {
        events = events.session_failed(move |data, channel| {
            let handler = handler.clone();
            async move { handler(data, channel).await }
        });
    }
    if let Some(handler) = merged.session_completed.clone() {
        events = events.session_completed(move |data, channel, ctx| {
            let handler = handler.clone();
            async move { handler(data, channel, ctx).await }
        });
    }
    events
}

// ---------------------------------------------------------------------------------------------
// The webhook route
// ---------------------------------------------------------------------------------------------

async fn handle_slack_post(
    request: adam_channel::http::ChannelRequest,
    args: adam_channel::routes::RouteHandlerArgs,
    config: &SlackChannelConfig,
    on_input_response: &SlackInputResponseHandler,
    upload_policy: &adam_channel::upload_policy::UploadPolicy,
    handled_events: &Arc<crate::utils::HandledEvents>,
) -> Result<adam_channel::http::ChannelResponse, BoxError> {
    use adam_channel::http::ChannelResponse;
    use http::StatusCode;

    let Some(body) = verify_inbound(&request, config).await else {
        return Ok(ChannelResponse::text(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
        ));
    };

    if should_drop_slack_http_timeout_retry(&request) {
        return Ok(ChannelResponse::text(StatusCode::OK, "ok"));
    }

    let wait_until: crate::slash_command::WaitUntil = {
        let schedule = args.wait_until.clone();
        Arc::new(move |task| schedule(task))
    };

    let content_type = request.header("content-type").unwrap_or_default();
    if content_type.contains("application/x-www-form-urlencoded") {
        return Ok(crate::interactions::handle_interaction_post(
            &body,
            &crate::interactions::InteractionRouteContext {
                from: args.from.clone(),
                resolve_session: args.resolve_session.clone(),
                wait_until,
            },
            &crate::interactions::InteractionHandlerDeps {
                config: config.clone(),
                on_input_response: on_input_response.clone(),
            },
        )
        .await);
    }

    Ok(handle_event_post(HandleEventPostInput {
        body,
        config: config.clone(),
        from: args.from.clone(),
        handled_events: handled_events.clone(),
        resolve_session: args.resolve_session.clone(),
        retry: crate::chat_adapter_slack::webhook::read_slack_retry_info(&request),
        upload_policy: upload_policy.clone(),
        wait_until,
    })
    .await)
}

/// Verifies the inbound Slack request and returns its raw body, or `None` when verification
/// fails. Failures are logged so misconfigured deployments are visible — the route answers 401.
async fn verify_inbound(
    request: &adam_channel::http::ChannelRequest,
    config: &SlackChannelConfig,
) -> Option<String> {
    let signing_secret = match &config.credentials.signing_secret {
        Some(secret) => match secret.resolve().await {
            Ok(secret) => Some(secret),
            Err(error) => {
                tracing::warn!(error = %error, "slack signing secret could not be resolved");
                None
            }
        },
        None if config.credentials.webhook_verifier.is_some() => None,
        None => config.transport.env.var("SLACK_SIGNING_SECRET"),
    };
    match crate::verify::verify_slack_request(
        request,
        &crate::verify::SlackVerifyOptions {
            signing_secret,
            webhook_verifier: config.credentials.webhook_verifier.clone(),
            max_skew_seconds: None,
            clock: config.clock.clone(),
        },
    )
    .await
    {
        Ok(body) => Some(body),
        Err(error) => {
            tracing::warn!(error = %error, "slack inbound verification failed");
            None
        }
    }
}

struct HandleEventPostInput {
    body: String,
    config: SlackChannelConfig,
    from: ChannelFrom,
    handled_events: Arc<crate::utils::HandledEvents>,
    resolve_session: ChannelResolveSession,
    retry: crate::chat_adapter_slack::webhook::SlackRetryInfo,
    upload_policy: adam_channel::upload_policy::UploadPolicy,
    wait_until: crate::slash_command::WaitUntil,
}

/// Handles an inbound non-interactivity Slack POST: parses the JSON envelope, answers URL
/// verification, selects one authored specific handler, generic fallback, or built-in message
/// default, and schedules it under `wait_until`. Answers `200 OK` in every case because Slack only
/// requires an immediate acknowledgement.
async fn handle_event_post(input: HandleEventPostInput) -> adam_channel::http::ChannelResponse {
    use crate::chat_adapter_slack::webhook::{
        SlackWebhookParseOptions, SlackWebhookPayload, parse_slack_webhook_body,
    };
    use adam_channel::http::ChannelResponse;
    use http::StatusCode;

    let ok = || ChannelResponse::text(StatusCode::OK, "ok");
    let config = &input.config;

    let payload = parse_slack_webhook_body(&input.body, &SlackWebhookParseOptions::default());
    let envelope = crate::inbound::parse_slack_event_envelope(&input.body);
    let (payload, envelope) = match (payload, envelope) {
        (Ok(payload), Ok(envelope)) => (payload, envelope),
        (payload, envelope) => {
            let error = payload
                .err()
                .map(|error| error.to_string())
                .or_else(|| envelope.err().map(|error| error.to_string()))
                .unwrap_or_default();
            tracing::warn!(error = %error, "inbound webhook body is not valid JSON");
            return ok();
        }
    };

    if let SlackWebhookPayload::UrlVerification { challenge } = &payload {
        return ChannelResponse::text(StatusCode::OK, challenge.clone());
    }

    let Some(envelope) = envelope else {
        return ok();
    };
    let app_id = envelope.api_app_id();
    let bot_user_id = crate::inbound::slack_event_bot_user_id(&envelope);
    let receiving_bot_user_id = crate::inbound::slack_event_receiving_bot_user_id(&envelope);
    let installation_team_id = crate::inbound::slack_event_installation_team_id(&envelope);

    // Handler precedence, in fall-through order:
    // 1) an authored mention/DM handler for its own event kind,
    // 2) an authored generic `on_event` fallback,
    // 3) the built-in mention/DM defaults.
    let mut dispatch: Option<DispatchPlan> = None;
    let mut builtin_default: Option<DispatchPlan> = None;

    let message_kind = match &payload {
        SlackWebhookPayload::AppMention(_)
            if crate::inbound_mentions::slack_event_mentions_bot(
                &serde_json::Value::Object(envelope.event().clone()),
                bot_user_id.as_deref(),
            ) =>
        {
            Some(SlackMessageKind::AppMention)
        }
        SlackWebhookPayload::DirectMessage(_) => Some(SlackMessageKind::DirectMessage),
        _ => None,
    };
    if let Some((kind, message)) = message_kind.and_then(|kind| {
        crate::inbound::slack_message_from_webhook_payload(&payload).map(|message| (kind, message))
    }) && !is_self_authored_slack_message(app_id, bot_user_id.as_deref(), &message)
    {
        let specialized = match kind {
            SlackMessageKind::AppMention => config.on_app_mention.clone(),
            _ => config.on_direct_message.clone(),
        };
        match specialized.or_else(|| config.on_message.clone()) {
            Some(handler) => {
                dispatch = Some(DispatchPlan::Message(Box::new(MessageDispatch {
                    handler: MessageHandlerKind::Authored(handler),
                    kind,
                    message,
                })));
            }
            None => {
                builtin_default = Some(DispatchPlan::Message(Box::new(MessageDispatch {
                    handler: match kind {
                        SlackMessageKind::AppMention => MessageHandlerKind::DefaultAppMention,
                        _ => MessageHandlerKind::DefaultDirectMessage,
                    },
                    kind,
                    message,
                })));
            }
        }
    }

    if dispatch.is_none()
        && let Some(on_message) = config.on_message.clone()
        && let Some(message) = crate::inbound::parse_message_event(&envelope)
            .or_else(|| crate::inbound::slack_message_from_webhook_payload(&payload))
        && !is_self_authored_slack_message(app_id, bot_user_id.as_deref(), &message)
    {
        // Slack also emits `message.channels` for an app mention. The `app_mention` callback owns
        // that user action so the generic message is not duplicated.
        let mentions_bot = crate::inbound_mentions::slack_event_mentions_bot(
            &serde_json::Value::Object(message.raw.clone()),
            bot_user_id.as_deref(),
        );
        if !mentions_bot {
            dispatch = Some(DispatchPlan::Message(Box::new(MessageDispatch {
                handler: MessageHandlerKind::Authored(on_message),
                kind: SlackMessageKind::ChannelMessage,
                message,
            })));
        }
    }

    // Specialized handlers retain their bot/subtype filters. `on_message` receives newly posted
    // messages except this app's own; `on_event` is the raw fallback for system events.
    if dispatch.is_none()
        && let Some(on_event) = config.on_event.clone()
    {
        dispatch = Some(DispatchPlan::Event { handler: on_event });
    }

    let Some(plan) = dispatch.or(builtin_default) else {
        return ok();
    };

    if let Some(event_id) = envelope.event_id() {
        if input.handled_events.contains(event_id) {
            tracing::warn!(
                event_id = %event_id,
                event_time = ?envelope.event_time(),
                retry_num = ?input.retry.num,
                retry_reason = ?input.retry.reason,
                "received a duplicate event"
            );
            return ok();
        }
        crate::utils::mark_event_handled(event_id, &input.handled_events);
    }

    let dispatch_input = DispatchInput {
        app_id: app_id.map(str::to_string),
        bot_user_id,
        config: input.config.clone(),
        envelope,
        from: input.from.clone(),
        installation_team_id,
        receiving_bot_user_id,
        resolve_session: input.resolve_session.clone(),
        upload_policy: input.upload_policy.clone(),
    };
    (input.wait_until)(Box::pin(async move {
        run_dispatch_plan(plan, dispatch_input).await;
    }));
    ok()
}

/// Which inbound Slack surface produced a message, used for logging and audience classification.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SlackMessageKind {
    /// An `app_mention` event.
    AppMention,
    /// A `message` event in a channel, routed through `on_message`.
    ChannelMessage,
    /// A `message` event with `channel_type: "im"`.
    DirectMessage,
}

impl SlackMessageKind {
    /// The name eve logs (`app_mention`, `channel_message`, `direct_message`).
    pub fn as_str(self) -> &'static str {
        match self {
            SlackMessageKind::AppMention => "app_mention",
            SlackMessageKind::ChannelMessage => "channel_message",
            SlackMessageKind::DirectMessage => "direct_message",
        }
    }
}

#[derive(Clone)]
enum MessageHandlerKind {
    Authored(SlackMessageHandler),
    DefaultAppMention,
    DefaultDirectMessage,
}

enum DispatchPlan {
    Message(Box<MessageDispatch>),
    Event { handler: SlackEventFallbackHandler },
}

struct MessageDispatch {
    handler: MessageHandlerKind,
    kind: SlackMessageKind,
    message: SlackMessage,
}

struct DispatchInput {
    app_id: Option<String>,
    bot_user_id: Option<String>,
    config: SlackChannelConfig,
    envelope: SlackEventEnvelope,
    from: ChannelFrom,
    installation_team_id: Option<String>,
    receiving_bot_user_id: Option<String>,
    resolve_session: ChannelResolveSession,
    upload_policy: adam_channel::upload_policy::UploadPolicy,
}

async fn run_dispatch_plan(plan: DispatchPlan, input: DispatchInput) {
    match plan {
        DispatchPlan::Message(dispatch) => {
            dispatch_slack_message(dispatch.handler, dispatch.kind, dispatch.message, input).await
        }
        DispatchPlan::Event { handler } => dispatch_slack_event(handler, input).await,
    }
}

async fn dispatch_slack_message(
    handler: MessageHandlerKind,
    kind: SlackMessageKind,
    message: SlackMessage,
    input: DispatchInput,
) {
    let message = SlackMessage {
        installation_team_id: input.installation_team_id.clone(),
        ..message
    };
    let continuation_token =
        crate::api::slack_continuation_token(&message.channel_id, &message.thread_ts);
    let binding = crate::api::build_slack_binding(crate::api::SlackBindingInput {
        app_id: input.app_id.clone(),
        bot_token: input.config.credentials.bot_token.clone(),
        bot_user_id: input.bot_user_id.clone(),
        channel_id: message.channel_id.clone(),
        thread_ts: message.thread_ts.clone(),
        installation_team_id: input.installation_team_id.clone(),
        team_id: message.team_id.clone(),
        transport: input.config.transport.clone(),
        on_thread_ts_changed: None,
    });

    let author = message.author.clone();
    let mut channel_state = JsonObject::new();
    channel_state.insert(
        "channelId".to_string(),
        JsonValue::String(message.channel_id.clone()),
    );
    channel_state.insert(
        "installationTeamId".to_string(),
        optional_string(input.installation_team_id.clone()),
    );
    channel_state.insert(
        "teamId".to_string(),
        optional_string(message.team_id.clone()),
    );
    channel_state.insert(
        "threadTs".to_string(),
        JsonValue::String(message.thread_ts.clone()),
    );
    channel_state.insert(
        "triggeringMessageTs".to_string(),
        JsonValue::String(message.ts.clone()),
    );
    channel_state.insert(
        "triggeringUserId".to_string(),
        optional_string(author.as_ref().map(|author| author.user_id.clone())),
    );

    let default_auth = author.as_ref().map(|author| {
        crate::auth::build_slack_auth_context(crate::auth::SlackAuthContextInput {
            action_token: message.action_token.clone(),
            channel_id: message.channel_id.clone(),
            full_name: author.full_name.clone(),
            installation_team_id: input.installation_team_id.clone(),
            is_bot: author.is_bot,
            team_id: message.team_id.clone(),
            thread_ts: message.thread_ts.clone(),
            user_id: author.user_id.clone(),
            user_name: author.user_name.clone(),
        })
    });

    let operations = match crate::session_operations::bind_slack_session_operations(
        crate::session_operations::BindSlackSessionOperationsInput {
            address: continuation_token,
            default_auth,
            from: input.from.clone(),
            resolve_session: input.resolve_session.clone(),
            state: channel_state,
        },
    ) {
        Ok(operations) => operations,
        Err(error) => {
            tracing::error!(
                channel_id = %message.channel_id,
                error = %error,
                "{} handler failed",
                kind.as_str()
            );
            return;
        }
    };

    let privacy_cell: Arc<tokio::sync::OnceCell<bool>> = Arc::new(tokio::sync::OnceCell::new());
    let is_dm_or_private_channel = {
        let privacy_cell = privacy_cell.clone();
        let channel_id = message.channel_id.clone();
        let raw = message.raw.clone();
        let requester = binding.slack.requester();
        Arc::new(move || {
            let privacy_cell = privacy_cell.clone();
            let channel_id = channel_id.clone();
            let raw = raw.clone();
            let requester = requester.clone();
            Box::pin(async move {
                *privacy_cell
                    .get_or_init(|| async {
                        crate::privacy::is_private_slack_conversation(
                            crate::privacy::IsPrivateSlackConversationInput {
                                channel_id,
                                raw: Some(raw),
                                request: requester,
                            },
                        )
                        .await
                    })
                    .await
            }) as BoxFuture<'static, bool>
        })
    };

    let is_bot_mentioned = kind == SlackMessageKind::AppMention
        || input
            .bot_user_id
            .as_deref()
            .is_some_and(|bot_user_id| message.text.contains(&format!("<@{bot_user_id}")));

    let ctx = SlackInboundMessageContext {
        thread: binding.thread.clone(),
        slack: binding.slack.clone(),
        operations: operations.clone(),
        is_bot_mentioned,
        is_dm_or_private_channel: is_dm_or_private_channel.clone(),
    };

    let result = match &handler {
        MessageHandlerKind::Authored(handler) => handler(ctx.clone(), message.clone()).await,
        MessageHandlerKind::DefaultAppMention => Ok(crate::defaults::default_on_app_mention(
            &SlackContext {
                thread: binding.thread.clone(),
                slack: binding.slack.clone(),
            },
            &message,
        )
        .await),
        MessageHandlerKind::DefaultDirectMessage => Ok(crate::defaults::default_on_direct_message(
            &SlackContext {
                thread: binding.thread.clone(),
                slack: binding.slack.clone(),
            },
            &message,
        )
        .await),
    };
    let result = match result {
        Ok(Some(result)) => result,
        Ok(None) => return,
        Err(error) => {
            tracing::error!(
                channel_id = %message.channel_id,
                error = %error,
                "{} handler failed",
                kind.as_str()
            );
            return;
        }
    };

    let is_private_conversation = is_dm_or_private_channel().await;
    let audience = if kind == SlackMessageKind::DirectMessage || is_private_conversation {
        ChannelAudience::Private
    } else {
        ChannelAudience::Public
    };

    deliver_slack_message(DeliverSlackMessageInput {
        audience,
        bot_user_id: input.receiving_bot_user_id.clone(),
        is_mentioned: is_bot_mentioned,
        is_private_conversation,
        kind,
        message,
        operations,
        result,
        resolves_typed_input: input.config.on_input_response.is_none()
            && input.config.approval_channel.is_none(),
        thread: binding.thread,
        thread_context: input.config.thread_context.clone(),
        upload_policy: input.upload_policy,
    })
    .await;
}

struct DeliverSlackMessageInput {
    audience: ChannelAudience,
    bot_user_id: Option<String>,
    is_mentioned: bool,
    is_private_conversation: bool,
    kind: SlackMessageKind,
    message: SlackMessage,
    operations: SlackSessionOperations,
    result: SlackMentionOutcome,
    resolves_typed_input: bool,
    thread: SlackThread,
    thread_context: Option<LoadThreadContextMessagesOptions>,
    upload_policy: adam_channel::upload_policy::UploadPolicy,
}

async fn deliver_slack_message(input: DeliverSlackMessageInput) {
    // This runs in the webhook's detached task; an unguarded failure would be swallowed silently.
    let outcome = async {
        let prior_messages = match &input.thread_context {
            None => Vec::new(),
            Some(options) => {
                crate::thread::load_thread_context_messages(
                    &input.thread,
                    crate::thread::ThreadContextTriggerMessage {
                        thread_ts: &input.message.thread_ts,
                        ts: &input.message.ts,
                    },
                    options,
                )
                .await
            }
        };
        let thread_context = crate::model_context::format_slack_thread_context(&prior_messages);
        let file_parts = crate::attachments::collect_inbound_file_parts(
            &input.message.attachments,
            &input.thread,
            &input.upload_policy,
        )
        .await;
        let inbound_context = crate::inbound::SlackInboundContext {
            bot_user_id: input.bot_user_id.clone(),
            channel_id: input.message.channel_id.clone(),
            full_name: input
                .message
                .author
                .as_ref()
                .and_then(|author| author.full_name.clone()),
            is_mentioned: Some(input.is_mentioned),
            team_id: input.message.team_id.clone(),
            thread_ts: input.message.thread_ts.clone(),
            user_id: input
                .message
                .author
                .as_ref()
                .map(|author| author.user_id.clone())
                .unwrap_or_default(),
            user_name: input
                .message
                .author
                .as_ref()
                .and_then(|author| author.user_name.clone()),
        };
        let attributed_message = crate::model_context::format_slack_inbound_rendered_message(
            &inbound_context,
            &input.message,
        );
        let turn_text = match thread_context {
            Some(thread_context) => format!("{thread_context}\n\n{attributed_message}"),
            None => attributed_message,
        };
        let answer_text = file_parts.is_empty().then(|| {
            // A rejected attachment still makes this a file message. Preserve its text for
            // the model without letting the policy's filtering turn it into a typed answer.
            if input.resolves_typed_input && input.message.attachments.is_empty() {
                slack_typed_text(&input.message.text, input.bot_user_id.as_deref())
            } else {
                String::new()
            }
        });
        let turn_message = crate::attachments::build_slack_turn_message(&turn_text, file_parts);

        let title = if input.is_private_conversation {
            PRIVATE_SLACK_RUN_TITLE.to_string()
        } else {
            input
                .result
                .title
                .clone()
                .unwrap_or_else(|| input.message.markdown.clone())
        };
        let send_options = crate::session_operations::SlackSendOptions {
            answer_text,
            auth: Some(input.result.auth.clone()),
            context: (!input.result.context.is_empty()).then(|| input.result.context.clone()),
            title: Some(title),
            ..Default::default()
        };
        input.operations.set_state_field(
            "audience",
            serde_json::to_value(input.audience).unwrap_or(JsonValue::Null),
        );
        input
            .operations
            .send(turn_message, send_options)
            .await
            .map(|_| ())
    }
    .await;

    if let Err(error) = outcome {
        tracing::error!(
            channel_id = %input.message.channel_id,
            error = %error,
            "{} delivery failed",
            input.kind.as_str()
        );
    }
}

// The raw typed answer excludes this app's explicit mention but leaves the attributed display
// intact. Other users' mentions remain part of the person's answer.
fn slack_typed_text(text: &str, bot_user_id: Option<&str>) -> String {
    let Some(bot_user_id) = bot_user_id else {
        return text.to_string();
    };
    let mention = format!("<@{bot_user_id}");
    let mut remaining = text;
    let mut answer = String::with_capacity(text.len());
    while let Some(start) = remaining.find(&mention) {
        answer.push_str(&remaining[..start]);
        let suffix = &remaining[start + mention.len()..];
        let end = if suffix.starts_with('>') {
            Some(0)
        } else if suffix.starts_with('|') {
            suffix.find('>')
        } else {
            None
        };
        match end {
            Some(end) => remaining = &suffix[end + 1..],
            None => {
                answer.push_str(&mention);
                remaining = suffix;
            }
        }
    }
    answer.push_str(remaining);
    answer.trim().to_string()
}

/// Runs a generic Events API handler with an imperative Slack operation surface.
async fn dispatch_slack_event(handler: SlackEventFallbackHandler, input: DispatchInput) {
    let team_id = input
        .envelope
        .event()
        .get("team_id")
        .and_then(JsonValue::as_str)
        .map(str::to_string)
        .or_else(|| input.envelope.team_id().map(str::to_string));
    let wait_until_tasks: Arc<parking_lot::Mutex<Vec<BoxFuture<'static, ()>>>> =
        Arc::new(parking_lot::Mutex::new(Vec::new()));
    let ctx = SlackInboundEventContext {
        envelope: input.envelope.clone(),
        slack: crate::api::build_slack_workspace_handle(crate::api::SlackWorkspaceHandleInput {
            bot_token: input.config.credentials.bot_token.clone(),
            installation_team_id: input.installation_team_id.clone(),
            team_id: team_id.clone(),
            transport: input.config.transport.clone(),
        }),
        credentials: input.config.credentials.clone(),
        from: input.from.clone(),
        installation_team_id: input.installation_team_id.clone(),
        resolve_session: input.resolve_session.clone(),
        team_id,
        transport: input.config.transport.clone(),
        wait_until_tasks: wait_until_tasks.clone(),
    };

    if let Err(error) = handler(ctx, input.envelope.event().clone()).await {
        tracing::error!(
            event_id = ?input.envelope.event_id(),
            event_type = %input.envelope.event_type(),
            error = %error,
            "event handler failed"
        );
    }

    let tasks: Vec<_> = std::mem::take(&mut *wait_until_tasks.lock());
    futures::future::join_all(tasks).await;
}

#[cfg(test)]
mod final_upload_policy_tests {
    use super::*;
    #[test]
    fn final_upload_policy_is_absent_when_unspecified_and_merged_when_configured() {
        assert!(
            slack_channel(SlackChannelConfig::default())
                .adapter
                .upload_policy
                .is_none()
        );
        let input = UploadPolicyInput::Partial {
            max_bytes: Some(4),
            allowed_media_types: None,
        };
        let channel = slack_channel(SlackChannelConfig {
            upload_policy: input.clone(),
            ..Default::default()
        });
        assert_eq!(
            channel.adapter.upload_policy,
            Some(adam_channel::upload_policy::merge_upload_policy(input, None).unwrap())
        );
    }
}
