//! Current-owner operations bound to one Slack thread
//! (`public/channels/slack/session-operations.ts`).

use adam_channel::channel_operations::{
    ChannelFrom, ChannelResolveSession, ChannelRespondOptions, ChannelSendOptions, ChannelSource,
};
use adam_channel::session::Session;
use std::sync::Arc;

use adam_protocol::{InputResponse, JsonObject, SessionAuthContext, UserContent};
use parking_lot::Mutex;

use crate::BoxError;

/// Options for a message send already bound to one Slack thread.
///
/// eve omits `auth` and `state` from `ChannelSendOptions` and re-adds an optional `auth`: the
/// binding already knows the Slack state, and an absent `auth` means "use the binding's default",
/// which is distinct from an explicit `null` (anonymous).
#[derive(Clone, Debug, Default)]
pub struct SlackSendOptions {
    /// `undefined` keeps the binding's default auth; `Some(None)` sends anonymously.
    pub auth: Option<Option<SessionAuthContext>>,
    /// Context strings appended as user messages before the delivery message.
    pub context: Option<Vec<String>>,
    /// Raw typed answer when the model-facing message includes attribution or other wrapping.
    pub answer_text: Option<String>,
    /// Structured-output schema.
    pub output_schema: Option<JsonObject>,
    /// Workflow run title.
    pub title: Option<String>,
    /// Policy for messages that arrive while a turn is active.
    pub turn_policy: Option<adam_protocol::TurnPolicy>,
}

/// Options for an input response already bound to one Slack thread.
#[derive(Clone, Debug, Default)]
pub struct SlackRespondOptions {
    /// `undefined` keeps the binding's default auth; `Some(None)` responds anonymously.
    pub auth: Option<Option<SessionAuthContext>>,
    /// Context strings appended before the response.
    pub context: Option<Vec<String>>,
    /// Structured-output schema.
    pub output_schema: Option<JsonObject>,
    /// Partial state patch merged into the session's Slack state.
    pub state: Option<JsonObject>,
}

/// Current-owner operations already bound to one Slack thread.
#[derive(Clone)]
pub struct SlackSessionOperations {
    address: String,
    default_auth: Option<SessionAuthContext>,
    resolve_session: ChannelResolveSession,
    source: ChannelSource,
    state: Arc<Mutex<JsonObject>>,
    verified_slack_user_id: Option<String>,
}

impl std::fmt::Debug for SlackSessionOperations {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SlackSessionOperations")
            .field("address", &self.address)
            .finish_non_exhaustive()
    }
}

/// Arguments for [`bind_slack_session_operations`].
#[derive(Clone)]
pub struct BindSlackSessionOperationsInput {
    /// Channel-local continuation address (`<channelId>:<threadTs>`).
    pub address: String,
    /// Auth used when an option omits its own.
    pub default_auth: Option<SessionAuthContext>,
    /// Request-scoped `from` operation.
    pub from: ChannelFrom,
    /// Request-scoped `resolveSession` operation.
    pub resolve_session: ChannelResolveSession,
    /// Slack state seeded when a message creates the session (eve builds this object literal at
    /// each call site, so it stays a raw [`JsonObject`] rather than the full durable state).
    pub state: JsonObject,
}

/// Binds Slack state and the default auth needed only when a message creates a session.
pub fn bind_slack_session_operations(
    input: BindSlackSessionOperationsInput,
) -> Result<SlackSessionOperations, BoxError> {
    let source = (input.from)(&input.address)?;
    let verified_slack_user_id = input
        .state
        .get("triggeringUserId")
        .and_then(adam_protocol::JsonValue::as_str)
        .map(str::to_string);
    Ok(SlackSessionOperations {
        address: input.address,
        default_auth: input.default_auth,
        resolve_session: input.resolve_session,
        source,
        state: Arc::new(Mutex::new(input.state)),
        verified_slack_user_id,
    })
}

impl SlackSessionOperations {
    fn auth(&self, value: Option<Option<SessionAuthContext>>) -> Option<SessionAuthContext> {
        match value {
            None => self.default_auth.clone(),
            Some(explicit) => explicit,
        }
    }

    /// Starts or resumes a turn with a user message. May create a session.
    pub async fn send(
        &self,
        message: impl Into<UserContent>,
        options: SlackSendOptions,
    ) -> Result<Session, BoxError> {
        let auth = self.auth(options.auth);
        let state = crate::auth::with_slack_principal(
            self.state_snapshot(),
            auth.as_ref(),
            self.verified_slack_user_id.as_deref(),
        );
        self.source
            .send(
                message,
                ChannelSendOptions {
                    auth,
                    context: options.context,
                    answer_text: options.answer_text,
                    output_schema: options.output_schema,
                    title: options.title,
                    turn_policy: options.turn_policy,
                    state: Some(state),
                    ..Default::default()
                },
            )
            .await
    }

    /// Answers pending input requests. Never creates a session.
    pub async fn respond(
        &self,
        input_responses: Vec<InputResponse>,
        options: SlackRespondOptions,
    ) -> Result<Session, BoxError> {
        let auth = self.auth(options.auth);
        let state = crate::auth::with_slack_principal(
            options.state.unwrap_or_default(),
            auth.as_ref(),
            self.verified_slack_user_id.as_deref(),
        );
        self.source
            .respond(
                input_responses,
                ChannelRespondOptions {
                    idempotency_key: None,
                    auth,
                    context: options.context,
                    output_schema: options.output_schema,
                    state: Some(state),
                },
            )
            .await
    }

    /// Cooperatively cancels the active turn.
    pub async fn cancel(
        &self,
        turn_id: Option<String>,
    ) -> Result<adam_protocol::CancelTurnResult, BoxError> {
        self.source.cancel(turn_id).await
    }

    /// Queues context compaction.
    pub async fn compact(&self) -> Result<adam_protocol::CompactSessionResult, BoxError> {
        self.source.compact().await
    }

    /// Clears model-message history.
    pub async fn clear(&self) -> Result<adam_protocol::ClearSessionResult, BoxError> {
        self.source.clear().await
    }

    /// Retires the current owner without creating a replacement.
    pub async fn end(
        &self,
        reason: Option<String>,
    ) -> Result<adam_protocol::EndSessionResult, BoxError> {
        self.source.end(reason).await
    }

    /// Compatibility entry point for ending the current Session.
    pub async fn reset(
        &self,
        reason: Option<String>,
    ) -> Result<adam_protocol::ResetSessionResult, BoxError> {
        self.end(reason).await
    }

    /// Snapshots the session currently owning this thread's address.
    pub async fn resolve_session(&self) -> Result<Option<Session>, BoxError> {
        (self.resolve_session)(&self.address).await
    }

    /// The channel-local continuation address this handle is bound to.
    pub fn address(&self) -> &str {
        &self.address
    }

    /// Writes one field into the bound Slack state.
    ///
    /// eve mutates the shared `channelState` object in place (for example stamping `audience`
    /// once the conversation's privacy is known) and every handle built from it observes the
    /// change; cloning this handle shares the same state for the same reason.
    pub fn set_state_field(&self, key: &str, value: adam_protocol::JsonValue) {
        self.state.lock().insert(key.to_string(), value);
    }

    /// Snapshot of the bound Slack state.
    pub fn state_snapshot(&self) -> JsonObject {
        self.state.lock().clone()
    }
}
