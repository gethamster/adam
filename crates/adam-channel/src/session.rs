//! Fixed-ID session handles and the live `ctx.session` handle (`channel/session.ts`).

use std::sync::Arc;

use adam_context::keys::{
    AUTH_KEY, CONTINUATION_HOOK_TOKENS_KEY, CONTINUATION_TOKEN_KEY, INITIATOR_AUTH_KEY,
    SESSION_ID_KEY,
};
use adam_context::{ContextReaderExt, SharedContext};
use adam_protocol::TaskDeliveryPolicy;
use adam_protocol::continuation_token::to_channel_local_continuation_token;
use adam_protocol::{
    ActivityObserverConfig, CancelCommand, CancelTurnResult, ClearSessionResult,
    CompactSessionResult, DEFAULT_TURN_POLICY, DeliverPayload, GetEventStreamOptions,
    InputResponse, JsonObject, ResetSessionResult, SendCommand, SessionAuth, SessionAuthContext,
    SessionCallback, SessionSendCommandResult, TurnCaller, TurnPolicy, TurnReplyTo, UserContent,
    attach_client_context, parse_input_responses,
};

use crate::BoxError;
use crate::delivery_metadata::{ChannelDeliverySource, create_channel_delivery_metadata};
use crate::runtime::{EventStream, RuntimeExt, SharedRuntime};
use crate::send_input::serialize_url_file_parts_in_message;

/// Options shared by `send` and `respond` on a fixed session handle.
#[derive(Clone, Debug, Default)]
pub struct SessionDeliveryOptions {
    pub idempotency_key: Option<String>,
    pub delivery_id: Option<String>,
    pub activity_observer: Option<ActivityObserverConfig>,
    pub auth: Option<SessionAuthContext>,
    /// Public callback destination for a delegated continuation turn.
    pub callback: Option<SessionCallback>,
    pub context: Option<Vec<String>>,
    pub output_schema: Option<JsonObject>,
    /// Client-supplied context strings forwarded verbatim (`__eveClientContext`).
    pub client_context: Option<Vec<String>>,
}

/// Options for sending a message through a fixed session handle.
#[derive(Clone, Debug, Default)]
pub struct SessionSendOptions {
    pub history: Option<Vec<adam_protocol::SessionHistoryMessage>>,
    pub delivery: SessionDeliveryOptions,
    /// Initial workflow title for a prewarmed session.
    pub title: Option<String>,
    pub turn_policy: Option<TurnPolicy>,
    /// Updates the session policy; omission preserves it. New sessions default to `auto`,
    /// schedules to `cohort`.
    pub task_delivery_policy: Option<TaskDeliveryPolicy>,
}

impl SessionSendOptions {
    pub fn with_auth(auth: Option<SessionAuthContext>) -> Self {
        Self {
            delivery: SessionDeliveryOptions {
                auth,
                ..Default::default()
            },
            ..Default::default()
        }
    }
}

/// Options for answering pending input requests through a fixed session handle.
pub type SessionRespondOptions = SessionDeliveryOptions;

/// Partial delivery source + turn policy carried by session handles.
#[derive(Clone, Debug, Default)]
pub struct SessionHandleMetadata {
    pub accepted_deployment_id: Option<String>,
    pub channel_kind: Option<String>,
    pub channel_name: Option<String>,
    pub request_id: Option<String>,
    pub request_trace_context: Option<adam_protocol::SessionTraceContext>,
    pub turn_policy: Option<TurnPolicy>,
}

impl SessionHandleMetadata {
    pub fn from_source(
        source: Option<&ChannelDeliverySource>,
        turn_policy: Option<TurnPolicy>,
    ) -> Self {
        match source {
            Some(source) => Self {
                accepted_deployment_id: source.accepted_deployment_id.clone(),
                channel_kind: Some(source.channel_kind.clone()),
                channel_name: Some(source.channel_name.clone()),
                request_id: source.request_id.clone(),
                request_trace_context: source.request_trace_context.clone(),
                turn_policy,
            },
            None => Self {
                turn_policy,
                ..Default::default()
            },
        }
    }

    fn delivery_source(&self) -> Option<ChannelDeliverySource> {
        match (&self.channel_kind, &self.channel_name) {
            (Some(kind), Some(name)) => Some(ChannelDeliverySource {
                accepted_deployment_id: self.accepted_deployment_id.clone(),
                channel_kind: kind.clone(),
                channel_name: name.clone(),
                request_id: self.request_id.clone(),
                request_trace_context: self.request_trace_context.clone(),
            }),
            _ => None,
        }
    }
}

/// A delivery's channel metadata, carrying the caller's delivery ID when it gave one.
fn delivery_metadata(
    handle: &SessionHandleMetadata,
    delivery_id: Option<&str>,
) -> Option<adam_protocol::ChannelDeliveryMetadata> {
    handle.delivery_source().map(|source| {
        let mut metadata = create_channel_delivery_metadata(&source);
        if let Some(id) = delivery_id {
            metadata.delivery_id = id.to_owned();
        }
        metadata
    })
}

/// Immutable-ID handle for one exact durable session.
#[derive(Clone)]
pub struct Session {
    pub id: String,
    runtime: SharedRuntime,
    metadata: Arc<SessionHandleMetadata>,
}

impl std::fmt::Debug for Session {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Session").field("id", &self.id).finish()
    }
}

impl Session {
    pub fn runtime(&self) -> &SharedRuntime {
        &self.runtime
    }

    /// The delivery's identity. A caller's own delivery ID (the deduplicated key a client can
    /// retry with) is the one its events carry in `meta.deliveryIds`, so the client can find the
    /// turn it started; without one, Adam mints an opaque ID.
    fn create_delivery(
        &self,
        delivery_id: Option<&str>,
    ) -> Option<adam_protocol::ChannelDeliveryMetadata> {
        delivery_metadata(&self.metadata, delivery_id)
    }

    /// Sends a message to this exact session ID without creating or following a replacement.
    pub async fn send(
        &self,
        message: impl Into<UserContent>,
        options: SessionSendOptions,
    ) -> Result<SessionSendCommandResult, BoxError> {
        let command = self.prepare_send_command(message, options)?;
        self.runtime.send_to_session(&self.id, command).await
    }

    fn prepare_send_command(
        &self,
        message: impl Into<UserContent>,
        options: SessionSendOptions,
    ) -> Result<SendCommand, BoxError> {
        adam_protocol::session::validate_delivery_idempotency_key(
            options.delivery.idempotency_key.as_deref(),
        )?;
        adam_protocol::validate_session_history(options.history.as_deref().unwrap_or_default())?;
        let delivery = self.create_delivery(options.delivery.delivery_id.as_deref());
        let caller = session_callback_to_turn_caller(
            options.delivery.callback.clone(),
            options.delivery.activity_observer.clone(),
        );
        let mut extra = JsonObject::new();
        attach_client_context(&mut extra, options.delivery.client_context.as_deref());
        let payload = DeliverPayload {
            message: Some(serialize_url_file_parts_in_message(message.into())),
            context: options.delivery.context.clone(),
            history: options.history.clone(),
            output_schema: options.delivery.output_schema.clone(),
            extra,
            ..Default::default()
        };
        let command = SendCommand {
            idempotency_key: options.delivery.idempotency_key.clone(),
            delivery_id: options.delivery.delivery_id.clone(),
            auth: Some(options.delivery.auth.clone()),
            caller,
            delivery,
            payload,
            request_id: self.metadata.request_id.clone(),
            turn_policy: Some(
                options
                    .turn_policy
                    .or(self.metadata.turn_policy)
                    .unwrap_or(DEFAULT_TURN_POLICY),
            ),
            task_delivery_policy: options.task_delivery_policy,
            title: options.title,
            ..Default::default()
        };
        Ok(command)
    }

    /// Answers pending input requests on this exact session ID.
    pub async fn respond(
        &self,
        input_responses: Vec<InputResponse>,
        options: SessionRespondOptions,
    ) -> Result<SessionSendCommandResult, BoxError> {
        let command = self.prepare_respond_command(input_responses, options)?;
        self.runtime.send_to_session(&self.id, command).await
    }

    fn prepare_respond_command(
        &self,
        input_responses: Vec<InputResponse>,
        options: SessionRespondOptions,
    ) -> Result<SendCommand, BoxError> {
        adam_protocol::session::validate_delivery_idempotency_key(
            options.idempotency_key.as_deref(),
        )?;
        if input_responses.is_empty() {
            return Err("respond() requires at least one input response.".into());
        }
        let validated = validate_input_responses(&input_responses)?;
        let caller = session_callback_to_turn_caller(
            options.callback.clone(),
            options.activity_observer.clone(),
        );
        let delivery = self.create_delivery(options.delivery_id.as_deref());
        let mut extra = JsonObject::new();
        attach_client_context(&mut extra, options.client_context.as_deref());
        let payload = DeliverPayload {
            input_responses: Some(validated),
            context: options.context.clone(),
            output_schema: options.output_schema.clone(),
            extra,
            ..Default::default()
        };
        let command = SendCommand {
            idempotency_key: options.idempotency_key.clone(),
            delivery_id: options.delivery_id.clone(),
            auth: Some(options.auth.clone()),
            caller,
            delivery,
            payload,
            request_id: self.metadata.request_id.clone(),
            ..Default::default()
        };
        Ok(command)
    }

    /// Requests cancellation of this exact session's active turn and optionally its owned tasks.
    pub async fn cancel(&self, options: CancelCommand) -> Result<CancelTurnResult, BoxError> {
        self.runtime.cancel_session(&self.id, options).await
    }

    /// Queues compaction on this exact session ID.
    pub async fn compact(&self) -> Result<CompactSessionResult, BoxError> {
        self.runtime.compact_session(&self.id).await
    }

    /// Queues a context clear on this exact session ID.
    pub async fn clear(&self) -> Result<ClearSessionResult, BoxError> {
        self.runtime.clear_session(&self.id).await
    }

    /// Terminally retires this exact session ID without replacing it.
    pub async fn end(
        &self,
        reason: Option<String>,
    ) -> Result<adam_protocol::EndSessionResult, BoxError> {
        self.runtime.reset_session(&self.id, reason).await
    }

    /// Compatibility entry point for ending this exact session ID.
    pub async fn reset(&self, reason: Option<String>) -> Result<ResetSessionResult, BoxError> {
        self.end(reason).await
    }

    /// Sends accepted work through the same validated command builder as legacy sends.
    pub async fn send_delivery(
        &self,
        message: impl Into<UserContent>,
        options: SessionSendOptions,
    ) -> Result<crate::delivery::Delivery, BoxError> {
        let command = self.prepare_send_command(message, options)?;
        let accepted = self
            .runtime
            .dispatch_delivery_session(&self.id, crate::delivery::DeliveryCommand::Send(command))
            .await?;
        self.accepted_delivery(accepted)
    }

    /// Answers published interactions while retaining the actual native responder identity.
    pub async fn respond_delivery(
        &self,
        responses: Vec<InputResponse>,
        options: SessionRespondOptions,
    ) -> Result<crate::delivery::Delivery, BoxError> {
        let command = self.prepare_respond_command(responses, options)?;
        let accepted = self
            .runtime
            .dispatch_delivery_session(&self.id, crate::delivery::DeliveryCommand::Respond(command))
            .await?;
        self.accepted_delivery(accepted)
    }

    fn accepted_delivery(
        &self,
        accepted: crate::delivery::AcceptedCommand,
    ) -> Result<crate::delivery::Delivery, BoxError> {
        if !accepted.receipt.belongs_to(&self.id) {
            return Err(adam_protocol::DeliveryReadError::ReceiptMismatch.into());
        }
        crate::delivery::create_delivery(accepted, self.runtime.clone())
    }

    /// Observes a retained receipt on this exact session without submitting more work.
    pub fn follow_delivery(
        &self,
        receipt: adam_protocol::DeliveryReceipt,
    ) -> Result<crate::delivery::Delivery, BoxError> {
        self.accepted_delivery(crate::delivery::AcceptedCommand {
            receipt,
            acknowledgement: None,
        })
    }

    /// Dispatches one typed control and returns its independently observable acceptance.
    pub async fn control_delivery(
        &self,
        action: crate::delivery::DeliveryControl,
        options: crate::delivery::DeliveryControlOptions,
    ) -> Result<crate::delivery::Delivery, BoxError> {
        adam_protocol::session::validate_delivery_idempotency_key(
            options.idempotency_key.as_deref(),
        )?;
        let delivery = self.create_delivery(options.delivery_id.as_deref());
        let command = crate::delivery::DeliveryCommand::Control {
            action,
            auth: options.auth,
            idempotency_key: options.idempotency_key,
            delivery_id: options.delivery_id,
            delivery,
        };
        let accepted = self
            .runtime
            .dispatch_delivery_session(&self.id, command)
            .await?;
        self.accepted_delivery(accepted)
    }

    pub async fn cancel_delivery(
        &self,
        target: crate::delivery::CancelTarget,
        task_id: Option<String>,
        tasks: Option<bool>,
        options: crate::delivery::DeliveryControlOptions,
    ) -> Result<crate::delivery::Delivery, BoxError> {
        self.control_delivery(
            crate::delivery::DeliveryControl::Cancel {
                target,
                task_id,
                tasks,
            },
            options,
        )
        .await
    }

    pub async fn clear_delivery(
        &self,
        options: crate::delivery::DeliveryControlOptions,
    ) -> Result<crate::delivery::Delivery, BoxError> {
        self.control_delivery(crate::delivery::DeliveryControl::Clear, options)
            .await
    }

    pub async fn compact_delivery(
        &self,
        options: crate::delivery::DeliveryControlOptions,
    ) -> Result<crate::delivery::Delivery, BoxError> {
        self.control_delivery(crate::delivery::DeliveryControl::Compact, options)
            .await
    }

    pub async fn end_delivery(
        &self,
        reason: Option<String>,
        options: crate::delivery::DeliveryControlOptions,
    ) -> Result<crate::delivery::Delivery, BoxError> {
        self.control_delivery(crate::delivery::DeliveryControl::End { reason }, options)
            .await
    }

    pub async fn get_session_lines(
        &self,
        options: crate::delivery::SessionLineReadOptions,
    ) -> Result<crate::delivery::SessionLineStream, BoxError> {
        self.runtime.get_session_lines(&self.id, options).await
    }
    pub async fn get_session_line_tail(&self) -> Result<i64, BoxError> {
        self.runtime.get_session_line_tail(&self.id).await
    }

    /// Reads retained history in its original decoded-record cursor namespace.
    pub async fn get_current_history_snapshot(
        &self,
        start_index: Option<i64>,
    ) -> Result<crate::runtime::CurrentHistorySnapshot, BoxError> {
        self.runtime
            .get_current_history_snapshot(&self.id, start_index)
            .await
    }

    /// Follows retained history without registering modern delivery publication.
    pub async fn get_current_history_follow(
        &self,
        start_index: Option<i64>,
    ) -> Result<crate::delivery::SessionLineStream, BoxError> {
        self.runtime
            .get_current_history_follow(&self.id, start_index)
            .await
    }

    /// Reads the exact original committed slot used to prove a recorded child relationship.
    pub async fn get_session_history_record(
        &self,
        position: u64,
    ) -> Result<Option<adam_protocol::JsonValue>, BoxError> {
        self.runtime
            .get_session_history_record(&self.id, position)
            .await
    }

    pub async fn get_event_stream(
        &self,
        options: GetEventStreamOptions,
    ) -> Result<EventStream, BoxError> {
        self.runtime.get_event_stream(&self.id, options).await
    }

    pub async fn get_stream_tail_index(&self) -> Result<i64, BoxError> {
        self.runtime.get_stream_tail_index(&self.id).await
    }

    pub async fn get_event_snapshot(
        &self,
        options: GetEventStreamOptions,
    ) -> Result<EventStream, BoxError> {
        self.runtime.get_event_snapshot(&self.id, options).await
    }
}

/// Validates input responses through the wire schema (`parseInputResponses`).
pub fn validate_input_responses(
    responses: &[InputResponse],
) -> Result<Vec<InputResponse>, BoxError> {
    let value = serde_json::to_value(responses)?;
    Ok(parse_input_responses(&value)?)
}

/// Creates a fixed-ID session handle (`createSession`).
pub fn create_session(
    id: impl Into<String>,
    runtime: SharedRuntime,
    metadata: SessionHandleMetadata,
) -> Session {
    Session {
        id: id.into(),
        runtime,
        metadata: Arc::new(metadata),
    }
}

/// Attaches an I/O-free handle to one exact durable session ID.
pub type AttachSessionFn = Arc<dyn Fn(&str) -> Session + Send + Sync>;

/// Builds an I/O-free factory for fixed session-ID handles (`createAttachSessionFn`).
pub fn create_attach_session_fn(
    runtime: SharedRuntime,
    metadata: SessionHandleMetadata,
) -> AttachSessionFn {
    let metadata = Arc::new(metadata);
    Arc::new(move |session_id| Session {
        id: session_id.to_string(),
        runtime: runtime.clone(),
        metadata: metadata.clone(),
    })
}

/// Continuation address of the live session, with `alias()` for channels that need to add an
/// address mid-turn (Slack adopts its first post's `ts` as the thread root).
#[derive(Clone)]
pub struct SessionContinuation {
    /// Channel-local token (namespace stripped).
    pub token: String,
    current_token: String,
    ctx: SharedContext,
}

impl std::fmt::Debug for SessionContinuation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionContinuation")
            .field("token", &self.token)
            .finish()
    }
}

impl SessionContinuation {
    /// Selects a new current address and records it so the runtime can add its hook to the
    /// session inbox at the next step boundary. Previously claimed addresses remain active.
    pub fn alias(&self, raw_token: &str) -> Result<(), BoxError> {
        if raw_token.is_empty() {
            return Err("A session alias requires a nonempty token.".into());
        }
        let token = namespace_continuation_token(&self.current_token, raw_token)?;
        if self.current_token == token {
            return Ok(());
        }
        let mut guard = self.ctx.lock();
        let current = self.current_token.clone();
        guard.update(&CONTINUATION_HOOK_TOKENS_KEY, |claimed| {
            let mut tokens = claimed.cloned().unwrap_or_else(|| vec![current.clone()]);
            if !tokens.contains(&token) {
                tokens.push(token.clone());
            }
            tokens
        });
        guard.set(&CONTINUATION_TOKEN_KEY, token);
        Ok(())
    }
}

/// Live handle to the current session, exposed on `ctx.session` to `deliver` and event
/// handlers. Read-only fields resolve through the active context so they reflect updates made
/// by other handlers within the same step.
#[derive(Clone)]
pub struct SessionHandle {
    ctx: SharedContext,
}

impl std::fmt::Debug for SessionHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionHandle")
            .field("id", &self.id())
            .finish()
    }
}

impl SessionHandle {
    /// The pending request a typed reply addresses, without exposing native approval state.
    pub fn next_prompt(&self) -> Result<Option<adam_protocol::InputRequest>, BoxError> {
        crate::next_prompt::next_prompt(&*self.ctx.lock())
    }

    pub fn id(&self) -> String {
        self.ctx
            .lock()
            .get(&SESSION_ID_KEY)
            .cloned()
            .unwrap_or_default()
    }

    pub fn auth(&self) -> SessionAuth {
        let guard = self.ctx.lock();
        SessionAuth {
            current: guard.get(&AUTH_KEY).cloned().flatten(),
            initiator: guard.get(&INITIATOR_AUTH_KEY).cloned().flatten(),
        }
    }

    pub fn continuation(&self) -> Option<SessionContinuation> {
        let current_token = self.ctx.lock().get(&CONTINUATION_TOKEN_KEY).cloned()?;
        if current_token.is_empty() {
            return None;
        }
        Some(SessionContinuation {
            token: to_channel_local_continuation_token(&current_token).to_string(),
            current_token,
            ctx: self.ctx.clone(),
        })
    }

    pub fn context(&self) -> &SharedContext {
        &self.ctx
    }
}

/// Builds a live [`SessionHandle`] backed by the active context (`buildSessionHandle`).
pub fn build_session_handle(ctx: SharedContext) -> SessionHandle {
    SessionHandle { ctx }
}

fn namespace_continuation_token(current_token: &str, raw_token: &str) -> Result<String, BoxError> {
    match current_token.find(':') {
        Some(index) if index > 0 => Ok(format!("{}{raw_token}", &current_token[..=index])),
        _ => Err("Cannot set session continuation token without an existing namespaced continuation token. Start the session with a placeholder continuationToken.".into()),
    }
}

/// Converts validated public callback metadata into runtime turn routing
/// (`sessionCallbackToTurnCaller`).
pub fn session_callback_to_turn_caller(
    callback: Option<SessionCallback>,
    activity_observer: Option<ActivityObserverConfig>,
) -> Option<TurnCaller> {
    callback.map(|callback| TurnCaller {
        activity_observer,
        call_id: callback.call_id,
        reply_to: TurnReplyTo::Callback {
            token: callback.token,
            url: callback.url,
        },
        subagent_name: callback.subagent_name,
        task_id: callback.task_id,
    })
}

#[cfg(test)]
#[path = "session_tests.rs"]
mod eve_session_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use adam_context::{ContextContainer, share};

    #[test]
    fn session_handle_reads_context_and_aliases_continuations() {
        let mut container = ContextContainer::new();
        container.set(&SESSION_ID_KEY, "sess_1".to_string());
        container.set(&AUTH_KEY, None);
        container.set(&CONTINUATION_TOKEN_KEY, "slack:thread-1".to_string());
        let ctx = share(container);
        let handle = build_session_handle(ctx.clone());
        assert_eq!(handle.id(), "sess_1");
        assert_eq!(handle.auth(), SessionAuth::default());
        let continuation = handle.continuation().unwrap();
        assert_eq!(continuation.token, "thread-1");
        continuation.alias("thread-2").unwrap();
        continuation.alias("thread-2").unwrap();
        let guard = ctx.lock();
        assert_eq!(
            guard.get(&CONTINUATION_TOKEN_KEY).unwrap(),
            "slack:thread-2"
        );
        assert_eq!(
            guard.get(&CONTINUATION_HOOK_TOKENS_KEY).unwrap(),
            &vec!["slack:thread-1".to_string(), "slack:thread-2".to_string()]
        );
    }

    #[test]
    fn events_carry_the_callers_delivery_id() {
        let source = ChannelDeliverySource {
            channel_kind: "http".into(),
            channel_name: "eve".into(),
            ..Default::default()
        };
        let handle = SessionHandleMetadata::from_source(Some(&source), None);
        let given = delivery_metadata(&handle, Some("eve:browser:eve:op:abc")).unwrap();
        assert_eq!(given.delivery_id, "eve:browser:eve:op:abc");
        assert_eq!(given.channel_name, "eve");
        let minted = delivery_metadata(&handle, None).unwrap();
        assert_ne!(minted.delivery_id, given.delivery_id);
        assert!(delivery_metadata(&SessionHandleMetadata::default(), Some("x")).is_none());
    }

    #[test]
    fn alias_requires_a_namespaced_token() {
        let mut container = ContextContainer::new();
        container.set(&CONTINUATION_TOKEN_KEY, "plain".to_string());
        let handle = build_session_handle(share(container));
        let continuation = handle.continuation().unwrap();
        assert!(continuation.alias("x").is_err());
        assert!(continuation.alias("").is_err());
    }
}
