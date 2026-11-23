//! Request-scoped `from` / `resolveSession` operations (`channel/channel-operations.ts`).

use std::sync::Arc;

use adam_protocol::TaskDeliveryPolicy;
use adam_protocol::{
    CancelTurnResult, ClearSessionResult, CompactSessionResult, InputResponse, JsonObject,
    ResetSessionResult, RunMode, SessionAuthContext, SessionCallback, TurnPolicy, UserContent,
};

use crate::BoxError;
use crate::BoxFuture;
use crate::channel_address::{
    ChannelAddress, ChannelAddressDeliveryOptions, ChannelAddressInput, create_channel_address_fn,
};
use crate::send_input::{SendInput, SendPayload};
use crate::session::{Session, validate_input_responses};

/// Options for sending a message from a channel-local continuation address.
#[derive(Clone, Debug, Default)]
pub struct ChannelSendOptions {
    pub history: Option<Vec<adam_protocol::SessionHistoryMessage>>,
    /// What the person typed when `message` adds speaker attribution or other model context.
    pub answer_text: Option<String>,
    pub idempotency_key: Option<String>,
    pub auth: Option<SessionAuthContext>,
    pub callback: Option<SessionCallback>,
    pub context: Option<Vec<String>>,
    pub initiator_auth: Option<Option<SessionAuthContext>>,
    pub mode: Option<RunMode>,
    pub output_schema: Option<JsonObject>,
    pub title: Option<String>,
    pub turn_policy: Option<TurnPolicy>,
    /// Updates the session policy; omission preserves it. New sessions default to `auto`,
    /// schedules to `cohort`.
    pub task_delivery_policy: Option<TaskDeliveryPolicy>,
    /// Initial state, required when the channel declares state.
    pub state: Option<JsonObject>,
}

impl ChannelSendOptions {
    pub fn with_auth(auth: Option<SessionAuthContext>) -> Self {
        Self {
            auth,
            ..Default::default()
        }
    }
}

/// Options for answering pending input requests at an existing continuation address.
#[derive(Clone, Debug, Default)]
pub struct ChannelRespondOptions {
    pub idempotency_key: Option<String>,
    pub auth: Option<SessionAuthContext>,
    pub context: Option<Vec<String>>,
    pub output_schema: Option<JsonObject>,
    pub state: Option<JsonObject>,
}

impl From<ChannelSendOptions> for ChannelAddressDeliveryOptions {
    fn from(options: ChannelSendOptions) -> Self {
        ChannelAddressDeliveryOptions {
            idempotency_key: options.idempotency_key,
            auth: options.auth,
            callback: options.callback,
            initiator_auth: options.initiator_auth,
            mode: options.mode,
            title: options.title,
            turn_policy: options.turn_policy,
            task_delivery_policy: options.task_delivery_policy,
            state: options.state,
        }
    }
}

impl From<ChannelRespondOptions> for ChannelAddressDeliveryOptions {
    fn from(options: ChannelRespondOptions) -> Self {
        ChannelAddressDeliveryOptions {
            idempotency_key: options.idempotency_key,
            auth: options.auth,
            state: options.state,
            ..Default::default()
        }
    }
}

/// Dynamic handle for whichever session currently owns one channel-local address.
#[derive(Clone, Debug)]
pub struct ChannelSource {
    bound: ChannelAddress,
}

impl ChannelSource {
    pub fn address(&self) -> &ChannelAddress {
        &self.bound
    }

    /// Starts or resumes a turn with a user message. May create a session.
    pub async fn send(
        &self,
        message: impl Into<UserContent>,
        options: ChannelSendOptions,
    ) -> Result<Session, BoxError> {
        let mut payload = SendPayload {
            context: options.context.clone(),
            history: options.history.clone(),
            message: Some(message.into()),
            output_schema: options.output_schema.clone(),
            ..Default::default()
        };
        adam_protocol::attach_input_text(&mut payload.extra, options.answer_text.as_deref());
        self.bound.deliver(payload, options.into()).await
    }

    /// Accepts one turn and returns its independently readable runtime receipt.
    pub async fn send_delivery(
        &self,
        message: impl Into<UserContent>,
        options: ChannelSendOptions,
    ) -> Result<crate::delivery::Delivery, BoxError> {
        let mut payload = SendPayload {
            context: options.context.clone(),
            history: options.history.clone(),
            message: Some(message.into()),
            output_schema: options.output_schema.clone(),
            ..Default::default()
        };
        adam_protocol::attach_input_text(&mut payload.extra, options.answer_text.as_deref());
        self.bound.deliver_delivery(payload, options.into()).await
    }

    /// Answers pending input requests. Never creates a session.
    pub async fn respond(
        &self,
        input_responses: Vec<InputResponse>,
        options: ChannelRespondOptions,
    ) -> Result<Session, BoxError> {
        if input_responses.is_empty() {
            return Err("respond() requires at least one input response.".into());
        }
        let validated = validate_input_responses(&input_responses)?;
        let payload = SendPayload {
            context: options.context.clone(),
            input_responses: Some(validated),
            output_schema: options.output_schema.clone(),
            ..Default::default()
        };
        self.bound.deliver(payload, options.into()).await
    }

    /// Cooperatively cancels the active turn without creating a session.
    pub async fn cancel(&self, turn_id: Option<String>) -> Result<CancelTurnResult, BoxError> {
        self.bound.cancel(turn_id).await
    }

    /// Queues context compaction without creating a session.
    pub async fn compact(&self) -> Result<CompactSessionResult, BoxError> {
        self.bound.compact().await
    }

    /// Clears model-message history without creating a session.
    pub async fn clear(&self) -> Result<ClearSessionResult, BoxError> {
        self.bound.clear().await
    }

    /// Retires the current owner without creating a replacement.
    pub async fn end(
        &self,
        reason: Option<String>,
    ) -> Result<adam_protocol::EndSessionResult, BoxError> {
        self.bound.end(reason).await
    }

    /// Compatibility entry point for ending the current owner.
    pub async fn reset(&self, reason: Option<String>) -> Result<ResetSessionResult, BoxError> {
        self.end(reason).await
    }

    /// Permissive transport delivery retained below public authoring surfaces
    /// (`INTERNAL_CHANNEL_DELIVER`).
    pub async fn internal_deliver(
        &self,
        payload: impl Into<SendInput>,
        options: ChannelAddressDeliveryOptions,
    ) -> Result<Session, BoxError> {
        self.bound.deliver(payload, options).await
    }
}

/// Binds a raw channel-local continuation address to its current-owner operations.
pub type ChannelFrom = Arc<dyn Fn(&str) -> Result<ChannelSource, BoxError> + Send + Sync>;

/// Snapshots the session currently owning a channel-local continuation address.
pub type ChannelResolveSession =
    Arc<dyn Fn(&str) -> BoxFuture<'static, Result<Option<Session>, BoxError>> + Send + Sync>;

/// Continuation operations passed to an authored channel's proactive `receive` hook.
#[derive(Clone)]
pub struct ChannelReceiveContext {
    pub from: ChannelFrom,
    pub resolve_session: ChannelResolveSession,
    delivery_publication_supported: bool,
}

impl ChannelReceiveContext {
    /// Refuses an unsupported observation contract before an authored receive hook can act.
    pub fn require_delivery_publication(&self) -> Result<(), BoxError> {
        if self.delivery_publication_supported {
            Ok(())
        } else {
            Err(crate::delivery::DeliveryRuntimeError::UnsupportedProfile.into())
        }
    }
    pub fn from(&self, address: &str) -> Result<ChannelSource, BoxError> {
        (self.from)(address)
    }
    pub async fn resolve_session(&self, address: &str) -> Result<Option<Session>, BoxError> {
        (self.resolve_session)(address).await
    }
}

/// Creates request-scoped channel operations backed by continuation dispatch
/// (`createChannelOperations`).
pub fn create_channel_operations(input: ChannelAddressInput) -> ChannelReceiveContext {
    let delivery_publication_supported = input.runtime.supports_delivery_publication();
    let channel_address = create_channel_address_fn(input);
    let from_factory = channel_address.clone();
    let from: ChannelFrom = Arc::new(move |address| {
        Ok(ChannelSource {
            bound: from_factory(address)?,
        })
    });
    let resolve_session: ChannelResolveSession = Arc::new(move |address| {
        let bound = channel_address(address);
        Box::pin(async move { bound?.resolve_session().await })
    });
    ChannelReceiveContext {
        from,
        resolve_session,
        delivery_publication_supported,
    }
}

#[cfg(test)]
#[path = "channel_operations_tests.rs"]
mod eve_channel_operations_tests;
