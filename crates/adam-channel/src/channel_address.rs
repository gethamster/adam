//! Channel-local continuation addresses (`channel/channel-address.ts`).

use std::sync::Arc;

use adam_protocol::inbox::is_reserved_session_command_token;
use adam_protocol::{
    CancelCommand, CancelTurnResult, ClearSessionResult, CompactSessionResult, DEFAULT_TURN_POLICY,
    DeliverPayload, InputResponse, JsonObject, ResetSessionResult, RunMode, SendCommand,
    SessionAuthContext, SessionCallback, SessionCapabilities, SessionSendCommandResult, TurnPolicy,
    UserContent,
};

use crate::BoxError;
use crate::adapter::ChannelAdapter;
use crate::delivery_metadata::{ChannelDeliverySource, create_channel_delivery_metadata};
use crate::runtime::{RunInput, RunInputMessage, RuntimeExt, SharedRuntime};
use crate::send_input::{
    SendInput, SendPayload, normalize_send_input, serialize_url_file_parts_in_optional_message,
};
use crate::session::{
    Session, SessionHandleMetadata, create_session, session_callback_to_turn_caller,
};

/// Delivery options for a channel address whose continuation token is already bound.
#[derive(Clone, Debug, Default)]
pub struct ChannelAddressDeliveryOptions {
    pub auth: Option<SessionAuthContext>,
    pub callback: Option<SessionCallback>,
    /// `Some(None)` forwards an anonymous initiator; `None` defaults to `auth`.
    pub initiator_auth: Option<Option<SessionAuthContext>>,
    pub mode: Option<RunMode>,
    pub title: Option<String>,
    pub turn_policy: Option<TurnPolicy>,
    /// Initial adapter state merged over the channel's declared state when a session is created.
    pub state: Option<JsonObject>,
}

impl ChannelAddressDeliveryOptions {
    pub fn with_auth(auth: Option<SessionAuthContext>) -> Self {
        Self {
            auth,
            ..Default::default()
        }
    }
}

/// Dynamic handle for whichever durable session currently owns one channel-local address. Only
/// `send` / `deliver` may create a session when the address is unowned.
#[derive(Clone)]
pub struct ChannelAddress {
    pub continuation_token: String,
    namespaced_token: String,
    adapter: ChannelAdapter,
    channel_name: String,
    metadata: Option<ChannelDeliverySource>,
    runtime: SharedRuntime,
    turn_policy: Option<TurnPolicy>,
}

impl std::fmt::Debug for ChannelAddress {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChannelAddress")
            .field("continuation_token", &self.continuation_token)
            .field("channel_name", &self.channel_name)
            .finish()
    }
}

/// Inputs for [`create_channel_address`] / [`create_channel_address_fn`].
#[derive(Clone)]
pub struct ChannelAddressInput {
    pub adapter: ChannelAdapter,
    pub channel_name: String,
    pub metadata: Option<ChannelDeliverySource>,
    pub runtime: SharedRuntime,
    pub turn_policy: Option<TurnPolicy>,
}

/// Creates one channel address backed by the runtime's continuation dispatch primitive.
pub fn create_channel_address(
    input: &ChannelAddressInput,
    continuation_token: &str,
) -> Result<ChannelAddress, BoxError> {
    let namespaced_token = format!("{}:{continuation_token}", input.channel_name);
    if is_reserved_session_command_token(&namespaced_token) {
        return Err(format!(
            "Channel address \"{namespaced_token}\" uses eve's reserved session namespace."
        )
        .into());
    }
    Ok(ChannelAddress {
        continuation_token: continuation_token.to_string(),
        namespaced_token,
        adapter: input.adapter.clone(),
        channel_name: input.channel_name.clone(),
        metadata: input.metadata.clone(),
        runtime: input.runtime.clone(),
        turn_policy: input.turn_policy,
    })
}

/// Factory for binding a route-local continuation token to a [`ChannelAddress`].
pub type ChannelAddressFn = Arc<dyn Fn(&str) -> Result<ChannelAddress, BoxError> + Send + Sync>;

/// Builds a request-scoped factory for channel addresses on one authored channel.
pub fn create_channel_address_fn(input: ChannelAddressInput) -> ChannelAddressFn {
    Arc::new(move |continuation_token| create_channel_address(&input, continuation_token))
}

impl ChannelAddress {
    pub fn namespaced_token(&self) -> &str {
        &self.namespaced_token
    }

    fn session_metadata(&self) -> SessionHandleMetadata {
        SessionHandleMetadata::from_source(self.metadata.as_ref(), self.turn_policy)
    }

    fn session(&self, session_id: &str) -> Session {
        create_session(session_id, self.runtime.clone(), self.session_metadata())
    }

    /// Delivers a payload to the current owner, creating a session when the address is unowned.
    pub async fn deliver(
        &self,
        send_input: impl Into<SendInput>,
        options: ChannelAddressDeliveryOptions,
    ) -> Result<Session, BoxError> {
        let delivery = self.metadata.as_ref().map(create_channel_delivery_metadata);
        let payload = normalize_send_input(send_input);
        let caller = session_callback_to_turn_caller(options.callback.clone(), None);
        let message = serialize_url_file_parts_in_optional_message(payload.message.clone());
        let command = SendCommand {
            auth: Some(options.auth.clone()),
            caller,
            delivery: delivery.clone(),
            payload: DeliverPayload {
                input_responses: payload.input_responses.clone(),
                message: message.clone(),
                context: payload.context.clone(),
                output_schema: payload.output_schema.clone(),
                task: None,
                extra: payload.extra.clone(),
            },
            request_id: self.metadata.as_ref().and_then(|m| m.request_id.clone()),
            turn_policy: if payload.message.is_none() {
                None
            } else {
                Some(
                    options
                        .turn_policy
                        .or(self.turn_policy)
                        .unwrap_or(DEFAULT_TURN_POLICY),
                )
            },
            ..Default::default()
        };

        let result = self
            .runtime
            .send_to_continuation(&self.namespaced_token, command.clone())
            .await?;
        if let SessionSendCommandResult::Accepted { session_id, .. } = result {
            return Ok(self.session(&session_id));
        }
        if payload
            .input_responses
            .as_ref()
            .is_some_and(|responses| !responses.is_empty())
        {
            return Err(
                "Cannot deliver inputResponses — the target session was not found via continuation token."
                    .into(),
            );
        }

        let adapter = match &options.state {
            None => self.adapter.clone(),
            Some(state) => self.adapter.merge_state(state),
        };
        let capabilities = match options.mode {
            Some(RunMode::Task) => None,
            _ => Some(SessionCapabilities {
                request_input: Some(true),
            }),
        };
        let mut run_input = RunInput::new(
            adapter,
            options.auth.clone(),
            RunInputMessage {
                context: payload.context.clone(),
                message: Some(message.unwrap_or_else(|| UserContent::text(""))),
                output_schema: payload.output_schema.clone(),
                client_context: None,
            },
            options.mode.unwrap_or(RunMode::Conversation),
        );
        run_input.capabilities = capabilities;
        run_input.callback = options.callback.clone();
        run_input.channel_name = Some(self.channel_name.clone());
        run_input.continuation_conflict_command = Some(command);
        run_input.continuation_token = Some(self.namespaced_token.clone());
        run_input.delivery = delivery;
        run_input.initiator_auth = options.initiator_auth.clone();
        run_input.request_id = self.metadata.as_ref().and_then(|m| m.request_id.clone());
        run_input.title = options.title.clone();
        let handle = self.runtime.create_session(run_input).await?;
        Ok(self.session(&handle.session_id))
    }

    pub async fn send(
        &self,
        message: impl Into<UserContent>,
        options: ChannelAddressDeliveryOptions,
    ) -> Result<Session, BoxError> {
        self.deliver(
            SendPayload {
                message: Some(message.into()),
                ..Default::default()
            },
            options,
        )
        .await
    }

    pub async fn respond(
        &self,
        input_responses: Vec<InputResponse>,
        options: ChannelAddressDeliveryOptions,
    ) -> Result<Session, BoxError> {
        if input_responses.is_empty() {
            return Err("respond() requires at least one input response.".into());
        }
        self.deliver(
            SendPayload {
                input_responses: Some(input_responses),
                ..Default::default()
            },
            options,
        )
        .await
    }

    pub async fn cancel(&self, turn_id: Option<String>) -> Result<CancelTurnResult, BoxError> {
        self.runtime
            .cancel_continuation(
                &self.namespaced_token,
                CancelCommand {
                    turn_id,
                    ..Default::default()
                },
            )
            .await
    }

    pub async fn compact(&self) -> Result<CompactSessionResult, BoxError> {
        self.runtime
            .compact_continuation(&self.namespaced_token)
            .await
    }

    pub async fn clear(&self) -> Result<ClearSessionResult, BoxError> {
        self.runtime
            .clear_continuation(&self.namespaced_token)
            .await
    }

    pub async fn reset(&self, reason: Option<String>) -> Result<ResetSessionResult, BoxError> {
        self.runtime
            .reset_continuation(&self.namespaced_token, reason)
            .await
    }

    /// Snapshots the session currently owning this address.
    pub async fn resolve_session(&self) -> Result<Option<Session>, BoxError> {
        Ok(self
            .runtime
            .resolve_continuation(&self.namespaced_token)
            .await?
            .map(|owner| self.session(&owner.session_id)))
    }
}
