//! Channel-local continuation addresses (`channel/channel-address.ts`).

use std::sync::Arc;

use adam_protocol::TaskDeliveryPolicy;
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
    pub idempotency_key: Option<String>,
    pub auth: Option<SessionAuthContext>,
    pub callback: Option<SessionCallback>,
    /// `Some(None)` forwards an anonymous initiator; `None` defaults to `auth`.
    pub initiator_auth: Option<Option<SessionAuthContext>>,
    pub mode: Option<RunMode>,
    pub title: Option<String>,
    pub turn_policy: Option<TurnPolicy>,
    /// Updates the session policy; omission preserves it. New sessions default to `auto`,
    /// schedules to `cohort`.
    pub task_delivery_policy: Option<TaskDeliveryPolicy>,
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
    task_delivery_policy: Option<TaskDeliveryPolicy>,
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
    pub task_delivery_policy: Option<TaskDeliveryPolicy>,
}

/// Namespaces a channel-local continuation token to the channel it belongs to
/// (`${channelName}:${continuationToken}` in eve), so a token minted on one channel (an
/// eve-channel `operationId` hash, a Slack thread id, …) can never collide with the same literal
/// token minted on another. Both sides of a continuation address — the dispatcher that stamps it
/// onto a new session and `resolveSession`'s pre-check for an existing owner — must apply this
/// same namespacing to agree on one physical hook token.
pub fn namespace_continuation_token(channel_name: &str, continuation_token: &str) -> String {
    format!("{channel_name}:{continuation_token}")
}

/// Creates one channel address backed by the runtime's continuation dispatch primitive.
pub fn create_channel_address(
    input: &ChannelAddressInput,
    continuation_token: &str,
) -> Result<ChannelAddress, BoxError> {
    let namespaced_token = namespace_continuation_token(&input.channel_name, continuation_token);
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
        task_delivery_policy: input.task_delivery_policy,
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
        adam_protocol::session::validate_delivery_idempotency_key(
            options.idempotency_key.as_deref(),
        )?;
        let delivery = self.metadata.as_ref().map(create_channel_delivery_metadata);
        let payload = normalize_send_input(send_input);
        let caller = session_callback_to_turn_caller(options.callback.clone(), None);
        let message = serialize_url_file_parts_in_optional_message(payload.message.clone());
        let task_delivery_policy = options.task_delivery_policy.or(self.task_delivery_policy);
        let command = SendCommand {
            idempotency_key: options.idempotency_key.clone(),
            task_delivery_policy,
            auth: Some(options.auth.clone()),
            caller,
            delivery: delivery.clone(),
            payload: DeliverPayload {
                approval_response_source_id: None,
                input_responses: payload.input_responses.clone(),
                message: message.clone(),
                context: payload.context.clone(),
                output_schema: payload.output_schema.clone(),
                task: None,
                state: options.state.clone(),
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
        match result {
            SessionSendCommandResult::Accepted { session_id, .. } => {
                return Ok(self.session(&session_id));
            }
            SessionSendCommandResult::SessionNotActive { retryable }
                if payload
                    .input_responses
                    .as_ref()
                    .is_some_and(|responses| !responses.is_empty()) =>
            {
                // The native protocol treats only Some(true) as session_not_ready. Legacy
                // None is the terminal inactive result, as used by WorkflowSessionRuntime.
                return Err(Box::new(
                    crate::inactive_prompt::SessionNotActiveError::new(retryable == Some(true)),
                ));
            }
            SessionSendCommandResult::SessionNotActive { .. } => {}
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
        // Dynamic resolvers gated on `ctx.channel.metadata` (e.g. `session.started` tools
        // narrowed to one channel `topic`, as `agent/tools/dynamic-callback-identity.rs` does in
        // the `agent-tools` fixture) need this projected here, at session creation, since
        // `session.started` resolvers run once and their result is cached for the session's
        // whole lifetime — a later turn computing it correctly would be too late.
        let channel_metadata = Some(
            crate::instrumentation::build_channel_instrumentation_projection(
                crate::instrumentation::ChannelInstrumentationInput {
                    adapter: &adapter,
                    channel_name: Some(&self.channel_name),
                    existing_kind: None,
                },
            ),
        );
        let mut run_input = RunInput::new(
            adapter,
            options.auth.clone(),
            RunInputMessage {
                input_text: adam_protocol::read_input_text(&payload.extra),
                context: payload.context.clone(),
                message: Some(message.unwrap_or_else(|| UserContent::text(""))),
                output_schema: payload.output_schema.clone(),
                client_context: None,
                state: options.state.clone(),
            },
            options.mode.unwrap_or(RunMode::Conversation),
        );
        run_input.idempotency_key = options.idempotency_key.clone();
        run_input.task_delivery_policy = task_delivery_policy;
        run_input.capabilities = capabilities;
        run_input.callback = options.callback.clone();
        run_input.channel_metadata = channel_metadata;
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

    /// Retires this address's current owner without creating a replacement.
    pub async fn end(
        &self,
        reason: Option<String>,
    ) -> Result<adam_protocol::EndSessionResult, BoxError> {
        self.runtime
            .reset_continuation(&self.namespaced_token, reason)
            .await
    }

    /// Compatibility entry point for ending this address's current owner.
    pub async fn reset(&self, reason: Option<String>) -> Result<ResetSessionResult, BoxError> {
        self.end(reason).await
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

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use adam_protocol::{
        GetEventStreamOptions, JsonValue, SessionCommand, SessionCommandResult,
        SessionSendCommandResult,
    };
    use async_trait::async_trait;

    use super::*;
    use crate::adapter::ChannelAdapter;
    use crate::runtime::{EventStream, ResolvedContinuation, RunHandle, Runtime};

    /// Records every command dispatched to an already-owned continuation token and always
    /// answers as if a session already owns it, so `deliver` never falls through to
    /// `create_session`.
    #[derive(Default)]
    struct RecordingRuntime {
        received: Mutex<Vec<SessionCommand>>,
    }

    #[async_trait]
    impl Runtime for RecordingRuntime {
        async fn create_session(&self, _input: RunInput) -> Result<RunHandle, BoxError> {
            unreachable!("the existing-session branch must not create a new session")
        }

        async fn dispatch_continuation(
            &self,
            _continuation_token: &str,
            command: SessionCommand,
        ) -> Result<SessionCommandResult, BoxError> {
            self.received.lock().unwrap().push(command);
            Ok(SessionCommandResult::Send(
                SessionSendCommandResult::Accepted {
                    receipt: None,
                    session_id: "sess_existing".to_string(),
                    delivery_id: None,
                },
            ))
        }

        async fn dispatch_session(
            &self,
            _session_id: &str,
            _command: SessionCommand,
        ) -> Result<SessionCommandResult, BoxError> {
            unreachable!("not exercised by this test")
        }

        async fn resolve_continuation(
            &self,
            _continuation_token: &str,
        ) -> Result<Option<ResolvedContinuation>, BoxError> {
            unreachable!("not exercised by this test")
        }

        async fn get_event_stream(
            &self,
            _session_id: &str,
            _options: GetEventStreamOptions,
        ) -> Result<EventStream, BoxError> {
            unreachable!("not exercised by this test")
        }

        async fn get_stream_tail_index(&self, _session_id: &str) -> Result<i64, BoxError> {
            unreachable!("not exercised by this test")
        }
    }

    fn state_patch() -> JsonObject {
        let mut patch = JsonObject::new();
        patch.insert(
            "pendingApprovalCards".to_string(),
            JsonValue::String("req-1".to_string()),
        );
        patch
    }

    #[tokio::test]
    async fn deliver_forwards_the_state_patch_to_an_existing_session() {
        let recorder = Arc::new(RecordingRuntime::default());
        let runtime: SharedRuntime = recorder.clone();
        let input = ChannelAddressInput {
            task_delivery_policy: None,
            adapter: ChannelAdapter::bare("teams"),
            channel_name: "teams".to_string(),
            metadata: None,
            runtime,
            turn_policy: None,
        };
        let address = create_channel_address(&input, "thread-1").unwrap();

        let options = ChannelAddressDeliveryOptions {
            auth: None,
            idempotency_key: Some("existing-key".into()),
            state: Some(state_patch()),
            ..Default::default()
        };
        let session = address
            .respond(
                vec![adam_protocol::InputResponse {
                    request_id: "req-1".to_string(),
                    text: None,
                    option_id: Some("approve".to_string()),
                }],
                options,
            )
            .await
            .expect("existing session accepts the delivery");
        assert_eq!(session.id, "sess_existing");

        let received = recorder.received.lock().unwrap();
        assert_eq!(received.len(), 1);
        let SessionCommand::Send(sent) = &received[0] else {
            panic!("expected a send command, got {:?}", received[0]);
        };
        assert_eq!(sent.idempotency_key.as_deref(), Some("existing-key"));
        assert_eq!(
            sent.payload.state,
            Some(state_patch()),
            "the adapter-state patch must reach the existing session's send command, \
             not only the branch that creates a new one"
        );
    }

    /// Records the `RunInput` passed to `create_session` (the new-session branch, unlike
    /// `RecordingRuntime` above which always short-circuits into the existing-session branch).
    #[derive(Default)]
    struct NewSessionRuntime {
        created: Mutex<Vec<RunInput>>,
    }

    #[async_trait]
    impl Runtime for NewSessionRuntime {
        async fn create_session(&self, input: RunInput) -> Result<RunHandle, BoxError> {
            self.created.lock().unwrap().push(input);
            Ok(RunHandle {
                session_id: "sess_new".to_string(),
                events: Box::pin(futures::stream::empty()),
            })
        }

        async fn dispatch_continuation(
            &self,
            _continuation_token: &str,
            _command: SessionCommand,
        ) -> Result<SessionCommandResult, BoxError> {
            // No owner yet: `deliver` must fall through to `create_session`.
            Ok(SessionCommandResult::Send(
                SessionSendCommandResult::SessionNotActive { retryable: None },
            ))
        }

        async fn dispatch_session(
            &self,
            _session_id: &str,
            _command: SessionCommand,
        ) -> Result<SessionCommandResult, BoxError> {
            unreachable!("not exercised by this test")
        }

        async fn resolve_continuation(
            &self,
            _continuation_token: &str,
        ) -> Result<Option<ResolvedContinuation>, BoxError> {
            unreachable!("not exercised by this test")
        }

        async fn get_event_stream(
            &self,
            _session_id: &str,
            _options: GetEventStreamOptions,
        ) -> Result<EventStream, BoxError> {
            unreachable!("not exercised by this test")
        }

        async fn get_stream_tail_index(&self, _session_id: &str) -> Result<i64, BoxError> {
            unreachable!("not exercised by this test")
        }
    }

    #[tokio::test]
    async fn deliver_preserves_the_first_delivery_state_patch() {
        let recorder = Arc::new(NewSessionRuntime::default());
        let input = ChannelAddressInput {
            task_delivery_policy: None,
            adapter: ChannelAdapter::bare("teams"),
            channel_name: "teams".into(),
            metadata: None,
            runtime: recorder.clone(),
            turn_policy: None,
        };
        let address = create_channel_address(&input, "new-state").unwrap();
        address
            .send(
                "first",
                ChannelAddressDeliveryOptions {
                    idempotency_key: Some("initial-key".into()),
                    state: Some(state_patch()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let created = recorder.created.lock().unwrap();
        assert_eq!(created[0].idempotency_key.as_deref(), Some("initial-key"));
        assert_eq!(
            created[0]
                .continuation_conflict_command
                .as_ref()
                .unwrap()
                .idempotency_key
                .as_deref(),
            Some("initial-key")
        );
        assert_eq!(
            created[0].input.state,
            Some(state_patch()),
            "first-turn payload must retain the adapter patch for its deliver hook"
        );
    }

    /// `deliver`'s new-session branch must project the channel's instrumentation metadata onto
    /// `RunInput.channel_metadata` (`crates/adam-context::keys::CHANNEL_INSTRUMENTATION_KEY`
    /// downstream) — `session.started` dynamic-tool resolvers narrowed to one channel `topic`
    /// (e.g. `agent/tools/dynamic-callback-identity.rs` in the `agent-tools` fixture) read it at
    /// resolve time, and that resolver runs exactly once per session, so it must see the right
    /// value on the very first `RunInput` a channel-originated session is created from.
    #[tokio::test]
    async fn deliver_projects_channel_metadata_onto_a_newly_created_session() {
        let recorder = Arc::new(NewSessionRuntime::default());
        let runtime: SharedRuntime = recorder.clone();
        let mut metadata_state = JsonObject::new();
        metadata_state.insert(
            "topic".to_string(),
            JsonValue::String("callback-guarded".into()),
        );
        struct WithMetadata;
        impl crate::adapter::AdapterBehavior for WithMetadata {
            fn instrumentation(&self) -> crate::adapter::AdapterInstrumentation {
                crate::adapter::AdapterInstrumentation {
                    metadata: Some(Arc::new(|state: Option<&JsonObject>| {
                        Ok(JsonValue::Object(state.cloned().unwrap_or_default()))
                    })),
                    audience: None,
                }
            }
        }
        let adapter = ChannelAdapter::new(
            "channel:metadata-provider",
            Some(metadata_state.clone()),
            Arc::new(WithMetadata),
        );
        let input = ChannelAddressInput {
            task_delivery_policy: None,
            adapter,
            channel_name: "metadata-provider".to_string(),
            metadata: None,
            runtime,
            turn_policy: None,
        };
        let address = create_channel_address(&input, "token-1").unwrap();
        address
            .send("hello", ChannelAddressDeliveryOptions::default())
            .await
            .expect("a new session is created");

        let created = recorder.created.lock().unwrap();
        assert_eq!(created.len(), 1);
        let metadata = created[0]
            .channel_metadata
            .as_ref()
            .expect("channel_metadata is projected onto the new session's RunInput");
        assert_eq!(
            metadata.metadata.get("topic"),
            Some(&JsonValue::String("callback-guarded".into()))
        );
    }
}

#[cfg(test)]
#[path = "channel_address_tests.rs"]
mod eve_channel_address_tests;
