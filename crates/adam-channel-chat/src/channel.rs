//! The Chat SDK channel: durable thread state, default streaming/HITL/authorization event
//! handlers, webhook routing, and the `bridge.send` escape hatch
//! (`public/channels/chat-sdk/chatSdkChannel.ts`).

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_channel::adapter_context::SharedAdapterState;
use adam_channel::channel_operations::{ChannelFrom, ChannelSendOptions};
use adam_channel::compiled_channel::Channel;
use adam_channel::define_channel::{
    ChannelContext, ChannelDefinition, ChannelEvents, define_channel,
};
use adam_channel::http::{ChannelRequest, ChannelResponse};
use adam_channel::next_prompt::PromptEventCoordinates;
use adam_channel::prompt_queue::{self, PromptQueueState, PromptShowOutcome};
use adam_channel::routes::{RouteDefinition, get, post};
use adam_channel::session::Session;
use adam_chat_adapter::adapter::WebhookOptions as AdapterWebhookOptions;
use adam_chat_adapter::postable::{
    AdapterPostableMessage, Card, CardChild, actions, button, card, card_text,
};
use adam_chat_adapter::state::StateAdapter;
use adam_chat_adapter::thread::SerializedThread;
use adam_chat_adapter::{
    ButtonInput, ButtonStyle, Chat, ChatAdapter, ChatConfig, Thread, is_not_implemented,
};
use adam_protocol::input::{InputOptionStyle, InputRequest};
use adam_protocol::message::{
    ActionsRequestedData, AssistantStepFinishReason, AuthorizationCompletedData,
    AuthorizationRequiredData, InputRequestedData, MessageAppendedData, MessageCompletedData,
    SessionFailedData, TurnFailedData, TurnStartedData,
};
use adam_protocol::{RunMode, SessionAuthContext, SessionCallback, TurnPolicy, UserContent};
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

use crate::audience::{chat_sdk_classify_audience, chat_sdk_instrumentation_metadata};
use crate::authorization::{handle_authorization_completed, handle_authorization_required};

const DEFAULT_ROUTE: &str = "/eve/v1";
const DEFAULT_INPUT_ACTION_PREFIX: &str = "eve_input:";
const DEFAULT_STREAMING_EDIT_INTERVAL_MS: i64 = 1_000;
const MAX_TYPING_STATUS: usize = 80;
const REPLY_SURFACE: &str = "this chat";

tokio::task_local! {
    /// The current webhook route's `from` operations, so `bridge.send` (which runs from inside a
    /// registered `bot.on*` handler, itself invoked from `ChatAdapter::handle_webhook`) can reach
    /// the eve session without eve threading it through every adapter call
    /// (`ActiveWebhookKey`/`contextStorage`).
    static ACTIVE_FROM: ChannelFrom;
}

/// Durable Chat SDK thread state plus default-handler streaming bookkeeping
/// (`ChatSdkChannelState`).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChatSdkChannelState {
    pub thread: Option<SerializedThread>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_queue: Option<PromptQueueState>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub prompt_cards: BTreeMap<String, PromptCard>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor_message_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edit_supported: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_edit_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_tool_call_message: Option<String>,
    #[serde(default)]
    pub pending_auth_message_ids: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream_step_index: Option<u64>,
    /// Accumulated anchor text, including deltas its last successful edit has not shown yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream_text: Option<String>,
    /// Text the anchor showed after its last successful post or edit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shown_text: Option<String>,
    /// Failed final reply reported to the model on the next actual message delivery.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub undelivered_reply_error_id: Option<String>,
}

/// An acknowledged card, bound to one native prompt owner rather than a reusable ID.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PromptCard {
    pub message_id: String,
    pub request: InputRequest,
    pub event: Option<PromptEventCoordinates>,
}

/// Per-session context passed to `chat_channel({ events })` handlers.
#[derive(Clone)]
pub struct ChatSdkChannelContext {
    pub bot: Chat,
    pub thread: Option<Thread>,
    pub state: SharedAdapterState,
    pub streaming: bool,
    pub streaming_edit_interval_ms: i64,
}

impl ChatSdkChannelContext {
    pub fn state_snapshot(&self) -> ChatSdkChannelState {
        serde_json::from_value(JsonValue::Object(self.state.lock().clone())).unwrap_or_default()
    }

    pub fn update_state(&self, f: impl FnOnce(&mut ChatSdkChannelState)) {
        let mut snapshot = self.state_snapshot();
        f(&mut snapshot);
        if let Ok(JsonValue::Object(object)) = serde_json::to_value(&snapshot) {
            *self.state.lock() = object;
        }
    }

    fn can_stream(&self) -> bool {
        self.streaming
            && self
                .thread
                .as_ref()
                .is_some_and(|thread| thread.adapter.streams_with_edits())
            && self.state_snapshot().edit_supported != Some(false)
    }

    fn clear_stream(&self) {
        self.update_state(|state| {
            state.anchor_message_id = None;
            state.last_edit_at_ms = None;
            state.stream_step_index = None;
            state.stream_text = None;
            state.shown_text = None;
        });
    }
}

/// Per-event handlers for `chat_channel({ events })`.
pub type ChatSdkChannelEvents = ChannelEvents<ChatSdkChannelContext>;

/// Options for `bridge.send(...)`.
pub struct ChatSdkSendOptions {
    pub idempotency_key: Option<String>,
    pub auth: Option<SessionAuthContext>,
    pub callback: Option<SessionCallback>,
    /// Durable model context sent with the message (eve's `send({ context, message })`).
    pub context: Option<Vec<String>>,
    pub mode: Option<RunMode>,
    pub thread: SerializedThread,
    pub title: Option<String>,
    pub turn_policy: Option<TurnPolicy>,
    /// Updates the session policy; omission preserves it.
    pub task_delivery_policy: Option<adam_protocol::TaskDeliveryPolicy>,
}

/// Configuration for [`chat_channel`].
pub struct ChatSdkChannelConfig {
    pub user_name: String,
    pub adapters: BTreeMap<String, Arc<dyn ChatAdapter>>,
    pub state: Arc<dyn StateAdapter>,
    pub route: Option<String>,
    pub routes: BTreeMap<String, String>,
    pub turn_policy: Option<TurnPolicy>,
    pub events: Option<ChatSdkChannelEvents>,
    pub input_action_prefix: Option<String>,
    pub streaming: Option<bool>,
    pub streaming_edit_interval_ms: Option<i64>,
    /// Receiving-thread fallback placeholder: None inherits the standard default, Some(None)
    /// disables it, and Some(Some("")) preserves an intentionally empty placeholder.
    pub fallback_streaming_placeholder: Option<Option<String>>,
    pub concurrency: adam_chat_adapter::chat::Concurrency,
}

impl ChatSdkChannelConfig {
    pub fn new(user_name: impl Into<String>, state: Arc<dyn StateAdapter>) -> Self {
        Self {
            user_name: user_name.into(),
            adapters: BTreeMap::new(),
            state,
            route: None,
            routes: BTreeMap::new(),
            turn_policy: None,
            events: None,
            input_action_prefix: None,
            streaming: None,
            streaming_edit_interval_ms: None,
            fallback_streaming_placeholder: None,
            concurrency: adam_chat_adapter::chat::Concurrency::Sequential,
        }
    }

    pub fn adapter(mut self, name: impl Into<String>, adapter: Arc<dyn ChatAdapter>) -> Self {
        self.adapters.insert(name.into(), adapter);
        self
    }
}

/// Return value of [`chat_channel`]. Register handlers on `bot`, call `send` from those
/// handlers to hand work to eve.
pub struct ChatSdkChannelBridge {
    pub bot: Chat,
    pub channel: Channel,
}

impl ChatSdkChannelBridge {
    /// Starts or resumes an eve session from inside a Chat SDK webhook handler.
    pub async fn send(
        &self,
        input: impl Into<UserContent>,
        options: ChatSdkSendOptions,
    ) -> Result<Session, crate::BoxError> {
        Self::send_from_webhook(input, options).await
    }

    /// Forward within the current webhook's owning ChannelFrom without capturing this Chat.
    /// The route task-local scope supplies authority; calling outside that scope fails closed.
    pub async fn send_from_webhook(
        input: impl Into<UserContent>,
        options: ChatSdkSendOptions,
    ) -> Result<Session, crate::BoxError> {
        let from = ACTIVE_FROM
            .try_with(Clone::clone)
            .map_err(|_| "chat_channel().send can only run during a Chat SDK webhook handler for this bridge.")?;
        let thread_id = options.thread.id.clone();
        let source = from(&thread_id)?;
        let mut state = serde_json::Map::new();
        state.insert("thread".into(), serde_json::to_value(&options.thread)?);
        source
            .send(
                input.into(),
                ChannelSendOptions {
                    history: None,
                    answer_text: None,
                    idempotency_key: options.idempotency_key,
                    task_delivery_policy: options.task_delivery_policy,
                    auth: options.auth,
                    callback: options.callback,
                    context: options.context,
                    initiator_auth: None,
                    mode: options.mode,
                    output_schema: None,
                    title: options.title,
                    turn_policy: options.turn_policy,
                    state: Some(state),
                },
            )
            .await
    }

    /// Resumes the thread's session with HITL input responses from inside a Chat SDK webhook
    /// handler (eve's `bridge.send({ inputResponses }, options)`): a response-only send, never a
    /// cancellation.
    pub async fn respond(
        &self,
        input_responses: Vec<adam_protocol::InputResponse>,
        options: ChatSdkSendOptions,
    ) -> Result<Session, crate::BoxError> {
        let from = ACTIVE_FROM
            .try_with(Clone::clone)
            .map_err(|_| "chat_channel().send can only run during a Chat SDK webhook handler for this bridge.")?;
        let source = from(&options.thread.id)?;
        let mut state = serde_json::Map::new();
        state.insert("thread".into(), serde_json::to_value(&options.thread)?);
        source
            .respond(
                input_responses,
                adam_channel::channel_operations::ChannelRespondOptions {
                    idempotency_key: options.idempotency_key,
                    auth: options.auth,
                    context: options.context,
                    output_schema: None,
                    state: Some(state),
                },
            )
            .await
    }
}

/// Thread selector accepted by `chat_channel().receive` (`ChatSdkReceiveTarget`): a serialized
/// thread, or a provider-native `thread_id` plus optional `adapter_name`. A bare serialized
/// thread (adam's earlier target shape) is still accepted.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChatSdkReceiveTarget {
    pub adapter_name: Option<String>,
    pub thread: Option<SerializedThread>,
    pub thread_id: Option<String>,
}

/// eve `serializeReceiveTarget`.
fn serialize_receive_target(
    bot: &Chat,
    target: &JsonValue,
) -> Result<SerializedThread, crate::BoxError> {
    if target.get("_type").is_some() {
        return Ok(serde_json::from_value(target.clone())?);
    }
    let target: ChatSdkReceiveTarget = serde_json::from_value(target.clone())?;
    if let Some(thread) = target.thread {
        return Ok(thread);
    }
    let Some(thread_id) = target.thread_id else {
        return Err("chatSdkChannel().receive requires target.thread or target.threadId.".into());
    };
    let adapter_name = match target.adapter_name {
        Some(name) => name,
        None => match thread_id.find(':') {
            Some(separator) if separator > 0 => thread_id[..separator].to_string(),
            _ => {
                return Err(
                    "chatSdkChannel string thread references require options.adapterName.".into(),
                );
            }
        },
    };
    let adapter = bot
        .try_get_adapter(&adapter_name)
        .ok_or_else(|| format!("chat_channel(): unknown adapter \"{adapter_name}\"."))?;
    Ok(SerializedThread {
        type_marker: adam_chat_adapter::thread::SERIALIZED_THREAD_TYPE.to_string(),
        adapter_name,
        channel_id: adapter.channel_id_from_thread_id(&thread_id),
        channel_visibility: adapter.get_channel_visibility(Some(&thread_id)),
        id: thread_id,
        is_dm: false,
        current_message: None,
    })
}

/// Creates an eve channel backed by one Chat SDK runtime and its adapters.
pub fn chat_channel(config: ChatSdkChannelConfig) -> ChatSdkChannelBridge {
    let input_action_prefix = config
        .input_action_prefix
        .clone()
        .unwrap_or_else(|| DEFAULT_INPUT_ACTION_PREFIX.to_string());
    let streaming = config.streaming.unwrap_or(true);
    let streaming_edit_interval_ms = config
        .streaming_edit_interval_ms
        .unwrap_or(DEFAULT_STREAMING_EDIT_INTERVAL_MS);

    let bot = Chat::new_with_streaming_options(
        ChatConfig {
            user_name: config.user_name.clone(),
            adapters: config.adapters.clone(),
            state: config.state.clone(),
            concurrency: config.concurrency,
        },
        adam_chat_adapter::TextStreamOptions {
            update_interval_ms: Some(streaming_edit_interval_ms.max(0) as u64),
            fallback_placeholder: config.fallback_streaming_placeholder.clone(),
        },
    );

    {
        let bot_for_action = bot.clone();
        let prefix_for_action = input_action_prefix.clone();
        bot.on_action(move |event| {
            let bot = bot_for_action.clone();
            let prefix = prefix_for_action.clone();
            async move {
                let Some(response) =
                    decode_input_action(&event.action_id, &prefix, event.value.as_deref())
                else {
                    return Ok(());
                };
                let adapter = bot.get_adapter(&event.adapter_name);
                let thread_info = adapter.fetch_thread(&event.thread_id).await?;
                let thread = SerializedThread {
                    type_marker: adam_chat_adapter::thread::SERIALIZED_THREAD_TYPE.to_string(),
                    adapter_name: event.adapter_name.clone(),
                    channel_id: thread_info.channel_id,
                    channel_visibility: thread_info.channel_visibility,
                    id: event.thread_id.clone(),
                    is_dm: thread_info.is_dm,
                    current_message: None,
                };
                let from = ACTIVE_FROM
                    .try_with(Clone::clone)
                    .map_err(|_| "chat_channel input actions require an active webhook.")?;
                let source = from(&event.thread_id)?;
                let mut state = serde_json::Map::new();
                state.insert("thread".into(), serde_json::to_value(&thread)?);
                source
                    .respond(
                        vec![response],
                        adam_channel::channel_operations::ChannelRespondOptions {
                            state: Some(state),
                            ..Default::default()
                        },
                    )
                    .await?;
                Ok(())
            }
        });
    }

    let mut merged_events = default_events(
        input_action_prefix.clone(),
        streaming,
        streaming_edit_interval_ms,
    );
    if let Some(overrides) = config.events {
        merged_events = merge_events(merged_events, overrides);
    }

    let route_config = RouteConfig {
        base_route: config
            .route
            .clone()
            .unwrap_or_else(|| DEFAULT_ROUTE.to_string()),
        overrides: config.routes.clone(),
    };
    let adapter_names: Vec<String> = config.adapters.keys().cloned().collect();
    let routes = build_routes(&bot, &adapter_names, &route_config);

    let bot_for_context = bot.clone();
    let bot_for_receive = bot.clone();
    let definition = ChannelDefinition::<ChatSdkChannelContext>::new(routes)
        .kind_hint("chat-sdk")
        .state(ChatSdkChannelState::default())
        .metadata(move |state| {
            let state: ChatSdkChannelState =
                serde_json::from_value(JsonValue::Object(state.clone()))?;
            Ok(serde_json::to_value(chat_sdk_instrumentation_metadata(
                &state,
            ))?)
        })
        .audience(|input| Ok(chat_sdk_classify_audience(input)))
        .context(move |shared_state, _session| {
            let snapshot: ChatSdkChannelState =
                serde_json::from_value(JsonValue::Object(shared_state.lock().clone()))?;
            let thread = snapshot
                .thread
                .as_ref()
                .map(|serialized| bot_for_context.restore_thread(serialized))
                .transpose()?;
            Ok(ChatSdkChannelContext {
                bot: bot_for_context.clone(),
                thread,
                state: shared_state,
                streaming,
                streaming_edit_interval_ms,
            })
        })
        .deliver(
            |payload, channel: ChannelContext<ChatSdkChannelContext>| async move {
                channel.channel.apply_message_delivery(&payload)?;
                let Some(note) = adam_channel::undelivered_reply::take_undelivered_reply_note(
                    &channel.state,
                    payload.message.is_some(),
                    REPLY_SURFACE,
                ) else {
                    return Ok(None);
                };
                let mut replacement = payload.into_replacement();
                let mut context = vec![note];
                context.extend(replacement.context.take().unwrap_or_default());
                replacement.context = Some(context);
                Ok(Some(replacement))
            },
        )
        .receive(move |input, ctx| {
            let bot = bot_for_receive.clone();
            async move {
                adam_protocol::session::validate_delivery_idempotency_key(
                    input.idempotency_key.as_deref(),
                )?;
                let thread = serialize_receive_target(&bot, &input.target)?;
                let source = ctx.from(&thread.id)?;
                let mut state = serde_json::Map::new();
                state.insert("thread".into(), serde_json::to_value(&thread)?);
                source
                    .send_delivery(
                        input.message,
                        ChannelSendOptions {
                            context: input.context,
                            history: input.history,
                            title: input.title,
                            idempotency_key: input.idempotency_key,
                            auth: input.auth,
                            output_schema: input.output_schema,
                            state: Some(state),
                            ..Default::default()
                        },
                    )
                    .await
            }
        })
        .events(merged_events);
    let definition = match config.turn_policy {
        Some(policy) => definition.turn_policy(policy),
        None => definition,
    };

    ChatSdkChannelBridge {
        bot,
        channel: define_channel(definition),
    }
}

struct RouteConfig {
    base_route: String,
    overrides: BTreeMap<String, String>,
}

fn route_for_adapter(name: &str, config: &RouteConfig) -> String {
    if let Some(path) = config.overrides.get(name) {
        return path.clone();
    }
    format!("{}/{}", config.base_route.trim_end_matches('/'), name)
}

fn build_routes(
    bot: &Chat,
    adapter_names: &[String],
    config: &RouteConfig,
) -> Vec<RouteDefinition> {
    let mut routes = Vec::with_capacity(adapter_names.len() * 2);
    for name in adapter_names {
        let path = route_for_adapter(name, config);
        let bot = bot.clone();
        let adapter_name = name.clone();
        let handler = move |request: ChannelRequest,
                            args: adam_channel::routes::RouteHandlerArgs| {
            let bot = bot.clone();
            let adapter_name = adapter_name.clone();
            async move {
                let wait_until = args.wait_until.clone();
                let options = AdapterWebhookOptions {
                    wait_until: Some(Arc::new(move |task| (wait_until)(Box::pin(task)))),
                };
                let response: Result<ChannelResponse, crate::BoxError> = ACTIVE_FROM
                    .scope(args.from.clone(), async move {
                        bot.webhook(&adapter_name, request, options)
                            .await
                            .map_err(|error| Box::new(error) as crate::BoxError)
                    })
                    .await;
                response
            }
        };
        routes.push(get(path.clone(), handler.clone()));
        routes.push(post(path, handler));
    }
    routes
}

fn default_events(
    input_action_prefix: String,
    streaming: bool,
    _streaming_edit_interval_ms: i64,
) -> ChatSdkChannelEvents {
    let prompt_prefix = Arc::new(input_action_prefix);
    let prefix_for_input_requested = prompt_prefix.clone();
    let prefix_for_resolved = prompt_prefix.clone();
    let prefix_for_candidate = prompt_prefix.clone();
    let prefix_for_settled = prompt_prefix.clone();
    let prefix_for_waiting = prompt_prefix;
    ChannelEvents::default()
        .authorization_required(|event: AuthorizationRequiredData, channel: ChannelContext<ChatSdkChannelContext>, _ctx| async move {
            handle_authorization_required(event, &channel.channel).await
        })
        .authorization_completed(|event: AuthorizationCompletedData, channel: ChannelContext<ChatSdkChannelContext>, _ctx| async move {
            handle_authorization_completed(event, &channel.channel).await
        })
        .turn_started(|_event: TurnStartedData, channel: ChannelContext<ChatSdkChannelContext>, _ctx| async move {
            channel.channel.update_state(|state| state.pending_tool_call_message = None);
            channel.channel.clear_stream();
            safe_start_typing(channel.channel.thread.as_ref(), Some("Working...")).await
        })
        .actions_requested(|event: ActionsRequestedData, channel: ChannelContext<ChatSdkChannelContext>, _ctx| async move {
            let buffered = channel.channel.state_snapshot().pending_tool_call_message;
            channel.channel.update_state(|state| state.pending_tool_call_message = None);
            if let Some(buffered) = buffered {
                return safe_start_typing(channel.channel.thread.as_ref(), Some(&truncate(&buffered))).await;
            }
            let labels: Vec<String> = event
                .actions
                .iter()
                .map(|action| match action {
                    adam_protocol::action_types::RuntimeActionRequest::ToolCall { tool_name, .. } => {
                        tool_name.clone()
                    }
                    other => format!("{other:?}"),
                })
                .collect();
            let status = truncate(&format!("Running {}...", labels.join(", ")));
            safe_start_typing(channel.channel.thread.as_ref(), Some(&status)).await
        })
        .message_appended(move |event: MessageAppendedData, channel: ChannelContext<ChatSdkChannelContext>, _ctx| {
            async move {
                if !streaming {
                    return Ok(());
                }
                let Some(thread) = channel.channel.thread.clone() else {
                    return Ok(());
                };
                if !channel.channel.can_stream() {
                    return Ok(());
                }
                let snapshot = channel.channel.state_snapshot();
                let current_text = if snapshot.stream_step_index == Some(event.step_index) {
                    snapshot.stream_text.clone()
                } else {
                    None
                };
                let message = format!("{}{}", current_text.unwrap_or_default(), event.message_delta);
                if message.is_empty() {
                    return Ok(());
                }
                let anchor = snapshot.anchor_message_id.clone();
                if anchor.is_none() || snapshot.stream_step_index != Some(event.step_index) {
                    let sent = thread.post(AdapterPostableMessage::markdown(message.clone())).await?;
                    channel.channel.update_state(|state| {
                        state.anchor_message_id = Some(sent.id);
                        state.stream_step_index = Some(event.step_index);
                        state.stream_text = Some(message.clone());
                        state.shown_text = Some(message);
                        state.last_edit_at_ms = Some(0);
                    });
                    return Ok(());
                }
                channel.channel.update_state(|state| state.stream_text = Some(message.clone()));
                match thread
                    .adapter
                    .edit_message(&thread.id, anchor.as_ref().unwrap(), AdapterPostableMessage::markdown(message.clone()))
                    .await
                {
                    Ok(_) => channel.channel.update_state(|state| state.shown_text = Some(message)),
                    Err(error) if is_not_implemented(&error) => {
                        // Keep the existing anchor: completion must not post beside it.
                        channel.channel.update_state(|state| state.edit_supported = Some(false));
                    }
                    Err(error) => return Err(error.into()),
                }
                Ok(())
            }
        })
        .input_requested(move |_event: InputRequestedData, channel: ChannelContext<ChatSdkChannelContext>, _ctx| {
            let prefix = prefix_for_input_requested.clone();
            async move { refresh_prompts(&channel, &prefix).await }
        })
        .input_resolved(move |event, channel: ChannelContext<ChatSdkChannelContext>, _ctx| {
            let prefix = prefix_for_resolved.clone();
            async move {
                retire_prompt_cards(&channel.channel, |_, card| card.event.as_ref().is_some_and(|origin| {
                    origin.sequence == event.sequence && origin.step_index == event.step_index && origin.turn_id == event.turn_id
                        && event.resolutions.iter().any(|r| r.request_id == card.request.request_id)
                })).await?;
                refresh_prompts(&channel, &prefix).await
            }
        })
        .approval_candidate(move |_event, channel: ChannelContext<ChatSdkChannelContext>, _ctx| {
            let prefix = prefix_for_candidate.clone();
            async move { refresh_prompts(&channel, &prefix).await }
        })
        .approval_settled(move |event, channel: ChannelContext<ChatSdkChannelContext>, _ctx| {
            let prefix = prefix_for_settled.clone();
            async move {
                retire_prompt_cards(&channel.channel, |_, card| card.event.as_ref().is_some_and(|origin| {
                    origin.sequence == event.sequence && origin.step_index == event.step_index && origin.turn_id == event.turn_id
                        && event.request_id == card.request.request_id
                })).await?;
                refresh_prompts(&channel, &prefix).await
            }
        })
        .session_waiting(move |_event, channel: ChannelContext<ChatSdkChannelContext>, _ctx| {
            let prefix = prefix_for_waiting.clone();
            async move { refresh_prompts(&channel, &prefix).await }
        })
        .context_cleared(|_event, channel: ChannelContext<ChatSdkChannelContext>, _ctx| async move {
            prompt_queue::clear(&channel.state);
            retire_prompt_cards(&channel.channel, |_, _| true).await
        })
        .session_completed(|_, channel: ChannelContext<ChatSdkChannelContext>, _ctx| async move {
            prompt_queue::clear(&channel.state);
            retire_prompt_cards(&channel.channel, |_, _| true).await
        })
        .message_completed(|event: MessageCompletedData, channel: ChannelContext<ChatSdkChannelContext>, _ctx| async move {
            if matches!(event.finish_reason, AssistantStepFinishReason::ToolCalls) {
                let first_line = event.message.as_deref().and_then(first_non_empty_line).map(str::to_string);
                channel.channel.update_state(|state| state.pending_tool_call_message = first_line);
                if let Some(message) = event.message {
                    if let Err(error) = finalize_streamed_message(&channel.channel, &message, false).await
                        && !is_not_implemented(&error)
                    {
                        return Err(error.into());
                    }
                } else {
                    channel.channel.clear_stream();
                }
                return Ok(());
            }
            channel.channel.update_state(|state| state.pending_tool_call_message = None);
            let Some(message) = event.message else {
                channel.channel.clear_stream();
                return Ok(());
            };
            if let Err(error) = finalize_streamed_message(&channel.channel, &message, true).await {
                let failure_kind = if is_not_implemented(&error) { "not-implemented" } else { "transport" };
                let thread = channel.channel.thread.clone();
                adam_channel::undelivered_reply::report_undelivered_reply(
                    &channel.state,
                    REPLY_SURFACE,
                    &event.turn_id,
                    Some(failure_kind),
                    move |notice| async move {
                        if let Some(thread) = thread {
                            thread.post(AdapterPostableMessage::markdown(notice)).await?;
                        }
                        Ok(())
                    },
                ).await;
            }
            Ok(())
        })
        .turn_failed(|event: TurnFailedData, channel: ChannelContext<ChatSdkChannelContext>, _ctx| async move {
            post_failure(channel.channel.thread.as_ref(), "I hit an error while handling your request", &event.message, event.code.as_str()).await
        })
        .session_failed(|event: SessionFailedData, channel: ChannelContext<ChatSdkChannelContext>| async move {
            prompt_queue::clear(&channel.state);
            retire_prompt_cards(&channel.channel, |_, _| true).await?;
            post_failure(channel.channel.thread.as_ref(), "This session could not recover from an error", &event.message, event.code.as_str()).await
        })
}

/// Overlays `overrides` on top of `defaults`: any handler `overrides` declares replaces the
/// matching default, mirroring eve's `{ ...defaultEvents(), ...config.events }` spread.
fn merge_events(
    defaults: ChatSdkChannelEvents,
    overrides: ChatSdkChannelEvents,
) -> ChatSdkChannelEvents {
    ChatSdkChannelEvents {
        approval_candidate: overrides.approval_candidate.or(defaults.approval_candidate),
        approval_settled: overrides.approval_settled.or(defaults.approval_settled),
        context_cleared: overrides.context_cleared.or(defaults.context_cleared),
        compaction_requested: overrides
            .compaction_requested
            .or(defaults.compaction_requested),
        compaction_completed: overrides
            .compaction_completed
            .or(defaults.compaction_completed),
        turn_started: overrides.turn_started.or(defaults.turn_started),
        actions_requested: overrides.actions_requested.or(defaults.actions_requested),
        action_partial: overrides.action_partial.or(defaults.action_partial),
        action_result: overrides.action_result.or(defaults.action_result),
        message_completed: overrides.message_completed.or(defaults.message_completed),
        message_appended: overrides.message_appended.or(defaults.message_appended),
        reasoning_appended: overrides.reasoning_appended.or(defaults.reasoning_appended),
        reasoning_completed: overrides
            .reasoning_completed
            .or(defaults.reasoning_completed),
        input_requested: overrides.input_requested.or(defaults.input_requested),
        input_resolved: overrides.input_resolved.or(defaults.input_resolved),
        turn_failed: overrides.turn_failed.or(defaults.turn_failed),
        turn_completed: overrides.turn_completed.or(defaults.turn_completed),
        turn_cancelled: overrides.turn_cancelled.or(defaults.turn_cancelled),
        session_waiting: overrides.session_waiting.or(defaults.session_waiting),
        authorization_required: overrides
            .authorization_required
            .or(defaults.authorization_required),
        authorization_completed: overrides
            .authorization_completed
            .or(defaults.authorization_completed),
        session_failed: overrides.session_failed.or(defaults.session_failed),
        session_completed: overrides.session_completed.or(defaults.session_completed),
    }
}

async fn safe_start_typing(
    thread: Option<&Thread>,
    status: Option<&str>,
) -> Result<(), crate::BoxError> {
    let Some(thread) = thread else { return Ok(()) };
    match thread
        .adapter
        .start_typing_with_options(
            &thread.id,
            adam_chat_adapter::TypingOptions {
                status: status.map(str::to_string),
                message_id: thread
                    .current_message
                    .as_ref()
                    .map(|message| message.id.clone())
                    .filter(|id| !id.is_empty()),
            },
        )
        .await
    {
        Ok(()) => Ok(()),
        Err(error) if is_not_implemented(&error) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

async fn finalize_streamed_message(
    channel: &ChatSdkChannelContext,
    message: &str,
    post_when_no_anchor: bool,
) -> adam_chat_adapter::ChatResult<()> {
    let snapshot = channel.state_snapshot();
    channel.clear_stream();
    let Some(thread) = &channel.thread else {
        return Ok(());
    };
    let Some(anchor) = snapshot.anchor_message_id else {
        if post_when_no_anchor {
            thread
                .post(AdapterPostableMessage::markdown(message.to_string()))
                .await?;
        }
        return Ok(());
    };
    if snapshot.shown_text.as_deref() == Some(message) {
        return Ok(());
    }
    // An existing anchor is the reply, even when a streamed edit disabled further deltas.
    // Try its final edit once; an error is reported by the final handler, never reposted.
    match thread
        .adapter
        .edit_message(
            &thread.id,
            &anchor,
            AdapterPostableMessage::markdown(message.to_string()),
        )
        .await
    {
        Ok(_) => Ok(()),
        Err(error) => {
            if is_not_implemented(&error) {
                channel.update_state(|state| state.edit_supported = Some(false));
            }
            Err(error)
        }
    }
}

fn first_non_empty_line(text: &str) -> Option<&str> {
    text.split(['\r', '\n'])
        .map(str::trim)
        .find(|line| !line.is_empty())
}

fn truncate(text: &str) -> String {
    if text.chars().count() <= MAX_TYPING_STATUS {
        text.to_string()
    } else {
        let mut truncated: String = text.chars().take(MAX_TYPING_STATUS - 1).collect();
        truncated.push('\u{2026}');
        truncated
    }
}

async fn refresh_prompts(
    channel: &ChannelContext<ChatSdkChannelContext>,
    prefix: &str,
) -> Result<(), crate::BoxError> {
    let live: std::collections::BTreeSet<_> =
        adam_channel::next_prompt::live_prompt_entries(&*channel.ctx.lock())?
            .into_iter()
            .map(|entry| entry.owner_key)
            .collect();
    retire_prompt_cards(&channel.channel, |owner, _| !live.contains(owner)).await?;
    let context = channel.channel.clone();
    let prefix = prefix.to_owned();
    prompt_queue::refresh(channel, move |show| async move {
        let Some(thread) = context.thread.as_ref() else {
            return Ok(PromptShowOutcome::NotShown);
        };
        if show.acknowledged_chunks() > 0 {
            return Ok(PromptShowOutcome::Shown);
        }
        let sent = match thread
            .adapter
            .post_message(
                &thread.id,
                AdapterPostableMessage::from(render_input_requests(
                    std::slice::from_ref(show.request()),
                    &prefix,
                )),
            )
            .await
        {
            Ok(sent) => sent,
            Err(error) if is_not_implemented(&error) => return Ok(PromptShowOutcome::NotShown),
            Err(error) => return Err(error.into()),
        };
        if sent.id.is_empty() {
            return Err("The Chat adapter did not acknowledge the prompt message.".into());
        }
        context.update_state(|state| {
            state.prompt_cards.insert(
                show.owner_key().into(),
                PromptCard {
                    message_id: sent.id.clone(),
                    request: show.request().clone(),
                    event: show.event().cloned(),
                },
            );
        });
        show.acknowledge_chunk(0, sent.id)?;
        Ok(PromptShowOutcome::Shown)
    })
    .await
}

async fn retire_prompt_cards(
    context: &ChatSdkChannelContext,
    matches: impl Fn(&str, &PromptCard) -> bool,
) -> Result<(), crate::BoxError> {
    let snapshot = context.state_snapshot();
    if snapshot.edit_supported == Some(false) {
        return Ok(());
    }
    let Some(thread) = context.thread.as_ref() else {
        return Ok(());
    };
    for (owner, card) in snapshot
        .prompt_cards
        .into_iter()
        .filter(|(owner, card)| matches(owner, card))
    {
        match thread
            .adapter
            .edit_message(
                &thread.id,
                &card.message_id,
                AdapterPostableMessage::markdown(card.request.prompt),
            )
            .await
        {
            Ok(_) => context.update_state(|state| {
                state.prompt_cards.remove(&owner);
            }),
            Err(error) if is_not_implemented(&error) => {
                context.update_state(|state| state.edit_supported = Some(false));
                return Ok(());
            }
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

fn render_input_requests(requests: &[InputRequest], input_action_prefix: &str) -> Card {
    card(
        requests
            .iter()
            .flat_map(|request| render_input_request(request, input_action_prefix))
            .collect(),
    )
}

fn render_input_request(request: &InputRequest, input_action_prefix: &str) -> Vec<CardChild> {
    let mut children = vec![card_text(request.prompt.clone())];
    if let Some(options) = &request.options
        && !options.is_empty()
    {
        children.push(actions(
            options
                .iter()
                .map(|option| {
                    button(ButtonInput {
                        id: encode_input_action(
                            input_action_prefix,
                            &request.request_id,
                            &option.id,
                        ),
                        label: option.label.clone(),
                        style: option.style.map(style_from_input_option_style),
                        value: Some(option.id.clone()),
                    })
                })
                .collect(),
        ));
        return children;
    }
    children.push(card_text(
        "This request needs a freeform answer. Continue from the eve session UI.",
    ));
    children
}

fn style_from_input_option_style(style: InputOptionStyle) -> ButtonStyle {
    match style {
        InputOptionStyle::Primary => ButtonStyle::Primary,
        InputOptionStyle::Danger => ButtonStyle::Danger,
        InputOptionStyle::Default => ButtonStyle::Default,
    }
}

async fn post_failure(
    thread: Option<&Thread>,
    prefix: &str,
    message: &str,
    error_id: &str,
) -> Result<(), crate::BoxError> {
    let Some(thread) = thread else { return Ok(()) };
    let mut lines = vec![
        format!("{prefix}: {message}."),
        "Please try again, rephrase, or reach out if it keeps failing.".to_string(),
    ];
    if !error_id.is_empty() {
        lines.push(format!("Error id: {error_id}"));
    }
    thread
        .post(AdapterPostableMessage::markdown(lines.join("\n\n")))
        .await?;
    Ok(())
}

fn encode_input_action(prefix: &str, request_id: &str, option_id: &str) -> String {
    format!(
        "{prefix}{}:{}",
        urlencoding_encode(request_id),
        urlencoding_encode(option_id)
    )
}

fn decode_input_action(
    action_id: &str,
    prefix: &str,
    value: Option<&str>,
) -> Option<adam_protocol::input::InputResponse> {
    let encoded = action_id.strip_prefix(prefix)?;
    let separator = encoded.find(':')?;
    if separator == 0 {
        return None;
    }
    let request_id = urlencoding_decode(&encoded[..separator])?;
    let option_id = match value {
        Some(value) => value.to_string(),
        None => urlencoding_decode(&encoded[separator + 1..])?,
    };
    Some(adam_protocol::input::InputResponse {
        request_id,
        option_id: Some(option_id),
        text: None,
    })
}

/// Minimal percent-encoding for action-id components (RFC 3986 unreserved set kept literal).
fn urlencoding_encode(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char);
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

fn urlencoding_decode(value: &str) -> Option<String> {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex = bytes.get(i + 1..i + 3)?;
            out.push(u8::from_str_radix(std::str::from_utf8(hex).ok()?, 16).ok()?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

#[cfg(test)]
#[path = "channel_route_tests.rs"]
mod channel_route_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use adam_chat_adapter::test_adapter::TestAdapter;
    use adam_protocol::input::{InputOption, InputRequestKind};
    use parking_lot::Mutex as SyncMutex;

    fn test_context(adapter: Arc<TestAdapter>, is_dm: bool) -> (ChatSdkChannelContext, Chat) {
        let mut adapters: BTreeMap<String, Arc<dyn ChatAdapter>> = BTreeMap::new();
        adapters.insert("test".to_string(), adapter.clone() as Arc<dyn ChatAdapter>);
        let bot = Chat::new(ChatConfig {
            user_name: "bot".into(),
            adapters,
            state: Arc::new(adam_chat_adapter::memory_state::MemoryState::new()),
            concurrency: adam_chat_adapter::chat::Concurrency::Sequential,
        });
        let mut serialized = SerializedThread::new("test", "C01", "test:C01:1700000000.000001");
        serialized.is_dm = is_dm;
        serialized.channel_visibility =
            Some(adam_chat_adapter::thread::ChannelVisibility::Workspace);
        let thread = Thread::from_serialized(adapter.clone(), &serialized);
        let state: SharedAdapterState = Arc::new(SyncMutex::new(serde_json::Map::new()));
        (
            ChatSdkChannelContext {
                bot,
                thread: Some(thread),
                state,
                streaming: true,
                streaming_edit_interval_ms: 0,
            },
            Chat::new(ChatConfig {
                user_name: "bot".into(),
                adapters: BTreeMap::new(),
                state: Arc::new(adam_chat_adapter::memory_state::MemoryState::new()),
                concurrency: adam_chat_adapter::chat::Concurrency::Sequential,
            }),
        )
    }

    #[tokio::test]
    async fn posts_completed_eve_messages_as_markdown() {
        let adapter = Arc::new(TestAdapter::new("test"));
        let (channel, _unused) = test_context(adapter.clone(), false);
        finalize_streamed_message(&channel, "done", true)
            .await
            .unwrap();
        assert_eq!(adapter.posted().len(), 1);
        assert_eq!(
            adapter.posted()[0].message,
            AdapterPostableMessage::markdown("done")
        );
    }

    #[tokio::test]
    async fn streams_assistant_deltas_by_posting_an_anchor_then_editing_it() {
        let adapter = Arc::new(TestAdapter::new("test"));
        let (channel, _unused) = test_context(adapter.clone(), false);

        // First delta: no anchor yet -> posts.
        channel.update_state(|state| state.stream_step_index = None);
        let snapshot = channel.state_snapshot();
        assert!(snapshot.anchor_message_id.is_none());
        let message = "Hel".to_string();
        let sent = adapter
            .post_message(
                "test:C01:1700000000.000001",
                AdapterPostableMessage::markdown(message.clone()),
            )
            .await
            .unwrap();
        channel.update_state(|state| {
            state.anchor_message_id = Some(sent.id.clone());
            state.stream_step_index = Some(0);
            state.stream_text = Some(message);
        });
        assert_eq!(adapter.posted().len(), 1);

        // Second delta on the same step: edits in place.
        let anchor = channel.state_snapshot().anchor_message_id.unwrap();
        adapter
            .edit_message(
                "test:C01:1700000000.000001",
                &anchor,
                AdapterPostableMessage::markdown("Hello".to_string()),
            )
            .await
            .unwrap();
        assert_eq!(adapter.edited().len(), 1);
        assert_eq!(
            adapter.edited()[0].message,
            AdapterPostableMessage::markdown("Hello")
        );
    }

    #[tokio::test]
    async fn anchored_final_edit_failure_never_reposts_the_completed_answer() {
        let adapter = Arc::new(TestAdapter::new("test"));
        *adapter.edit_error.lock() = Some("editMessage");
        let (channel, _unused) = test_context(adapter.clone(), false);
        channel.update_state(|state| {
            state.anchor_message_id = Some("posted-1".into());
            state.edit_supported = Some(true);
            state.stream_step_index = Some(0);
        });

        assert!(
            finalize_streamed_message(&channel, "final answer", true)
                .await
                .is_err()
        );
        assert!(adapter.posted().is_empty());
        assert!(channel.state_snapshot().anchor_message_id.is_none());
        assert_eq!(channel.state_snapshot().edit_supported, Some(false));
    }

    #[tokio::test]
    async fn renders_an_authorization_challenge_in_a_dm_and_updates_it_on_completion() {
        let adapter = Arc::new(TestAdapter::new("test"));
        let (channel, _unused) = test_context(adapter.clone(), true);

        let required = AuthorizationRequiredData {
            attempt_id: None,
            principal_id: None,
            principal_identity: None,
            authorization: Some(adam_protocol::ConnectionAuthorizationChallenge {
                display_name: Some("Notion Workspace".into()),
                instructions: Some("Choose a workspace.".into()),
                url: Some("https://connect.example.com/a/sca_1".into()),
                user_code: Some("ABC-123".into()),
                expires_at: None,
            }),
            candidate_id: None,
            description: "notion".into(),
            name: "notion".into(),
            sequence: 0,
            step_index: 0,
            turn_id: "turn-1".into(),
            webhook_url: None,
        };
        handle_authorization_required(required, &channel)
            .await
            .unwrap();
        assert_eq!(adapter.posted().len(), 1);
        assert!(adapter.posted()[0]
            .message
            .eq(&AdapterPostableMessage::markdown(
                "Authorization required for Notion Workspace.\n\nChoose a workspace.\n\nCode: ABC-123\n\nhttps://connect.example.com/a/sca_1"
            )));
        assert_eq!(
            channel
                .state_snapshot()
                .pending_auth_message_ids
                .get("notion")
                .cloned(),
            Some("posted-1".to_string())
        );

        let completed = AuthorizationCompletedData {
            attempt_id: None,
            authorization: Some(adam_protocol::ConnectionAuthorizationChallenge {
                display_name: Some("Notion Workspace".into()),
                ..Default::default()
            }),
            candidate_id: None,
            name: "notion".into(),
            outcome: adam_protocol::AuthorizationOutcome::Authorized,
            reason: None,
            sequence: 1,
            step_index: 0,
            turn_id: "turn-1".into(),
        };
        handle_authorization_completed(completed, &channel)
            .await
            .unwrap();
        assert_eq!(adapter.edited().len(), 1);
        assert_eq!(
            adapter.edited()[0].message,
            AdapterPostableMessage::markdown("Notion Workspace connected.")
        );
        assert!(channel.state_snapshot().pending_auth_message_ids.is_empty());
    }

    #[test]
    fn renders_input_requests_as_a_card_with_buttons() {
        let request = InputRequest {
            action: adam_protocol::action_types::ToolCallActionRequest {
                parent_call_id: None,
                call_id: "call-1".into(),
                input: serde_json::Map::new(),
                kind: Default::default(),
                tool_name: "deploy".into(),
            },
            allow_freeform: None,
            display: None,
            kind: InputRequestKind::ToolApproval,
            options: Some(vec![
                InputOption {
                    id: "approve".into(),
                    label: "Approve".into(),
                    style: Some(InputOptionStyle::Primary),
                    description: None,
                },
                InputOption {
                    id: "cancel".into(),
                    label: "Cancel".into(),
                    style: Some(InputOptionStyle::Danger),
                    description: None,
                },
            ]),
            prompt: "Deploy?".into(),
            request_id: "request-1".into(),
        };
        let rendered = render_input_requests(&[request], "eve_input:");
        let value = serde_json::to_value(AdapterPostableMessage::from(rendered)).unwrap();
        assert_eq!(value["children"][0]["content"], "Deploy?");
        assert_eq!(
            value["children"][1]["children"][0]["id"],
            "eve_input:request-1:approve"
        );
        assert_eq!(value["children"][1]["children"][0]["style"], "primary");
    }

    #[test]
    fn encode_decode_input_action_round_trips() {
        let encoded = encode_input_action("eve_input:", "request 1", "yes/no");
        assert_eq!(encoded, "eve_input:request%201:yes%2Fno");
        let decoded = decode_input_action(&encoded, "eve_input:", None).unwrap();
        assert_eq!(decoded.request_id, "request 1");
        assert_eq!(decoded.option_id.as_deref(), Some("yes/no"));

        // A value from the adapter's click payload wins over the encoded suffix.
        let decoded = decode_input_action(&encoded, "eve_input:", Some("explicit")).unwrap();
        assert_eq!(decoded.option_id.as_deref(), Some("explicit"));

        assert!(decode_input_action("not-a-prefix", "eve_input:", None).is_none());
    }

    #[test]
    fn truncate_caps_at_max_typing_status_with_an_ellipsis() {
        let long = "x".repeat(120);
        let truncated = truncate(&long);
        assert_eq!(truncated.chars().count(), MAX_TYPING_STATUS);
        assert!(truncated.ends_with('\u{2026}'));
        assert_eq!(truncate("short"), "short");
    }

    #[test]
    fn first_non_empty_line_skips_blank_leading_lines() {
        assert_eq!(first_non_empty_line("\n  \nfirst\nsecond"), Some("first"));
        assert_eq!(first_non_empty_line("   \n  "), None);
    }
}

#[cfg(test)]
#[path = "stream_restoration_tests.rs"]
mod stream_restoration_tests;

#[cfg(test)]
#[path = "ordered_prompt_tests.rs"]
mod ordered_prompt_tests;

#[cfg(test)]
#[path = "reply_delivery_tests.rs"]
mod reply_delivery_tests;
