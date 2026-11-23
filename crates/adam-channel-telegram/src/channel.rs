//! The Telegram channel factory, low-level handle, and inbound dispatch (eve
//! `telegram/telegramChannel.ts`).

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use adam_channel::adapter_context::SharedAdapterState;
use adam_channel::channel_address::ChannelAddressDeliveryOptions;
use adam_channel::channel_operations::{
    ChannelFrom, ChannelReceiveContext, ChannelResolveSession, ChannelRespondOptions,
    ChannelSendOptions,
};
use adam_channel::compiled_channel::{Channel, ReceiveInput};
use adam_channel::define_channel::{
    ChannelContext, ChannelDefinition, ChannelEvents, try_define_channel,
};
use adam_channel::http::{ChannelRequest, ChannelResponse};
use adam_channel::inactive_prompt::{
    INACTIVE_PROMPT_LABEL, INACTIVE_REQUEST_NOTICE, is_unanswerable_response_error,
};
use adam_channel::routes::post;
use adam_channel::send_input::SendPayload;
use adam_channel::session::SessionHandle;
use adam_channel::upload_policy::{UploadPolicy, UploadPolicyInput, merge_upload_policy};
use adam_channel::{ChannelDelivery, ChannelDeliveryReplacement};
use adam_protocol::TurnPolicy;
use http::StatusCode;
use serde_json::{Map as JsonMap, Value as JsonValue};

use crate::BoxError;
use crate::api::{
    CallTelegramApiInput, TelegramApiOptions, TelegramApiResponse, TelegramBotToken,
    TelegramCredentials, TelegramEphemeralMessageParameters, TelegramMessageBody,
    TelegramMessageResult, answer_telegram_callback_query, call_telegram_api,
    edit_telegram_message_reply_markup, edit_telegram_message_text, send_telegram_chat_action,
    send_telegram_message, split_telegram_message_text, telegram_continuation_token,
};
use crate::attachments::{
    build_telegram_turn_message, collect_telegram_file_parts, create_telegram_fetch_file,
};
use crate::audience::{telegram_audience_projector, telegram_metadata_projector};
use crate::authorization::TELEGRAM_AUTHORIZATION_CALLBACK_PREFIX;
use crate::authorization_callback::{
    DispatchTelegramAuthorizationCallbackInput, dispatch_telegram_authorization_callback,
};
use crate::defaults::{
    default_events, default_on_message, default_telegram_callback_auth, is_telegram_bot_mentioned,
};
use crate::hitl::{
    TELEGRAM_HITL_CALLBACK_PREFIX, is_telegram_synthetic_response,
    resolve_telegram_input_responses, telegram_callback_input_response,
};
use crate::inbound::{
    TelegramCallbackQuery, TelegramChatType, TelegramInboundContext, TelegramMessage,
    TelegramUpdate, format_telegram_context_block, parse_telegram_update,
};
use crate::state::{
    initial_telegram_state, read_state, state_from_telegram_callback_query,
    state_from_telegram_message, telegram_continuation_token_from_state, to_json_object,
    to_shared_state, write_state,
};
use crate::verify::{
    TelegramVerifyOptions, TelegramWebhookSecretToken, TelegramWebhookVerifier,
    verify_telegram_request,
};

/// Minimal Telegram context (only `telegram`), passed to `on_message`/`on_callback_query` hooks
/// before a session exists, and used as the `C` channel-context type for
/// `ChannelContext<TelegramContext>` in `deliver`/event handlers.
#[derive(Clone)]
pub struct TelegramContext {
    pub telegram: TelegramHandle,
}

/// Per-event handlers for `telegram_channel({ events, .. })`. A superset of eve's narrower
/// `TelegramChannelEvents` interface: adam-channel's `ChannelEvents<C>` unifies every channel
/// around the full 21-event session lifecycle, so this also accepts handlers for
/// `approval.candidate`, `approval.settled`, `context.cleared`, `compaction.requested`,
/// `compaction.completed`, `reasoning.appended`, and `reasoning.completed` — events eve's
/// TypeScript `TelegramChannelEvents` type does not expose for this channel.
pub type TelegramChannelEvents = ChannelEvents<TelegramContext>;

/// Telegram channel credentials. `webhook_verifier` is a custom inbound webhook verifier for
/// forwarded webhooks.
#[derive(Clone, Default)]
pub struct TelegramChannelCredentials {
    pub bot_token: Option<TelegramBotToken>,
    /// Webhook secret token configured via `setWebhook`. Falls back to
    /// `TELEGRAM_WEBHOOK_SECRET_TOKEN` when neither this nor `webhook_verifier` is set.
    pub webhook_secret_token: Option<TelegramWebhookSecretToken>,
    pub webhook_verifier: Option<TelegramWebhookVerifier>,
}

impl TelegramChannelCredentials {
    fn api_credentials(&self) -> TelegramCredentials {
        TelegramCredentials {
            bot_token: self.bot_token.clone(),
        }
    }
}

/// Shorthand input accepted by [`TelegramHandle::post`] / `send_message` / `post_ephemeral`
/// (`string | TelegramMessageBody`). `Body` is rarely constructed relative to `Text`, so the
/// size difference is accepted rather than boxing every call site.
#[derive(Clone, Debug)]
#[allow(clippy::large_enum_variant)]
pub enum TelegramMessageInput {
    Text(String),
    Body(TelegramMessageBody),
}

impl From<&str> for TelegramMessageInput {
    fn from(value: &str) -> Self {
        TelegramMessageInput::Text(value.to_string())
    }
}
impl From<String> for TelegramMessageInput {
    fn from(value: String) -> Self {
        TelegramMessageInput::Text(value)
    }
}
impl From<TelegramMessageBody> for TelegramMessageInput {
    fn from(value: TelegramMessageBody) -> Self {
        TelegramMessageInput::Body(value)
    }
}

/// Target for `receive(telegram, { target })` proactive sessions. `chat_id` is required.
/// `conversation_id` resumes an existing thread; `initial_message` posts a seed message and
/// starts a new thread from it. The two are mutually exclusive: supplying both errors.
///
/// Ids are stored as `String` (matching `TelegramChat.id: string`); like eve's `readChatId`, the
/// target accepts either a JSON number or a string for `chatId` / `conversationId`, and a missing
/// `chatId` surfaces as the channel's own "requires target.chatId" error.
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TelegramReceiveTarget {
    #[serde(default, deserialize_with = "deserialize_chat_id")]
    pub chat_id: String,
    #[serde(default, deserialize_with = "deserialize_optional_chat_id")]
    pub conversation_id: Option<String>,
    #[serde(default)]
    pub initial_message: Option<TelegramReceiveInitialMessage>,
    #[serde(default)]
    pub message_thread_id: Option<i64>,
}

/// eve `readChatId`: a finite number or non-empty string id, normalized to a string.
fn read_chat_id(value: &JsonValue) -> Option<String> {
    match value {
        JsonValue::Number(number) => Some(number.to_string()),
        JsonValue::String(text) if !text.is_empty() => Some(text.clone()),
        _ => None,
    }
}

fn deserialize_chat_id<'de, D: serde::Deserializer<'de>>(de: D) -> Result<String, D::Error> {
    let value = <JsonValue as serde::Deserialize>::deserialize(de)?;
    Ok(read_chat_id(&value).unwrap_or_default())
}

fn deserialize_optional_chat_id<'de, D: serde::Deserializer<'de>>(
    de: D,
) -> Result<Option<String>, D::Error> {
    let value = <JsonValue as serde::Deserialize>::deserialize(de)?;
    Ok(read_chat_id(&value))
}

/// `string | TelegramMessageBody` initial-message input for [`TelegramReceiveTarget`].
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(untagged)]
#[allow(clippy::large_enum_variant)]
pub enum TelegramReceiveInitialMessage {
    Text(String),
    Body(TelegramMessageBody),
}

/// Result of an inbound Telegram message hook. `None` drops the update.
#[derive(Clone, Debug, Default)]
pub struct TelegramInboundResult {
    pub auth: Option<adam_protocol::SessionAuthContext>,
    pub context: Option<Vec<String>>,
    /// Overrides the workflow run title without changing the message sent to the model.
    pub title: Option<String>,
}

/// The `on_message` hook.
pub type TelegramOnMessageFn = Arc<
    dyn Fn(
            TelegramContext,
            TelegramMessage,
        )
            -> Pin<Box<dyn Future<Output = Result<Option<TelegramInboundResult>, BoxError>> + Send>>
        + Send
        + Sync,
>;

/// The `on_callback_query` hook, for callback queries the built-in HITL/authorization handling
/// does not own.
pub type TelegramOnCallbackQueryFn = Arc<
    dyn Fn(
            TelegramContext,
            TelegramCallbackQuery,
        ) -> Pin<Box<dyn Future<Output = Result<(), BoxError>> + Send>>
        + Send
        + Sync,
>;

/// Configuration for [`telegram_channel`] / [`try_telegram_channel`].
#[derive(Clone, Default)]
pub struct TelegramChannelConfig {
    /// API transport overrides (base URLs). Credentials are supplied separately via
    /// `credentials`.
    pub api: TelegramApiOptions,
    /// Bot username (without `@`) used to detect mentions and `/command@bot` in group chats.
    pub bot_username: Option<String>,
    /// Bot token and inbound webhook verification settings.
    pub credentials: TelegramChannelCredentials,
    /// Per-event handler overrides, merged over [`crate::defaults::default_events`].
    pub events: TelegramChannelEvents,
    /// Handler for non-HITL callback queries.
    pub on_callback_query: Option<TelegramOnCallbackQueryFn>,
    /// Inbound message hook. Defaults to Telegram user auth and dispatch gating.
    pub on_message: Option<TelegramOnMessageFn>,
    /// Overrides the default webhook route path (`/eve/v1/telegram`).
    pub route: Option<String>,
    /// Policy for accepted messages that arrive while a turn is active.
    pub turn_policy: Option<TurnPolicy>,
    /// Inbound upload policy for Telegram photos and documents.
    pub upload_policy: UploadPolicyInput,
}

/// Runtime pieces of a [`TelegramChannelConfig`] needed by [`TelegramHandle`] and the dispatch
/// functions, shared behind an `Arc`.
struct TelegramRuntime {
    client: reqwest::Client,
    api: TelegramApiOptions,
    credentials: TelegramChannelCredentials,
    bot_username: Option<String>,
}

/// Low-level Telegram handle on every channel context as `ctx.channel.telegram`. `request`
/// issues a raw Bot API call by method name and returns the decoded response. `post` and
/// `send_message` are identical: each sends a message, splitting text over the 4096-character
/// cap into multiple messages and resolving to the first. `start_typing` sends a chat action
/// (defaults to `typing`) and never errors: it logs and swallows failures.
#[derive(Clone)]
pub struct TelegramHandle {
    runtime: Arc<TelegramRuntime>,
    state: SharedAdapterState,
    session: Option<SessionHandle>,
    pub bot_username: Option<String>,
    pub chat_id: String,
    pub chat_type: Option<TelegramChatType>,
    pub conversation_id: Option<String>,
    pub message_thread_id: Option<i64>,
}

impl TelegramHandle {
    pub async fn request(
        &self,
        method: &str,
        body: Option<&JsonMap<String, JsonValue>>,
    ) -> Result<TelegramApiResponse, BoxError> {
        call_telegram_api(CallTelegramApiInput {
            api_base_url: self.runtime.api.api_base_url.as_deref(),
            body,
            bot_token: self.runtime.credentials.bot_token.as_ref(),
            client: &self.runtime.client,
            method,
        })
        .await
    }

    pub async fn post(
        &self,
        message: impl Into<TelegramMessageInput>,
    ) -> Result<TelegramMessageResult, BoxError> {
        self.post_telegram_message(message.into(), true).await
    }

    pub async fn send_message(
        &self,
        message: impl Into<TelegramMessageInput>,
    ) -> Result<TelegramMessageResult, BoxError> {
        self.post_telegram_message(message.into(), true).await
    }

    /// Posts a group or supergroup message visible only to `user_id`.
    pub async fn post_ephemeral(
        &self,
        user_id: &str,
        message: impl Into<TelegramMessageInput>,
        callback_query_id: Option<&str>,
    ) -> Result<TelegramMessageResult, BoxError> {
        let mut body = match message.into() {
            TelegramMessageInput::Text(text) => TelegramMessageBody::text(text),
            TelegramMessageInput::Body(body) => body,
        };
        body.ephemeral_message_parameters = Some(TelegramEphemeralMessageParameters {
            callback_query_id: callback_query_id.map(str::to_string),
            receiver_user_id: user_id.to_string(),
        });
        self.post_telegram_message(TelegramMessageInput::Body(body), false)
            .await
    }

    pub async fn start_typing(&self, action: Option<&str>) {
        let action = action.unwrap_or("typing");
        let current = read_state(&self.state);
        let Some(chat_id) = current.chat_id.filter(|id| !id.is_empty()) else {
            return;
        };
        if let Err(error) = send_telegram_chat_action(
            &self.runtime.client,
            &self.runtime.api,
            &self.runtime.credentials.api_credentials(),
            action,
            &chat_id,
            current.message_thread_id,
        )
        .await
        {
            tracing::error!(chat_id = %chat_id, error = %error, "Telegram typing indicator failed — swallowed");
        }
    }

    pub async fn answer_callback_query(
        &self,
        callback_query_id: &str,
        show_alert: Option<bool>,
        text: Option<&str>,
    ) -> Result<TelegramApiResponse, BoxError> {
        answer_telegram_callback_query(
            &self.runtime.client,
            &self.runtime.api,
            &self.runtime.credentials.api_credentials(),
            callback_query_id,
            show_alert,
            text,
        )
        .await
    }

    pub async fn edit_message_reply_markup(
        &self,
        message_id: &str,
        reply_markup: Option<&JsonValue>,
    ) -> Result<TelegramApiResponse, BoxError> {
        let chat_id = self.require_chat_id("reply-markup edit")?;
        edit_telegram_message_reply_markup(
            &self.runtime.client,
            &self.runtime.api,
            &self.runtime.credentials.api_credentials(),
            &chat_id,
            message_id,
            reply_markup,
        )
        .await
    }

    pub async fn edit_message_text(
        &self,
        message_id: &str,
        reply_markup: Option<&JsonValue>,
        text: &str,
    ) -> Result<TelegramApiResponse, BoxError> {
        let chat_id = self.require_chat_id("text edit")?;
        edit_telegram_message_text(
            &self.runtime.client,
            &self.runtime.api,
            &self.runtime.credentials.api_credentials(),
            &chat_id,
            message_id,
            reply_markup,
            text,
        )
        .await
    }

    fn require_chat_id(&self, what: &str) -> Result<String, BoxError> {
        let current = read_state(&self.state);
        current
            .chat_id
            .filter(|id| !id.is_empty())
            .ok_or_else(|| format!("telegramChannel: missing chat id for {what}.").into())
    }

    async fn post_telegram_message(
        &self,
        message: TelegramMessageInput,
        anchor: bool,
    ) -> Result<TelegramMessageResult, BoxError> {
        let body = match message {
            TelegramMessageInput::Text(text) => TelegramMessageBody::text(text),
            TelegramMessageInput::Body(body) => body,
        };
        let chunks = split_telegram_message_text(&body.text);
        let mut first: Option<TelegramMessageResult> = None;
        for (index, text) in chunks.into_iter().enumerate() {
            let chunk_body = if index == 0 {
                TelegramMessageBody {
                    text,
                    ..body.clone()
                }
            } else {
                TelegramMessageBody {
                    text,
                    ephemeral_message_parameters: body.ephemeral_message_parameters.clone(),
                    ..Default::default()
                }
            };
            let posted = if anchor {
                self.send_one(chunk_body).await?
            } else {
                self.send_message_low(chunk_body).await?
            };
            if first.is_none() {
                first = Some(posted);
            }
        }
        Ok(first.unwrap_or_default())
    }

    async fn send_one(&self, body: TelegramMessageBody) -> Result<TelegramMessageResult, BoxError> {
        let posted = self.send_message_low(body).await?;
        self.anchor(&posted)?;
        Ok(posted)
    }

    async fn send_message_low(
        &self,
        mut body: TelegramMessageBody,
    ) -> Result<TelegramMessageResult, BoxError> {
        let current = read_state(&self.state);
        let chat_id = current.chat_id.filter(|id| !id.is_empty()).ok_or_else(|| {
            BoxError::from("telegramChannel: missing chat id for outbound message.")
        })?;
        if body.message_thread_id.is_none() {
            body.message_thread_id = current.message_thread_id;
        }
        send_telegram_message(
            &self.runtime.client,
            &self.runtime.api,
            &self.runtime.credentials.api_credentials(),
            &chat_id,
            &body,
        )
        .await
    }

    fn anchor(&self, posted: &TelegramMessageResult) -> Result<(), BoxError> {
        let mut current = read_state(&self.state);
        let chat_type = current.chat_type.or(posted.chat_type);
        if current.chat_type.is_none() && posted.chat_type.is_some() {
            current.chat_type = posted.chat_type;
        }
        let should_anchor = matches!(
            chat_type,
            Some(TelegramChatType::Group) | Some(TelegramChatType::Supergroup)
        );
        if posted.id.is_empty() || !should_anchor {
            write_state(&self.state, &current);
            return Ok(());
        }
        current.conversation_id = Some(posted.id.clone());
        let chat_id = current.chat_id.clone();
        let message_thread_id = current.message_thread_id;
        write_state(&self.state, &current);
        if let Some(chat_id) = chat_id.filter(|id| !id.is_empty())
            && let Some(session) = &self.session
            && let Some(continuation) = session.continuation()
        {
            continuation.alias(&telegram_continuation_token(
                &chat_id,
                Some(&posted.id),
                message_thread_id,
            ))?;
        }
        Ok(())
    }
}

fn build_telegram_handle(
    runtime: Arc<TelegramRuntime>,
    state: SharedAdapterState,
    session: Option<SessionHandle>,
) -> TelegramHandle {
    let current = read_state(&state);
    TelegramHandle {
        bot_username: current
            .bot_username
            .clone()
            .or_else(|| runtime.bot_username.clone()),
        chat_id: current.chat_id.clone().unwrap_or_default(),
        chat_type: current.chat_type,
        conversation_id: current.conversation_id.clone(),
        message_thread_id: current.message_thread_id,
        runtime,
        state,
        session,
    }
}

fn rebuild_telegram_context(
    state: SharedAdapterState,
    session: SessionHandle,
    runtime: Arc<TelegramRuntime>,
) -> Result<TelegramContext, BoxError> {
    Ok(TelegramContext {
        telegram: build_telegram_handle(runtime, state, Some(session)),
    })
}

/// Telegram channel factory for webhook updates and proactive messages.
pub fn telegram_channel(config: TelegramChannelConfig) -> Channel {
    try_telegram_channel(config).unwrap_or_else(|error| panic!("{error}"))
}

/// [`telegram_channel`] returning configuration errors instead of panicking.
pub fn try_telegram_channel(config: TelegramChannelConfig) -> Result<Channel, BoxError> {
    let upload_policy = Arc::new(merge_upload_policy(config.upload_policy.clone(), None)?);
    let on_message: TelegramOnMessageFn = config
        .on_message
        .clone()
        .unwrap_or_else(|| Arc::new(|ctx, message| Box::pin(default_on_message(ctx, message))));
    let merged_events = merge_events(default_events(), config.events.clone());
    let runtime = Arc::new(TelegramRuntime {
        client: reqwest::Client::new(),
        api: config.api.clone(),
        credentials: config.credentials.clone(),
        bot_username: config.bot_username.clone(),
    });
    let bot_username = config.bot_username.clone();
    let route_path = config
        .route
        .clone()
        .unwrap_or_else(|| "/eve/v1/telegram".to_string());
    let on_callback_query = config.on_callback_query.clone();
    let credentials_for_verify = config.credentials.clone();
    let route_upload_policy = upload_policy.clone();

    let route = post(route_path, move |req: ChannelRequest, args| {
        let runtime = runtime.clone();
        let credentials = credentials_for_verify.clone();
        let on_message = on_message.clone();
        let on_callback_query = on_callback_query.clone();
        let upload_policy = route_upload_policy.clone();
        let bot_username = bot_username.clone();
        async move {
            let Some(body) = verify_inbound(&req, &credentials).await else {
                return Ok(ChannelResponse::text(
                    StatusCode::UNAUTHORIZED,
                    "unauthorized",
                ));
            };

            let raw: JsonValue = match serde_json::from_str(&body) {
                Ok(value) => value,
                Err(error) => {
                    tracing::warn!(error = %error, "inbound Telegram body is not valid JSON");
                    return Ok(ChannelResponse::text(StatusCode::OK, "ok"));
                }
            };

            let Some(update) = parse_telegram_update(&raw) else {
                return Ok(ChannelResponse::text(StatusCode::OK, "ok"));
            };

            match update {
                TelegramUpdate::Message(message) => {
                    let runtime = runtime.clone();
                    let on_message = on_message.clone();
                    let upload_policy = upload_policy.clone();
                    let bot_username = bot_username.clone();
                    let from = args.from.clone();
                    args.wait_until(async move {
                        dispatch_message(
                            runtime,
                            on_message,
                            upload_policy,
                            bot_username,
                            message,
                            from,
                        )
                        .await;
                    });
                    Ok(ChannelResponse::text(StatusCode::OK, "ok"))
                }
                TelegramUpdate::CallbackQuery(query) => {
                    let runtime = runtime.clone();
                    let on_callback_query = on_callback_query.clone();
                    let bot_username = bot_username.clone();
                    let from = args.from.clone();
                    let resolve_session = args.resolve_session.clone();
                    args.wait_until(async move {
                        dispatch_callback_query(
                            runtime,
                            on_callback_query,
                            bot_username,
                            query,
                            from,
                            resolve_session,
                        )
                        .await;
                    });
                    Ok(ChannelResponse::text(StatusCode::OK, "ok"))
                }
            }
        }
    });

    let fetch_file = create_telegram_fetch_file(
        reqwest::Client::new(),
        config.api.clone(),
        config.credentials.api_credentials(),
        (*upload_policy).clone(),
    );

    let context_runtime = Arc::new(TelegramRuntime {
        client: reqwest::Client::new(),
        api: config.api.clone(),
        credentials: config.credentials.clone(),
        bot_username: config.bot_username.clone(),
    });
    let receive_runtime = context_runtime.clone();
    let receive_bot_username = config.bot_username.clone();

    let mut definition = ChannelDefinition::<TelegramContext>::new(vec![route])
        .kind_hint("telegram")
        .state(initial_telegram_state(config.bot_username.as_deref()))
        .context(move |state, session| {
            rebuild_telegram_context(state, session, context_runtime.clone())
        })
        .metadata(telegram_metadata_projector)
        .audience(telegram_audience_projector)
        .fetch_file(fetch_file)
        .deliver(
            move |payload: ChannelDelivery, ctx: ChannelContext<TelegramContext>| async move {
                deliver_telegram(payload, ctx).await
            },
        )
        .events(merged_events)
        .receive(move |input: ReceiveInput, ctx: ChannelReceiveContext| {
            let runtime = receive_runtime.clone();
            let bot_username = receive_bot_username.clone();
            async move { receive_telegram(input, ctx, runtime, bot_username).await }
        });
    if config.upload_policy != UploadPolicyInput::Default {
        definition = definition.upload_policy(config.upload_policy.clone());
    }
    if let Some(turn_policy) = config.turn_policy {
        definition = definition.turn_policy(turn_policy);
    }

    Ok(try_define_channel(definition)?)
}

async fn deliver_telegram(
    payload: ChannelDelivery,
    ctx: ChannelContext<TelegramContext>,
) -> Result<Option<ChannelDeliveryReplacement>, BoxError> {
    let responses = payload.input_responses.clone().unwrap_or_default();
    if responses.iter().any(is_telegram_synthetic_response) {
        let mut current = read_state(&ctx.state);
        let resolved = resolve_telegram_input_responses(&mut current.hitl, &responses);
        write_state(&ctx.state, &current);
        if !resolved.is_empty() {
            return Ok(Some(ChannelDeliveryReplacement {
                input_responses: Some(resolved),
                context: payload.context.clone(),
                history: payload.history.clone(),
                ..Default::default()
            }));
        }
        if let Some(message) = &payload.message {
            return Ok(Some(ChannelDeliveryReplacement {
                message: Some(message.clone()),
                context: payload.context.clone(),
                history: payload.history.clone(),
                ..Default::default()
            }));
        }
        return Ok(Some(ChannelDeliveryReplacement::default()));
    }
    Ok(None)
}

async fn receive_telegram(
    input: ReceiveInput,
    ctx: ChannelReceiveContext,
    runtime: Arc<TelegramRuntime>,
    bot_username: Option<String>,
) -> Result<adam_channel::Delivery, BoxError> {
    adam_protocol::session::validate_delivery_idempotency_key(input.idempotency_key.as_deref())?;
    let target: TelegramReceiveTarget = input
        .target_as()
        .map_err(|error| format!("invalid telegram receive target: {error}"))?;
    if target.chat_id.is_empty() {
        return Err("telegramChannel().receive requires target.chatId.".into());
    }
    if target.initial_message.is_some() && target.conversation_id.is_some() {
        return Err("telegramChannel().receive: `conversationId` and `initialMessage` are mutually exclusive.".into());
    }

    let mut receive_state = initial_telegram_state(bot_username.as_deref());
    receive_state.chat_id = Some(target.chat_id.clone());
    receive_state.conversation_id = target.conversation_id.clone();
    receive_state.message_thread_id = target.message_thread_id;

    if let Some(initial_message) = &target.initial_message {
        let shared_state = to_shared_state(&receive_state);
        let handle = build_telegram_handle(runtime, shared_state.clone(), None);
        let message: TelegramMessageInput = match initial_message {
            TelegramReceiveInitialMessage::Text(text) => TelegramMessageInput::Text(text.clone()),
            TelegramReceiveInitialMessage::Body(body) => TelegramMessageInput::Body(body.clone()),
        };
        handle.send_message(message).await?;
        // eve's handle mutates `receiveState` in place: the posted message hydrates `chatType`
        // and anchors group sessions under its message id before the token is derived.
        receive_state = read_state(&shared_state);
    }

    let token = telegram_continuation_token_from_state(&receive_state);
    let source = ctx.from(&token)?;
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
                state: Some(to_json_object(&receive_state)),
                ..Default::default()
            },
        )
        .await
}

async fn verify_inbound(
    req: &ChannelRequest,
    credentials: &TelegramChannelCredentials,
) -> Option<String> {
    let options = TelegramVerifyOptions {
        secret_token: if credentials.webhook_verifier.is_some() {
            None
        } else {
            credentials.webhook_secret_token.clone()
        },
        webhook_verifier: credentials.webhook_verifier.clone(),
    };
    match verify_telegram_request(req, &options).await {
        Ok(body) => Some(body),
        Err(error) => {
            tracing::warn!(error = %error, "telegram inbound verification failed");
            None
        }
    }
}

async fn dispatch_message(
    runtime: Arc<TelegramRuntime>,
    on_message: TelegramOnMessageFn,
    upload_policy: Arc<UploadPolicy>,
    bot_username: Option<String>,
    message: TelegramMessage,
    from: ChannelFrom,
) {
    if message.from.as_ref().is_some_and(|from| from.is_bot) {
        return;
    }

    let telegram_state = state_from_telegram_message(&message, bot_username.as_deref());
    let shared_state = to_shared_state(&telegram_state);
    let telegram_ctx = TelegramContext {
        telegram: build_telegram_handle(runtime, shared_state.clone(), None),
    };

    let result = match on_message(telegram_ctx, message.clone()).await {
        Ok(result) => result,
        Err(error) => {
            tracing::error!(error = %error, "message handler failed");
            return;
        }
    };
    let Some(result) = result else {
        return;
    };

    let file_parts = collect_telegram_file_parts(&message.attachments, &upload_policy);
    let text_or_caption = if !message.text.is_empty() {
        &message.text
    } else {
        &message.caption
    };
    let turn_message = build_telegram_turn_message(text_or_caption, file_parts);
    let context_block = format_telegram_context_block(&TelegramInboundContext {
        bot_username: bot_username.clone(),
        chat_id: message.chat.id.clone(),
        chat_title: message.chat.title.clone(),
        chat_type: Some(message.chat.chat_type),
        is_mentioned: Some(is_telegram_bot_mentioned(&message, bot_username.as_deref())),
        message_id: message.message_id.clone(),
        message_thread_id: message.message_thread_id,
        user_id: message.from.as_ref().map(|user| user.id.clone()),
        username: message.from.as_ref().and_then(|user| user.username.clone()),
    });
    let mut context_list = vec![context_block];
    context_list.extend(result.context.clone().unwrap_or_default());

    let reply_input_responses = message
        .reply_to_message
        .as_ref()
        .filter(|reply| {
            reply.from.as_ref().is_some_and(|from| from.is_bot)
                && !text_or_caption.trim().is_empty()
        })
        .map(|reply| {
            vec![crate::hitl::telegram_reply_input_response(
                &reply.message_id,
                text_or_caption,
            )]
        });

    let final_state = read_state(&shared_state);
    let token = telegram_continuation_token_from_state(&final_state);
    let source = match from(&token) {
        Ok(source) => source,
        Err(error) => {
            tracing::error!(error = %error, "message delivery failed");
            return;
        }
    };

    let payload = SendPayload {
        context: Some(context_list),
        input_responses: reply_input_responses,
        message: Some(turn_message),
        ..Default::default()
    };
    if let Err(error) = source
        .internal_deliver(
            payload,
            ChannelAddressDeliveryOptions {
                auth: result.auth,
                state: Some(to_json_object(&final_state)),
                title: result.title,
                ..Default::default()
            },
        )
        .await
    {
        tracing::error!(error = %error, "message delivery failed");
    }
}

async fn dispatch_callback_query(
    runtime: Arc<TelegramRuntime>,
    on_callback_query: Option<TelegramOnCallbackQueryFn>,
    bot_username: Option<String>,
    query: TelegramCallbackQuery,
    from: ChannelFrom,
    resolve_session: ChannelResolveSession,
) {
    let telegram_state = state_from_telegram_callback_query(&query, bot_username.as_deref());
    let shared_state = to_shared_state(&telegram_state);
    let telegram_ctx = TelegramContext {
        telegram: build_telegram_handle(runtime, shared_state.clone(), None),
    };

    if query
        .data
        .as_deref()
        .is_some_and(|data| data.starts_with(TELEGRAM_AUTHORIZATION_CALLBACK_PREFIX))
    {
        let continuation_token = telegram_continuation_token_from_state(&read_state(&shared_state));
        dispatch_telegram_authorization_callback(DispatchTelegramAuthorizationCallbackInput {
            continuation_token,
            query,
            resolve_session,
            state: shared_state,
            telegram: telegram_ctx,
        })
        .await;
        return;
    }

    if let Some(data) = query
        .data
        .as_deref()
        .filter(|data| data.starts_with(TELEGRAM_HITL_CALLBACK_PREFIX))
    {
        let data = data.to_string();
        let current = read_state(&shared_state);
        let result = if query.message.is_some() && current.chat_id.is_some() {
            let token = telegram_continuation_token_from_state(&current);
            Some(match from(&token) {
                Ok(source) => {
                    source
                        .respond(
                            vec![telegram_callback_input_response(&data)],
                            ChannelRespondOptions {
                                auth: default_telegram_callback_auth(&query),
                                ..Default::default()
                            },
                        )
                        .await
                }
                Err(error) => Err(error),
            })
        } else {
            None
        };
        let inactive = result.as_ref().is_some_and(|result| {
            result
                .as_ref()
                .is_err_and(|error| is_unanswerable_response_error(error.as_ref()))
        });
        let acknowledgement = telegram_ctx.telegram.answer_callback_query(
            &query.id,
            None,
            Some(if inactive {
                INACTIVE_REQUEST_NOTICE
            } else {
                "Answer received."
            }),
        );
        let retirement = async {
            if inactive {
                retire_inactive_telegram_prompt(&telegram_ctx.telegram, &query).await
            } else {
                Ok(())
            }
        };
        // A slow card edit must not delay the callback acknowledgement.
        let (acknowledged, retired) = futures::join!(acknowledgement, retirement);
        if let Err(error) = acknowledged {
            tracing::warn!(%error, "Telegram callback-query acknowledgement failed");
        }
        if let Err(error) = retired {
            tracing::warn!(%error, "inactive Telegram prompt edit failed");
        }
        if let Some(Err(error)) = result
            && !inactive
        {
            tracing::error!(%error, "callback query delivery failed");
        }
        return;
    }

    if let Some(handler) = &on_callback_query {
        if let Err(error) = handler(telegram_ctx, query).await {
            tracing::error!(error = %error, "custom callback-query handler failed");
        }
        return;
    }

    if let Err(error) = telegram_ctx
        .telegram
        .answer_callback_query(&query.id, None, Some("Unsupported action."))
        .await
    {
        tracing::warn!(error = %error, "Telegram unsupported callback-query acknowledgement failed");
    }
}

async fn retire_inactive_telegram_prompt(
    telegram: &TelegramHandle,
    query: &TelegramCallbackQuery,
) -> Result<(), BoxError> {
    let Some(message) = &query.message else {
        return Ok(());
    };
    let empty_markup = serde_json::json!({ "inline_keyboard": [] });
    // Presentation text comes from the verified webhook; it does not decide inactivity.
    if let Some(text) = query
        .raw
        .get("message")
        .and_then(|message| message.get("text"))
        .and_then(JsonValue::as_str)
        .filter(|text| !text.is_empty())
    {
        telegram
            .edit_message_text(
                &message.message_id,
                Some(&empty_markup),
                &format!("{text}\n\n{INACTIVE_PROMPT_LABEL}"),
            )
            .await?;
    } else {
        telegram
            .edit_message_reply_markup(&message.message_id, Some(&empty_markup))
            .await?;
    }
    Ok(())
}

/// `{ ...defaultEvents, ...config.events }`: every field in `overrides` that is `Some` wins;
/// otherwise the corresponding default handler is kept.
fn merge_events(base: TelegramChannelEvents, over: TelegramChannelEvents) -> TelegramChannelEvents {
    TelegramChannelEvents {
        approval_candidate: over.approval_candidate.or(base.approval_candidate),
        approval_settled: over.approval_settled.or(base.approval_settled),
        context_cleared: over.context_cleared.or(base.context_cleared),
        compaction_requested: over.compaction_requested.or(base.compaction_requested),
        compaction_completed: over.compaction_completed.or(base.compaction_completed),
        turn_started: over.turn_started.or(base.turn_started),
        actions_requested: over.actions_requested.or(base.actions_requested),
        action_partial: over.action_partial.or(base.action_partial),
        action_result: over.action_result.or(base.action_result),
        message_completed: over.message_completed.or(base.message_completed),
        message_appended: over.message_appended.or(base.message_appended),
        reasoning_appended: over.reasoning_appended.or(base.reasoning_appended),
        reasoning_completed: over.reasoning_completed.or(base.reasoning_completed),
        input_requested: over.input_requested.or(base.input_requested),
        input_resolved: over.input_resolved.or(base.input_resolved),
        turn_failed: over.turn_failed.or(base.turn_failed),
        turn_completed: over.turn_completed.or(base.turn_completed),
        turn_cancelled: over.turn_cancelled.or(base.turn_cancelled),
        session_waiting: over.session_waiting.or(base.session_waiting),
        authorization_required: over.authorization_required.or(base.authorization_required),
        authorization_completed: over
            .authorization_completed
            .or(base.authorization_completed),
        session_failed: over.session_failed.or(base.session_failed),
        session_completed: over.session_completed.or(base.session_completed),
    }
}

#[cfg(test)]
#[path = "channel_route_tests.rs"]
mod channel_route_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use adam_context::keys::{
        CONTINUATION_HOOK_TOKENS_KEY, CONTINUATION_TOKEN_KEY, SESSION_ID_KEY,
    };
    use adam_context::{ContextContainer, ContextReaderExt, share};
    use adam_protocol::InputResponse;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn runtime_for(server: &MockServer) -> Arc<TelegramRuntime> {
        Arc::new(TelegramRuntime {
            client: reqwest::Client::new(),
            api: TelegramApiOptions {
                api_base_url: Some(server.uri()),
                file_base_url: None,
            },
            credentials: TelegramChannelCredentials {
                bot_token: Some("bot-token".into()),
                webhook_secret_token: None,
                webhook_verifier: None,
            },
            bot_username: Some("testbot".to_string()),
        })
    }

    fn session_handle_with_token(token: &str) -> SessionHandle {
        let mut container = ContextContainer::new();
        container.set(&SESSION_ID_KEY, "session-1".to_string());
        container.set(&CONTINUATION_TOKEN_KEY, format!("telegram:{token}"));
        adam_channel::session::build_session_handle(share(container))
    }

    async fn mount_send_message(server: &MockServer, body: serde_json::Value) {
        Mock::given(method("POST"))
            .and(path("/botbot-token/sendMessage"))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .mount(server)
            .await;
    }

    #[tokio::test]
    async fn post_splits_long_text_into_multiple_sends_and_returns_the_first_result() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/botbot-token/sendMessage"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "ok": true,
                "result": { "message_id": 1, "chat": { "id": "42", "type": "private" } },
            })))
            .mount(&server)
            .await;

        let mut state = crate::state::initial_telegram_state(None);
        state.chat_id = Some("42".to_string());
        state.chat_type = Some(TelegramChatType::Private);
        let handle = build_telegram_handle(
            runtime_for(&server),
            crate::state::to_shared_state(&state),
            None,
        );

        let long_text = format!("{}\n{}", "a".repeat(4090), "b".repeat(20));
        let posted = handle.post(long_text).await.unwrap();
        assert_eq!(posted.id, "1");

        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 2);
    }

    #[tokio::test]
    async fn post_anchors_the_conversation_in_group_chats_and_aliases_the_continuation() {
        let server = MockServer::start().await;
        mount_send_message(
            &server,
            serde_json::json!({
                "ok": true,
                "result": { "message_id": 55, "chat": { "id": "-1001", "type": "group" } },
            }),
        )
        .await;

        let mut state = crate::state::initial_telegram_state(None);
        state.chat_id = Some("-1001".to_string());
        state.chat_type = Some(TelegramChatType::Group);
        let shared_state = crate::state::to_shared_state(&state);
        let session = session_handle_with_token("-1001::");
        let handle = build_telegram_handle(
            runtime_for(&server),
            shared_state.clone(),
            Some(session.clone()),
        );

        handle.post("hi").await.unwrap();

        let current = read_state(&shared_state);
        assert_eq!(current.conversation_id.as_deref(), Some("55"));

        let ctx = session.context();
        let guard = ctx.lock();
        assert_eq!(
            guard.get(&CONTINUATION_TOKEN_KEY).unwrap(),
            "telegram:-1001::55"
        );
        assert!(
            guard
                .get(&CONTINUATION_HOOK_TOKENS_KEY)
                .unwrap()
                .contains(&"telegram:-1001::".to_string())
        );
    }

    #[tokio::test]
    async fn post_does_not_anchor_private_chats() {
        let server = MockServer::start().await;
        mount_send_message(
            &server,
            serde_json::json!({
                "ok": true,
                "result": { "message_id": 9, "chat": { "id": "42", "type": "private" } },
            }),
        )
        .await;

        let mut state = crate::state::initial_telegram_state(None);
        state.chat_id = Some("42".to_string());
        state.chat_type = Some(TelegramChatType::Private);
        let shared_state = crate::state::to_shared_state(&state);
        let handle = build_telegram_handle(runtime_for(&server), shared_state.clone(), None);

        handle.post("hi").await.unwrap();

        assert_eq!(read_state(&shared_state).conversation_id, None);
    }

    #[tokio::test]
    async fn post_ephemeral_sets_ephemeral_parameters_and_never_anchors() {
        let server = MockServer::start().await;
        mount_send_message(
            &server,
            serde_json::json!({
                "ok": true,
                "result": { "message_id": 7, "chat": { "id": "-1001", "type": "group" } },
            }),
        )
        .await;

        let mut state = crate::state::initial_telegram_state(None);
        state.chat_id = Some("-1001".to_string());
        state.chat_type = Some(TelegramChatType::Group);
        let shared_state = crate::state::to_shared_state(&state);
        let handle = build_telegram_handle(runtime_for(&server), shared_state.clone(), None);

        handle
            .post_ephemeral("77", "you only", Some("cb1"))
            .await
            .unwrap();

        // Ephemeral posts never anchor the conversation, even in a group chat.
        assert_eq!(read_state(&shared_state).conversation_id, None);

        let requests = server.received_requests().await.unwrap();
        let body: serde_json::Value = requests[0].body_json().unwrap();
        assert_eq!(
            body["ephemeral_message_parameters"],
            serde_json::json!({ "callback_query_id": "cb1", "receiver_user_id": "77" })
        );
    }

    #[tokio::test]
    async fn edit_and_send_methods_error_with_a_descriptive_message_when_chat_id_is_missing() {
        let server = MockServer::start().await;
        let state = crate::state::initial_telegram_state(None);
        let handle = build_telegram_handle(
            runtime_for(&server),
            crate::state::to_shared_state(&state),
            None,
        );

        let send_error = handle.post("hi").await.unwrap_err();
        assert!(
            send_error
                .to_string()
                .contains("missing chat id for outbound message")
        );

        let edit_text_error = handle.edit_message_text("1", None, "hi").await.unwrap_err();
        assert!(
            edit_text_error
                .to_string()
                .contains("missing chat id for text edit")
        );

        let edit_markup_error = handle
            .edit_message_reply_markup("1", None)
            .await
            .unwrap_err();
        assert!(
            edit_markup_error
                .to_string()
                .contains("missing chat id for reply-markup edit")
        );
    }

    #[tokio::test]
    async fn start_typing_is_a_silent_no_op_without_a_chat_id() {
        let server = MockServer::start().await;
        let state = crate::state::initial_telegram_state(None);
        let handle = build_telegram_handle(
            runtime_for(&server),
            crate::state::to_shared_state(&state),
            None,
        );
        // Should not panic or make any request.
        handle.start_typing(None).await;
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn answer_callback_query_forwards_to_the_bot_api() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/botbot-token/answerCallbackQuery"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({ "ok": true })),
            )
            .mount(&server)
            .await;
        let state = crate::state::initial_telegram_state(None);
        let handle = build_telegram_handle(
            runtime_for(&server),
            crate::state::to_shared_state(&state),
            None,
        );
        let response = handle
            .answer_callback_query("cb1", Some(true), Some("hi"))
            .await
            .unwrap();
        assert!(response.ok);
    }

    #[test]
    fn merge_events_prefers_overrides_and_falls_back_to_defaults() {
        let base = default_events();
        assert!(base.turn_started.is_some());
        assert!(base.approval_candidate.is_none());

        let overrides = TelegramChannelEvents::default()
            .turn_started(|_event, _channel, _ctx| async move { Ok(()) });
        let merged = merge_events(default_events(), overrides);
        assert!(merged.turn_started.is_some());
        // Handlers `default_events()` doesn't declare stay absent after merging.
        assert!(merged.approval_candidate.is_none());
        // Handlers only `default_events()` declares survive the merge.
        assert!(merged.authorization_required.is_some());
    }

    fn channel_context(
        state: SharedAdapterState,
        telegram: TelegramHandle,
    ) -> ChannelContext<TelegramContext> {
        let mut container = ContextContainer::new();
        container.set(&SESSION_ID_KEY, "session-1".to_string());
        let ctx = share(container);
        ChannelContext {
            channel: Arc::new(TelegramContext { telegram }),
            state,
            ctx: ctx.clone(),
            session: adam_channel::session::build_session_handle(ctx),
        }
    }

    #[tokio::test]
    async fn delivery_preservation_is_distinct_from_an_unknown_synthetic_response_drop() {
        let server = MockServer::start().await;
        let state = crate::state::to_shared_state(&crate::state::initial_telegram_state(None));
        let handle = build_telegram_handle(runtime_for(&server), state.clone(), None);
        let ctx = channel_context(state.clone(), handle);
        let message = ChannelDelivery {
            message: Some(adam_protocol::UserContent::text("ordinary input")),
            context: Some(vec!["original context".into()]),
            ..Default::default()
        };
        assert_eq!(deliver_telegram(message, ctx).await.unwrap(), None);

        let handle = build_telegram_handle(runtime_for(&server), state.clone(), None);
        let ctx = channel_context(state.clone(), handle);
        let unknown = ChannelDelivery {
            input_responses: Some(vec![crate::hitl::telegram_callback_input_response(
                "eve:missing",
            )]),
            context: Some(vec!["must not resurrect a dropped callback".into()]),
            ..Default::default()
        };
        assert_eq!(
            deliver_telegram(unknown, ctx).await.unwrap(),
            Some(ChannelDeliveryReplacement::default())
        );
        assert!(read_state(&state).hitl.hitl_callbacks.is_empty());
    }

    #[tokio::test]
    async fn deliver_resolves_synthetic_hitl_responses_through_durable_state() {
        let server = MockServer::start().await;
        let mut telegram_state = crate::state::initial_telegram_state(None);
        telegram_state.hitl.hitl_callbacks.insert(
            "eve:0".to_string(),
            InputResponse {
                option_id: Some("approve".to_string()),
                request_id: "call_1".to_string(),
                text: None,
            },
        );
        let shared_state = crate::state::to_shared_state(&telegram_state);
        let handle = build_telegram_handle(runtime_for(&server), shared_state.clone(), None);
        let ctx = channel_context(shared_state.clone(), handle);

        let payload = ChannelDelivery {
            input_responses: Some(vec![crate::hitl::telegram_callback_input_response("eve:0")]),
            ..Default::default()
        };
        let result = deliver_telegram(payload, ctx).await.unwrap().unwrap();
        assert_eq!(
            result.input_responses,
            Some(vec![InputResponse {
                option_id: Some("approve".to_string()),
                request_id: "call_1".to_string(),
                text: None,
            }])
        );
        assert!(read_state(&shared_state).hitl.hitl_callbacks.is_empty());
    }

    /// eve `telegramChannel.test.ts` "maps compact callback and freeform reply responses through
    /// durable state".
    #[tokio::test]
    async fn maps_compact_callback_and_freeform_reply_responses_through_durable_state() {
        let server = MockServer::start().await;
        let mut telegram_state = crate::state::initial_telegram_state(None);
        telegram_state.hitl.hitl_callbacks.insert(
            "eve:0".to_string(),
            InputResponse {
                option_id: Some("approve".to_string()),
                request_id: "call_1".to_string(),
                text: None,
            },
        );
        telegram_state
            .hitl
            .pending_freeform_replies
            .insert("55".to_string(), "call_2".to_string());
        let shared_state = crate::state::to_shared_state(&telegram_state);
        let handle = build_telegram_handle(runtime_for(&server), shared_state.clone(), None);
        let ctx = channel_context(shared_state, handle);

        let payload = ChannelDelivery {
            input_responses: Some(vec![
                crate::hitl::telegram_callback_input_response("eve:0"),
                crate::hitl::telegram_reply_input_response("55", "because"),
            ]),
            ..Default::default()
        };
        let result = deliver_telegram(payload, ctx).await.unwrap().unwrap();
        assert_eq!(
            result.input_responses,
            Some(vec![
                InputResponse {
                    option_id: Some("approve".to_string()),
                    request_id: "call_1".to_string(),
                    text: None,
                },
                InputResponse {
                    option_id: None,
                    request_id: "call_2".to_string(),
                    text: Some("because".to_string()),
                },
            ])
        );
        assert_eq!(result.context, None);
    }

    #[tokio::test]
    async fn deliver_falls_back_to_a_normal_message_when_a_reply_is_not_a_pending_freeform_answer()
    {
        let server = MockServer::start().await;
        let telegram_state = crate::state::initial_telegram_state(None);
        let shared_state = crate::state::to_shared_state(&telegram_state);
        let handle = build_telegram_handle(runtime_for(&server), shared_state.clone(), None);
        let ctx = channel_context(shared_state.clone(), handle);

        let payload = ChannelDelivery {
            input_responses: Some(vec![crate::hitl::telegram_reply_input_response(
                "99", "hello",
            )]),
            message: Some(adam_protocol::UserContent::text("hello")),
            ..Default::default()
        };
        let result = deliver_telegram(payload, ctx).await.unwrap().unwrap();
        assert_eq!(
            result.message,
            Some(adam_protocol::UserContent::text("hello"))
        );
        assert_eq!(result.input_responses, None);
    }
}

#[cfg(test)]
mod final_upload_policy_tests {
    use super::*;
    #[test]
    fn final_upload_policy_is_absent_when_unspecified_and_merged_when_configured() {
        assert!(
            telegram_channel(TelegramChannelConfig::default())
                .adapter
                .upload_policy
                .is_none()
        );
        let input = UploadPolicyInput::Partial {
            max_bytes: Some(4),
            allowed_media_types: None,
        };
        let channel = telegram_channel(TelegramChannelConfig {
            upload_policy: input.clone(),
            ..Default::default()
        });
        assert_eq!(
            channel.adapter.upload_policy,
            Some(merge_upload_policy(input, None).unwrap())
        );
    }
}
