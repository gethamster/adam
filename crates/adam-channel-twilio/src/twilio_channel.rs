//! `twilioChannel.ts`: the Twilio channel factory, `TwilioHandle`, config and context types, and
//! the inbound message/voice/transcription route handlers.
//!
//! Default text prompts share the native ordered pending-request head.

use std::sync::Arc;

use adam_channel::{
    Channel, ChannelContext, ChannelDefinition, ChannelEvents, ChannelFrom, ChannelMethod,
    ChannelReceiveContext, ChannelRequest, ChannelResponse, ChannelSendOptions, ReceiveInput,
    RouteHandlerArgs, SessionHandle, SharedAdapterState, TurnPolicy, http_route_from,
    route_handler, try_define_channel,
};
use adam_protocol::{ChannelAudience, JsonObject, JsonValue, SessionAuthContext};
use http::StatusCode;

use crate::BoxError;
use crate::BoxFuture;
use crate::api::{
    TwilioApiOptions, TwilioApiResponse, TwilioCredentials, TwilioFormBody, TwilioSendMessageInput,
    TwilioUpdateCallInput, call_twilio_api, send_twilio_message, twilio_continuation_token,
    update_twilio_call,
};
use crate::defaults::{
    default_input_requested, default_message_completed, default_on_text, default_on_voice,
    default_on_voice_transcription, default_prompt_refresh, default_session_failed,
    default_turn_failed,
};
use crate::inbound::{
    TwilioInboundChannel, TwilioInboundContext, TwilioTextMessage, TwilioVoiceCall,
    TwilioVoiceTranscription, format_twilio_context_block, parse_twilio_text_message,
    parse_twilio_voice_call, parse_twilio_voice_transcription,
};
use crate::routing::{
    TwilioPublicBaseUrl, TwilioRoutes, build_twilio_action_url, build_twilio_routes,
    verify_twilio_inbound,
};
use crate::twiml::{
    TwilioGatherTwimlOptions, TwilioHints, empty_twilio_response, gather_speech_twilio_response,
    say_twilio_response,
};
use crate::verify::TwilioWebhookUrl;

/// Twilio auth token, materialized directly or from an async secret provider.
pub type TwilioChannelCredentials = TwilioCredentials;

/// JSON-serializable state for the phone-number conversation.
#[derive(Clone, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TwilioChannelState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_queue: Option<adam_channel::prompt_queue::PromptQueueState>,
    /// Caller / sender phone number.
    pub from: Option<String>,
    /// Twilio number or sender that received the latest session-starting webhook.
    pub to: Option<String>,
    /// Most recent inbound SMS SID when this session was started by text.
    #[serde(default)]
    pub last_message_sid: Option<String>,
    /// Most recent inbound Call SID when this session was started by voice.
    #[serde(default)]
    pub last_call_sid: Option<String>,
}

fn state_to_json(state: &TwilioChannelState) -> JsonObject {
    match serde_json::to_value(state).expect("TwilioChannelState is always serializable") {
        JsonValue::Object(object) => object,
        _ => JsonObject::new(),
    }
}

fn state_from_json(state: &JsonObject) -> TwilioChannelState {
    serde_json::from_value(JsonValue::Object(state.clone())).unwrap_or_default()
}

/// Per-session instrumentation snapshot for Twilio runtime telemetry.
#[derive(Clone, Debug, Default, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TwilioInstrumentationMetadata {
    pub from: Option<String>,
    pub last_call_sid: Option<String>,
    pub last_message_sid: Option<String>,
    pub to: Option<String>,
}

/// Pre-dispatch Twilio context passed to the inbound text, voice, and voice-transcription hooks,
/// and the channel-owned `C` context handed to event handlers and `deliver`.
#[derive(Clone)]
pub struct TwilioContext {
    pub twilio: TwilioHandle,
}

/// Channel context type handed to `ChannelEvents<TwilioContext>` handlers
/// (eve's `TwilioEventContext`).
pub type TwilioChannelContext = ChannelContext<TwilioContext>;
/// Alias kept for naming parity with eve's exported `TwilioEventContext`.
pub type TwilioEventContext = ChannelContext<TwilioContext>;

/// Target accepted by `receive(twilio, { target })` for proactive phone-number sessions.
#[derive(Clone, Debug, Default, PartialEq, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TwilioReceiveTarget {
    pub phone_number: String,
    /// Twilio sender included in the phone-pair continuation token.
    #[serde(default)]
    pub from: Option<String>,
}

/// Result of an inbound Twilio text or transcription hook. Return `None` to drop the webhook
/// without dispatching.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TwilioInboundResult {
    pub auth: Option<SessionAuthContext>,
    /// Overrides the workflow run title without changing the message sent to the model.
    pub title: Option<String>,
}

/// Phone-number allow list for inbound Twilio webhook triggers. `"*"` allows every sender.
#[derive(Clone)]
pub enum TwilioAllowFrom {
    Value(TwilioAllowFromValue),
    Resolver(
        Arc<dyn Fn() -> BoxFuture<'static, Result<TwilioAllowFromValue, BoxError>> + Send + Sync>,
    ),
}

/// A resolved allow-list value: `"*"` (via [`TwilioAllowFromValue::One`]), a single sender, or a
/// list of senders.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TwilioAllowFromValue {
    One(String),
    Many(Vec<String>),
}

impl From<&str> for TwilioAllowFrom {
    fn from(value: &str) -> Self {
        TwilioAllowFrom::Value(TwilioAllowFromValue::One(value.to_string()))
    }
}
impl From<String> for TwilioAllowFrom {
    fn from(value: String) -> Self {
        TwilioAllowFrom::Value(TwilioAllowFromValue::One(value))
    }
}
impl From<Vec<String>> for TwilioAllowFrom {
    fn from(values: Vec<String>) -> Self {
        TwilioAllowFrom::Value(TwilioAllowFromValue::Many(values))
    }
}
impl<const N: usize> From<[&str; N]> for TwilioAllowFrom {
    fn from(values: [&str; N]) -> Self {
        TwilioAllowFrom::Value(TwilioAllowFromValue::Many(
            values.iter().map(|v| v.to_string()).collect(),
        ))
    }
}

async fn is_allowed_from(from: &str, allow_from: &TwilioAllowFrom) -> Result<bool, BoxError> {
    let resolved = match allow_from {
        TwilioAllowFrom::Value(value) => value.clone(),
        TwilioAllowFrom::Resolver(resolver) => resolver().await?,
    };
    Ok(match resolved {
        TwilioAllowFromValue::One(value) => value == "*" || value == from,
        TwilioAllowFromValue::Many(values) => values.iter().any(|v| v == from),
    })
}

/// Result of an inbound Twilio voice hook. Return `None` to reject the call before gathering
/// speech; any other result accepts the call and can override the answering TwiML.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TwilioVoiceResult {
    pub prompt: Option<String>,
    pub language: Option<String>,
    pub voice: Option<String>,
    pub speech_model: Option<String>,
    pub timeout_seconds: Option<u32>,
    pub speech_timeout: Option<String>,
    pub hints: Option<TwilioHints>,
    pub profanity_filter: Option<bool>,
}

/// Inbound text hook.
pub type TwilioOnText = Arc<
    dyn Fn(
            TwilioContext,
            TwilioTextMessage,
        ) -> BoxFuture<'static, Result<Option<TwilioInboundResult>, BoxError>>
        + Send
        + Sync,
>;
/// Inbound voice hook.
pub type TwilioOnVoice = Arc<
    dyn Fn(
            TwilioContext,
            TwilioVoiceCall,
        ) -> BoxFuture<'static, Result<Option<TwilioVoiceResult>, BoxError>>
        + Send
        + Sync,
>;
/// Inbound voice-transcription hook.
pub type TwilioOnVoiceTranscription = Arc<
    dyn Fn(
            TwilioContext,
            TwilioVoiceTranscription,
        ) -> BoxFuture<'static, Result<Option<TwilioInboundResult>, BoxError>>
        + Send
        + Sync,
>;

#[path = "typing.rs"]
mod typing;

/// Messaging defaults for Twilio outbound replies.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TwilioMessagingConfig {
    /// RCS sender agent used for verified RCS traffic received through a Messaging Service.
    pub rcs_sender_id: Option<String>,
    /// Host-controlled Messaging v3 endpoint override, ahead of the general API URL.
    pub messaging_api_url: Option<String>,
    /// Sender phone number. Defaults to the inbound `To` number when available.
    pub from: Option<String>,
    /// Messaging Service SID. Used instead of `from` when supplied.
    pub messaging_service_sid: Option<String>,
    pub status_callback_url: Option<String>,
}

/// Voice webhook defaults for accepting calls and gathering speech.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TwilioVoiceConfig {
    pub prompt: Option<String>,
    pub voice: Option<String>,
    /// Spoken acknowledgement after a transcription webhook is accepted.
    pub acknowledgement: Option<String>,
    pub language: Option<String>,
    pub speech_model: Option<String>,
    pub timeout_seconds: Option<u32>,
    pub speech_timeout: Option<String>,
    pub hints: Option<TwilioHints>,
    pub profanity_filter: Option<bool>,
}

/// Configuration for [`twilio_channel`].
#[derive(Clone, Default)]
pub struct TwilioChannelConfig {
    pub credentials: Option<TwilioChannelCredentials>,
    /// Base route for Twilio webhooks. Defaults to `/eve/v1/twilio` and mounts `/messages`,
    /// `/voice`, and `/voice/transcription` below it.
    pub route: Option<String>,
    pub turn_policy: Option<TurnPolicy>,
    /// Public URL Twilio used for signing. Set this when proxies or local tunnels make the
    /// request URL differ from the configured webhook URL.
    pub webhook_url: Option<TwilioWebhookUrl>,
    /// Public base URL used to render absolute voice `<Gather action>` URLs.
    pub public_base_url: Option<TwilioPublicBaseUrl>,
    /// Exact caller/sender numbers allowed to reach inbound hooks, or `"*"` to allow every
    /// verified Twilio sender. Required — `try_twilio_channel` errors without it.
    pub allow_from: Option<TwilioAllowFrom>,
    pub messaging: Option<TwilioMessagingConfig>,
    pub voice: Option<TwilioVoiceConfig>,
    pub api: TwilioApiOptions,
    /// Inbound text hook. Defaults to phone-number auth and dispatch.
    pub on_text: Option<TwilioOnText>,
    /// Inbound voice hook. Return `None` to reject the call before gathering speech.
    pub on_voice: Option<TwilioOnVoice>,
    /// Inbound voice transcription hook. Defaults to phone-number auth and dispatch.
    pub on_voice_transcription: Option<TwilioOnVoiceTranscription>,
    pub events: Option<ChannelEvents<TwilioContext>>,
}

impl TwilioChannelConfig {
    /// A config with only `allowFrom` set; every other field defaults.
    pub fn new(allow_from: impl Into<TwilioAllowFrom>) -> Self {
        Self {
            allow_from: Some(allow_from.into()),
            ..Default::default()
        }
    }

    fn allow_from(&self) -> &TwilioAllowFrom {
        self.allow_from
            .as_ref()
            .expect("allowFrom is validated by try_twilio_channel before use")
    }
}

/// Low-level Twilio handle exposed to hooks and event handlers.
#[derive(Clone)]
pub struct TwilioHandle {
    /// Caller / sender phone number bound to this conversation.
    pub from: String,
    /// Twilio receiver / sender number for replies, when known.
    pub to: Option<String>,
    /// Most recent call SID, when the session started from a voice transcription.
    pub call_sid: Option<String>,
    credentials: Option<TwilioCredentials>,
    api: TwilioApiOptions,
    default_from: Option<String>,
    default_messaging_service_sid: Option<String>,
    default_status_callback_url: Option<String>,
    typing_target: Option<crate::messaging::TwilioTypingIndicator>,
    typing_state: Option<SharedAdapterState>,
    typing_rcs_sender_id: Option<String>,
    messaging_api_url: Option<String>,
}

/// Per-call overrides for [`TwilioHandle::send_message`].
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TwilioSendMessageOptions {
    /// Recipient phone number. Defaults to the conversation's `from` number.
    pub to: Option<String>,
    /// Sender phone number. Defaults to `messaging.from`, falling back to the inbound `To`.
    pub from: Option<String>,
    pub messaging_service_sid: Option<String>,
    pub status_callback_url: Option<String>,
}

impl TwilioHandle {
    /// Raw Twilio REST API escape hatch: `path` is appended to the API base URL.
    pub async fn request(
        &self,
        path: &str,
        body: TwilioFormBody,
    ) -> Result<TwilioApiResponse, BoxError> {
        call_twilio_api(self.credentials.as_ref(), &self.api, path, &body).await
    }

    /// Sends a text message to this conversation's phone number by default.
    pub async fn send_message(
        &self,
        message: impl Into<String>,
        options: Option<TwilioSendMessageOptions>,
    ) -> Result<TwilioApiResponse, BoxError> {
        let options = options.unwrap_or_default();
        let message = message.into();
        send_twilio_message(TwilioSendMessageInput {
            credentials: self.credentials.as_ref(),
            api: &self.api,
            to: options.to.as_deref().unwrap_or(&self.from),
            body: &message,
            from: options.from.as_deref().or(self.default_from.as_deref()),
            messaging_service_sid: options
                .messaging_service_sid
                .as_deref()
                .or(self.default_messaging_service_sid.as_deref()),
            status_callback_url: options
                .status_callback_url
                .as_deref()
                .or(self.default_status_callback_url.as_deref()),
        })
        .await
    }

    /// Updates a live call with replacement TwiML.
    pub async fn update_call(
        &self,
        call_sid: &str,
        twiml: &str,
    ) -> Result<TwilioApiResponse, BoxError> {
        update_twilio_call(TwilioUpdateCallInput {
            credentials: self.credentials.as_ref(),
            api: &self.api,
            call_sid,
            twiml,
        })
        .await
    }
}

fn build_twilio_handle(
    config: &TwilioChannelConfig,
    from: &str,
    to: Option<String>,
    call_sid: Option<String>,
) -> TwilioHandle {
    let default_from = config
        .messaging
        .as_ref()
        .and_then(|messaging| messaging.from.clone())
        .or_else(|| to.clone());
    TwilioHandle {
        from: from.to_string(),
        to,
        call_sid,
        typing_target: None,
        typing_state: None,
        typing_rcs_sender_id: config
            .messaging
            .as_ref()
            .and_then(|m| m.rcs_sender_id.clone()),
        messaging_api_url: config
            .messaging
            .as_ref()
            .and_then(|m| m.messaging_api_url.clone()),
        credentials: config.credentials.clone(),
        api: config.api.clone(),
        default_from,
        default_messaging_service_sid: config
            .messaging
            .as_ref()
            .and_then(|messaging| messaging.messaging_service_sid.clone()),
        default_status_callback_url: config
            .messaging
            .as_ref()
            .and_then(|messaging| messaging.status_callback_url.clone()),
    }
}

fn non_empty(value: &str) -> Option<&str> {
    if value.is_empty() { None } else { Some(value) }
}

fn rebuild_twilio_context(
    state: &SharedAdapterState,
    config: &TwilioChannelConfig,
) -> Result<TwilioContext, BoxError> {
    let parsed = state_from_json(&state.lock());
    Ok(TwilioContext {
        twilio: TwilioHandle {
            typing_state: Some(state.clone()),
            ..typing::build_message_handle(
                config,
                parsed.from.as_deref().unwrap_or(""),
                parsed.to,
                parsed.last_call_sid,
                parsed.last_message_sid.as_deref(),
            )
        },
    })
}

fn assert_allow_from_configured(config: &TwilioChannelConfig) -> Result<(), BoxError> {
    if config.allow_from.is_none() {
        return Err(
            "twilioChannel requires allowFrom. Use allowFrom: \"*\" to allow all numbers.".into(),
        );
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn merge_channel_events(
    default_events: ChannelEvents<TwilioContext>,
    custom: ChannelEvents<TwilioContext>,
) -> ChannelEvents<TwilioContext> {
    ChannelEvents {
        approval_candidate: custom
            .approval_candidate
            .or(default_events.approval_candidate),
        approval_settled: custom.approval_settled.or(default_events.approval_settled),
        context_cleared: custom.context_cleared.or(default_events.context_cleared),
        compaction_requested: custom
            .compaction_requested
            .or(default_events.compaction_requested),
        compaction_completed: custom
            .compaction_completed
            .or(default_events.compaction_completed),
        turn_started: custom.turn_started.or(default_events.turn_started),
        actions_requested: custom
            .actions_requested
            .or(default_events.actions_requested),
        action_partial: custom.action_partial.or(default_events.action_partial),
        action_result: custom.action_result.or(default_events.action_result),
        message_completed: custom
            .message_completed
            .or(default_events.message_completed),
        message_appended: custom.message_appended.or(default_events.message_appended),
        reasoning_appended: custom
            .reasoning_appended
            .or(default_events.reasoning_appended),
        reasoning_completed: custom
            .reasoning_completed
            .or(default_events.reasoning_completed),
        input_requested: custom.input_requested.or(default_events.input_requested),
        input_resolved: custom.input_resolved.or(default_events.input_resolved),
        turn_failed: custom.turn_failed.or(default_events.turn_failed),
        turn_completed: custom.turn_completed.or(default_events.turn_completed),
        turn_cancelled: custom.turn_cancelled.or(default_events.turn_cancelled),
        session_waiting: custom.session_waiting.or(default_events.session_waiting),
        authorization_required: custom
            .authorization_required
            .or(default_events.authorization_required),
        authorization_completed: custom
            .authorization_completed
            .or(default_events.authorization_completed),
        session_failed: custom.session_failed.or(default_events.session_failed),
        session_completed: custom
            .session_completed
            .or(default_events.session_completed),
    }
}

/// Concrete return type of [`twilio_channel`].
pub type TwilioChannel = Channel;

/// Builds a [`TwilioChannel`], panicking with eve's exact error message when `allowFrom` is
/// missing.
pub fn twilio_channel(config: TwilioChannelConfig) -> TwilioChannel {
    try_twilio_channel(config).unwrap_or_else(|error| panic!("{error}"))
}

/// [`twilio_channel`] returning the `allowFrom` validation error instead of panicking.
pub fn try_twilio_channel(config: TwilioChannelConfig) -> Result<TwilioChannel, BoxError> {
    assert_allow_from_configured(&config)?;
    let routes = build_twilio_routes(config.route.as_deref().unwrap_or("/eve/v1/twilio"));
    let turn_policy = config.turn_policy;
    let config = Arc::new(config);

    let default_events = ChannelEvents::default()
        .input_requested(default_input_requested)
        .input_resolved(
            |_event, channel, _ctx| async move { default_prompt_refresh(channel).await },
        )
        .approval_candidate(
            |_event, channel, _ctx| async move { default_prompt_refresh(channel).await },
        )
        .approval_settled(
            |_event, channel, _ctx| async move { default_prompt_refresh(channel).await },
        )
        .session_waiting(
            |_event, channel, _ctx| async move { default_prompt_refresh(channel).await },
        )
        .context_cleared(|_event, channel, _ctx| async move {
            adam_channel::prompt_queue::clear(&channel.state);
            Ok(())
        })
        .session_completed(|_, channel, _ctx| async move {
            adam_channel::prompt_queue::clear(&channel.state);
            Ok(())
        })
        .message_completed(default_message_completed)
        .turn_failed(default_turn_failed)
        .session_failed(default_session_failed);
    let events = merge_channel_events(default_events, config.events.clone().unwrap_or_default());

    let messages_handler = route_handler({
        let config = config.clone();
        move |request: ChannelRequest, args: RouteHandlerArgs| {
            let config = config.clone();
            async move { handle_twilio_messages(request, args, config).await }
        }
    });
    let voice_handler = route_handler({
        let config = config.clone();
        let routes = routes.clone();
        move |request: ChannelRequest, args: RouteHandlerArgs| {
            let config = config.clone();
            let routes = routes.clone();
            async move { handle_twilio_voice(request, args, config, routes).await }
        }
    });
    let transcription_handler = route_handler({
        let config = config.clone();
        let routes = routes.clone();
        move |request: ChannelRequest, args: RouteHandlerArgs| {
            let config = config.clone();
            let routes = routes.clone();
            async move { handle_twilio_transcription(request, args, config, routes).await }
        }
    });

    let route_definitions = vec![
        http_route_from(
            ChannelMethod::Get,
            routes.messages.clone(),
            messages_handler.clone(),
        ),
        http_route_from(
            ChannelMethod::Post,
            routes.messages.clone(),
            messages_handler,
        ),
        http_route_from(
            ChannelMethod::Get,
            routes.voice.clone(),
            voice_handler.clone(),
        ),
        http_route_from(ChannelMethod::Post, routes.voice.clone(), voice_handler),
        http_route_from(
            ChannelMethod::Get,
            routes.transcription.clone(),
            transcription_handler.clone(),
        ),
        http_route_from(
            ChannelMethod::Post,
            routes.transcription.clone(),
            transcription_handler,
        ),
    ];

    let context_config = config.clone();
    let receive_config = config.clone();

    let mut definition = ChannelDefinition::<TwilioContext>::new(route_definitions)
        .kind_hint("twilio")
        .state(TwilioChannelState::default())
        .metadata(|state: &JsonObject| -> Result<JsonValue, BoxError> {
            let parsed = state_from_json(state);
            Ok(serde_json::to_value(TwilioInstrumentationMetadata {
                from: parsed.from,
                last_call_sid: parsed.last_call_sid,
                last_message_sid: parsed.last_message_sid,
                to: parsed.to,
            })?)
        })
        .audience(|_input| Ok(ChannelAudience::Private))
        .context(move |state: SharedAdapterState, _session: SessionHandle| {
            rebuild_twilio_context(&state, &context_config)
        })
        .deliver(
            |payload, channel: ChannelContext<TwilioContext>| async move {
                if let Some(patch) = &payload.state {
                    channel.state.lock().extend(patch.clone());
                }
                Ok(None)
            },
        )
        .receive(move |input: ReceiveInput, ctx: ChannelReceiveContext| {
            let config = receive_config.clone();
            async move { handle_twilio_receive(input, ctx, config).await }
        })
        .events(events);
    if let Some(turn_policy) = turn_policy {
        definition = definition.turn_policy(turn_policy);
    }

    try_define_channel(definition).map_err(BoxError::from)
}

async fn handle_twilio_receive(
    input: ReceiveInput,
    ctx: ChannelReceiveContext,
    config: Arc<TwilioChannelConfig>,
) -> Result<adam_channel::Delivery, BoxError> {
    adam_protocol::session::validate_delivery_idempotency_key(input.idempotency_key.as_deref())?;
    let target: TwilioReceiveTarget = input.target_as().map_err(|error| -> BoxError {
        format!("invalid twilio receive target: {error}").into()
    })?;
    let phone_number = non_empty(&target.phone_number)
        .ok_or("twilioChannel().receive requires target.phoneNumber.")?
        .to_string();
    let sender_number = target
        .from
        .as_deref()
        .and_then(non_empty)
        .map(str::to_string)
        .or_else(|| config.messaging.as_ref().and_then(|m| m.from.clone()));

    let source = ctx.from(&twilio_continuation_token(
        &phone_number,
        sender_number.as_deref(),
    ))?;
    let state = TwilioChannelState {
        prompt_queue: None,
        from: Some(phone_number),
        to: sender_number,
        last_call_sid: None,
        last_message_sid: None,
    };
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
                state: Some(state_to_json(&state)),
                ..Default::default()
            },
        )
        .await
}

async fn handle_twilio_messages(
    request: ChannelRequest,
    args: RouteHandlerArgs,
    config: Arc<TwilioChannelConfig>,
) -> Result<ChannelResponse, BoxError> {
    let Some(verified) = verify_twilio_inbound(&request, &config).await else {
        return Ok(ChannelResponse::text(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
        ));
    };
    let Some(message) = parse_twilio_text_message(&verified.params) else {
        return Ok(empty_twilio_response());
    };
    if !is_allowed_from(&message.from, config.allow_from()).await? {
        return Ok(ChannelResponse::text(StatusCode::FORBIDDEN, "forbidden"));
    }

    let config = config.clone();
    let from_fn = args.from.clone();
    args.wait_until(async move {
        dispatch_text(config, message, from_fn).await;
    });
    Ok(empty_twilio_response())
}

async fn dispatch_text(
    config: Arc<TwilioChannelConfig>,
    message: TwilioTextMessage,
    from_fn: ChannelFrom,
) {
    let context = TwilioContext {
        twilio: typing::build_message_handle(
            &config,
            &message.from,
            message.to.clone(),
            None,
            message.message_sid.as_deref(),
        ),
    };
    let hook_result = match &config.on_text {
        Some(hook) => hook(context.clone(), message.clone()).await,
        None => Ok(default_on_text(&context, &message)),
    };
    let result = match hook_result {
        Ok(Some(result)) => result,
        Ok(None) => return,
        Err(error) => {
            tracing::error!(%error, "twilio text handler failed");
            return;
        }
    };

    let context_block = format_twilio_context_block(&TwilioInboundContext {
        channel: TwilioInboundChannel::Text,
        from: message.from.clone(),
        to: message.to.clone(),
        message_sid: message.message_sid.clone(),
        call_sid: None,
    });
    let state = TwilioChannelState {
        prompt_queue: None,
        from: Some(message.from.clone()),
        to: message.to.clone(),
        last_call_sid: None,
        last_message_sid: message.message_sid.clone(),
    };

    let delivery = async {
        let source = from_fn(&twilio_continuation_token(
            &message.from,
            message.to.as_deref(),
        ))?;
        source
            .send(
                message.body.clone(),
                ChannelSendOptions {
                    auth: result.auth,
                    context: Some(vec![context_block]),
                    state: Some(state_to_json(&state)),
                    title: result.title,
                    ..Default::default()
                },
            )
            .await?;
        Ok::<(), BoxError>(())
    };
    if let Err(error) = delivery.await {
        tracing::error!(%error, "twilio text delivery failed");
    }
}

async fn handle_twilio_voice(
    request: ChannelRequest,
    _args: RouteHandlerArgs,
    config: Arc<TwilioChannelConfig>,
    routes: TwilioRoutes,
) -> Result<ChannelResponse, BoxError> {
    let Some(verified) = verify_twilio_inbound(&request, &config).await else {
        return Ok(ChannelResponse::text(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
        ));
    };
    let Some(call) = parse_twilio_voice_call(&verified.params) else {
        return Ok(say_twilio_response("Missing caller information."));
    };
    if !is_allowed_from(&call.from, config.allow_from()).await? {
        return Ok(ChannelResponse::text(StatusCode::FORBIDDEN, "forbidden"));
    }

    let Some(voice_options) = accept_voice_call(&config, &call).await else {
        return Ok(ChannelResponse::text(StatusCode::FORBIDDEN, "forbidden"));
    };

    let action_url = build_twilio_action_url(&request, &config, &routes.transcription).await?;
    let voice_config = config.voice.as_ref();
    Ok(gather_speech_twilio_response(&TwilioGatherTwimlOptions {
        action_url,
        hints: voice_options
            .hints
            .or_else(|| voice_config.and_then(|v| v.hints.clone())),
        language: voice_options
            .language
            .or_else(|| voice_config.and_then(|v| v.language.clone())),
        profanity_filter: voice_options
            .profanity_filter
            .or_else(|| voice_config.and_then(|v| v.profanity_filter)),
        prompt: voice_options
            .prompt
            .or_else(|| voice_config.and_then(|v| v.prompt.clone()))
            .unwrap_or_else(|| "Please say your message after the tone.".to_string()),
        speech_model: voice_options
            .speech_model
            .or_else(|| voice_config.and_then(|v| v.speech_model.clone())),
        speech_timeout: Some(
            voice_options
                .speech_timeout
                .or_else(|| voice_config.and_then(|v| v.speech_timeout.clone()))
                .unwrap_or_else(|| "auto".to_string()),
        ),
        timeout_seconds: voice_options
            .timeout_seconds
            .or_else(|| voice_config.and_then(|v| v.timeout_seconds)),
        voice: voice_options
            .voice
            .or_else(|| voice_config.and_then(|v| v.voice.clone())),
    }))
}

async fn accept_voice_call(
    config: &TwilioChannelConfig,
    call: &TwilioVoiceCall,
) -> Option<TwilioVoiceResult> {
    let context = TwilioContext {
        twilio: build_twilio_handle(config, &call.from, call.to.clone(), call.call_sid.clone()),
    };
    let hook_result = match &config.on_voice {
        Some(hook) => hook(context.clone(), call.clone()).await,
        None => Ok(default_on_voice(&context, call)),
    };
    match hook_result {
        Ok(value) => value,
        Err(error) => {
            tracing::error!(%error, "twilio voice handler failed");
            None
        }
    }
}

async fn handle_twilio_transcription(
    request: ChannelRequest,
    args: RouteHandlerArgs,
    config: Arc<TwilioChannelConfig>,
    routes: TwilioRoutes,
) -> Result<ChannelResponse, BoxError> {
    let Some(verified) = verify_twilio_inbound(&request, &config).await else {
        return Ok(ChannelResponse::text(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
        ));
    };
    let Some(transcription) = parse_twilio_voice_transcription(&verified.params) else {
        let action_url = build_twilio_action_url(&request, &config, &routes.transcription).await?;
        let voice_config = config.voice.as_ref();
        return Ok(gather_speech_twilio_response(&TwilioGatherTwimlOptions {
            action_url,
            language: voice_config.and_then(|v| v.language.clone()),
            prompt: voice_config
                .and_then(|v| v.prompt.clone())
                .unwrap_or_else(|| "Please say your message after the tone.".to_string()),
            speech_timeout: Some(
                voice_config
                    .and_then(|v| v.speech_timeout.clone())
                    .unwrap_or_else(|| "auto".to_string()),
            ),
            timeout_seconds: voice_config.and_then(|v| v.timeout_seconds),
            ..Default::default()
        }));
    };
    if !is_allowed_from(&transcription.from, config.allow_from()).await? {
        return Ok(ChannelResponse::text(StatusCode::FORBIDDEN, "forbidden"));
    }

    let dispatch_config = config.clone();
    let from_fn = args.from.clone();
    let dispatch_transcription = transcription.clone();
    args.wait_until(async move {
        dispatch_voice_transcription(dispatch_config, dispatch_transcription, from_fn).await;
    });

    let acknowledgement = config
        .voice
        .as_ref()
        .and_then(|v| v.acknowledgement.as_deref())
        .unwrap_or("Thanks. I'll follow up by text.");
    Ok(say_twilio_response(acknowledgement))
}

async fn dispatch_voice_transcription(
    config: Arc<TwilioChannelConfig>,
    transcription: TwilioVoiceTranscription,
    from_fn: ChannelFrom,
) {
    let context = TwilioContext {
        twilio: build_twilio_handle(
            &config,
            &transcription.from,
            transcription.to.clone(),
            transcription.call_sid.clone(),
        ),
    };
    let hook_result = match &config.on_voice_transcription {
        Some(hook) => hook(context.clone(), transcription.clone()).await,
        None => Ok(default_on_voice_transcription(&context, &transcription)),
    };
    let result = match hook_result {
        Ok(Some(result)) => result,
        Ok(None) => return,
        Err(error) => {
            tracing::error!(%error, "twilio voice transcription handler failed");
            return;
        }
    };

    let context_block = format_twilio_context_block(&TwilioInboundContext {
        channel: TwilioInboundChannel::Voice,
        from: transcription.from.clone(),
        to: transcription.to.clone(),
        message_sid: None,
        call_sid: transcription.call_sid.clone(),
    });
    let state = TwilioChannelState {
        prompt_queue: None,
        from: Some(transcription.from.clone()),
        to: transcription.to.clone(),
        last_call_sid: transcription.call_sid.clone(),
        last_message_sid: None,
    };

    let delivery = async {
        let source = from_fn(&twilio_continuation_token(
            &transcription.from,
            transcription.to.as_deref(),
        ))?;
        source
            .send(
                transcription.text.clone(),
                ChannelSendOptions {
                    auth: result.auth,
                    context: Some(vec![context_block]),
                    state: Some(state_to_json(&state)),
                    title: result.title,
                    ..Default::default()
                },
            )
            .await?;
        Ok::<(), BoxError>(())
    };
    if let Err(error) = delivery.await {
        tracing::error!(%error, "twilio voice transcription delivery failed");
    }
}

#[cfg(test)]
pub(crate) mod test_support {
    use super::*;

    /// A bare [`TwilioHandle`] for tests that only need `from`/`to`, not a full channel.
    pub(crate) fn stub_handle(from: &str, to: Option<&str>) -> TwilioHandle {
        build_twilio_handle(
            &TwilioChannelConfig::new("*"),
            from,
            to.map(str::to_string),
            None,
        )
    }
}

#[cfg(test)]
mod tests {
    fn receive_imported_history() -> Vec<adam_protocol::SessionHistoryMessage> {
        vec![
            adam_protocol::SessionHistoryMessage {
                id: Some("receiver-user".into()),
                role: adam_protocol::SessionHistoryRole::User,
                text: "prior receiver user".into(),
            },
            adam_protocol::SessionHistoryMessage {
                id: None,
                role: adam_protocol::SessionHistoryRole::Assistant,
                text: "prior receiver assistant".into(),
            },
        ]
    }

    use super::*;
    use adam_channel::{
        AudienceContext, ChannelAdapter, ChannelAddressInput, GetEventStreamOptions,
        ResolvedContinuation, RunHandle, RunInput, Runtime, SessionCommand, SessionCommandResult,
        SessionHandleMetadata, SessionSendCommandResult, WaitUntilFn, create_attach_session_fn,
        create_channel_operations, create_cross_channel_to_fn,
    };
    use adam_protocol::{
        AudienceCaller, ConversationChannel, ConversationEnvironment, InstrumentationChannelKind,
        RunMode, StreamEvent,
    };
    use async_trait::async_trait;
    use futures::StreamExt;
    use http::Method;
    use parking_lot::Mutex;
    use url::Url;
    use wiremock::matchers::method;
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use crate::verify::{TwilioAuthToken, sign_twilio_request};

    type EventStream = adam_channel::runtime::EventStream;

    #[derive(Default)]
    struct FakeRuntime {
        create_calls: Mutex<Vec<RunInput>>,
    }

    #[async_trait]
    impl Runtime for FakeRuntime {
        fn supports_delivery_publication(&self) -> bool {
            true
        }

        async fn create_delivery(
            &self,
            input: RunInput,
        ) -> Result<adam_channel::delivery::AcceptedCommand, BoxError> {
            let session_id = format!("sess_{}", self.create_calls.lock().len());
            self.create_calls.lock().push(input);
            Ok(adam_channel::delivery::AcceptedCommand {
                receipt: adam_protocol::DeliveryReceipt {
                    session_id,
                    delivery_id: "fixture-delivery".into(),
                },
                acknowledgement: None,
            })
        }

        async fn create_session(&self, input: RunInput) -> Result<RunHandle, BoxError> {
            let session_id = format!("sess_{}", self.create_calls.lock().len());
            self.create_calls.lock().push(input);
            Ok(RunHandle {
                session_id,
                events: futures::stream::empty().boxed(),
            })
        }
        async fn dispatch_continuation(
            &self,
            _continuation_token: &str,
            command: SessionCommand,
        ) -> Result<SessionCommandResult, BoxError> {
            match command {
                SessionCommand::Send(_) => Ok(SessionCommandResult::Send(
                    SessionSendCommandResult::SessionNotActive { retryable: None },
                )),
                _ => Err("FakeRuntime only supports send-to-continuation".into()),
            }
        }
        async fn dispatch_session(
            &self,
            _session_id: &str,
            _command: SessionCommand,
        ) -> Result<SessionCommandResult, BoxError> {
            Err("FakeRuntime does not support dispatch_session".into())
        }
        async fn resolve_continuation(
            &self,
            _continuation_token: &str,
        ) -> Result<Option<ResolvedContinuation>, BoxError> {
            Ok(None)
        }
        async fn get_event_stream(
            &self,
            _session_id: &str,
            _options: GetEventStreamOptions,
        ) -> Result<EventStream, BoxError> {
            Ok(futures::stream::empty::<Result<StreamEvent, BoxError>>().boxed())
        }
        async fn get_stream_tail_index(&self, _session_id: &str) -> Result<i64, BoxError> {
            Ok(-1)
        }
    }

    #[derive(Clone, Default)]
    struct WaitUntilCollector(Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>>);
    impl WaitUntilCollector {
        fn wait_until_fn(&self) -> WaitUntilFn {
            let handles = self.0.clone();
            Arc::new(move |task| {
                handles.lock().push(tokio::spawn(task));
            })
        }
        async fn drain(&self) {
            let handles: Vec<_> = std::mem::take(&mut *self.0.lock());
            for handle in handles {
                let _ = handle.await;
            }
        }
    }

    fn test_args(runtime: Arc<FakeRuntime>, collector: &WaitUntilCollector) -> RouteHandlerArgs {
        let adapter = ChannelAdapter::bare("twilio");
        let receive_ctx = create_channel_operations(ChannelAddressInput {
            task_delivery_policy: None,
            adapter,
            channel_name: "twilio".to_string(),
            metadata: None,
            runtime: runtime.clone(),
            turn_policy: None,
        });
        RouteHandlerArgs {
            from: receive_ctx.from,
            resolve_session: receive_ctx.resolve_session,
            attach_session: create_attach_session_fn(
                runtime.clone(),
                SessionHandleMetadata::default(),
            ),
            to: create_cross_channel_to_fn(runtime, Vec::new()),
            params: Default::default(),
            wait_until: collector.wait_until_fn(),
            request_ip: None,
            extensions: Default::default(),
        }
    }

    fn signed_post(url: &str, params: &[(&str, &str)]) -> ChannelRequest {
        let body = crate::inbound::TwilioParams::from_pairs(
            params.iter().map(|(k, v)| (k.to_string(), v.to_string())),
        );
        let body_text = body.to_form_string();
        let signature = sign_twilio_request("test-auth-token", url, &body);
        ChannelRequest::new(Method::POST, Url::parse(url).unwrap())
            .with_header("content-type", "application/x-www-form-urlencoded")
            .with_header("x-twilio-signature", &signature)
            .with_body(body_text.into_bytes())
    }

    fn signed_get(url_base: &str, params: &[(&str, &str)]) -> ChannelRequest {
        let mut url = Url::parse(url_base).unwrap();
        for (key, value) in params {
            url.query_pairs_mut().append_pair(key, value);
        }
        let signature = sign_twilio_request(
            "test-auth-token",
            url.as_str(),
            &crate::inbound::TwilioParams::default(),
        );
        ChannelRequest::new(Method::GET, url).with_header("x-twilio-signature", &signature)
    }

    fn base_config(allow_from: impl Into<TwilioAllowFrom>) -> TwilioChannelConfig {
        TwilioChannelConfig {
            credentials: Some(TwilioChannelCredentials {
                account_sid: Some(crate::api::TwilioAccountSid::Value("AC123".to_string())),
                auth_token: Some(TwilioAuthToken::Value("test-auth-token".to_string())),
            }),
            ..TwilioChannelConfig::new(allow_from)
        }
    }

    fn find_route<'a>(
        channel: &'a TwilioChannel,
        method: ChannelMethod,
        path: &str,
    ) -> &'a adam_channel::HttpRouteDefinition {
        channel
            .routes
            .iter()
            .find_map(|route| match route {
                adam_channel::RouteDefinition::Http(http)
                    if http.method == method && http.path == path =>
                {
                    Some(http)
                }
                _ => None,
            })
            .unwrap_or_else(|| panic!("expected {method:?} {path}"))
    }

    #[test]
    fn classifies_phone_conversations_as_direct() {
        let channel = twilio_channel(base_config("*"));
        let instrumentation = channel.adapter.instrumentation();
        let audience = instrumentation.audience.unwrap();
        let context = AudienceContext {
            state: channel.adapter.state.clone(),
            auth: None,
            caller: AudienceCaller::Anonymous,
            channel: ConversationChannel {
                kind: InstrumentationChannelKind::normalize(Some("channel:twilio")),
                name: None,
            },
            mode: RunMode::Conversation,
            environment: ConversationEnvironment::Production,
        };
        assert_eq!(audience(&context).unwrap(), ChannelAudience::Private);
    }

    #[test]
    fn requires_an_explicit_allow_from_policy() {
        let error = try_twilio_channel(TwilioChannelConfig::default()).unwrap_err();
        assert_eq!(
            error.to_string(),
            "twilioChannel requires allowFrom. Use allowFrom: \"*\" to allow all numbers."
        );
    }

    #[test]
    fn mounts_message_voice_and_transcription_routes_below_the_base_route() {
        let channel = twilio_channel(TwilioChannelConfig {
            route: Some("/twilio".to_string()),
            ..base_config("*")
        });
        let mut signatures: Vec<(String, String)> = channel
            .routes
            .iter()
            .map(|route| {
                (
                    route.method().as_str().to_string(),
                    route.path().to_string(),
                )
            })
            .collect();
        signatures.sort();
        let mut expected = vec![
            ("GET".to_string(), "/twilio/messages".to_string()),
            ("POST".to_string(), "/twilio/messages".to_string()),
            ("GET".to_string(), "/twilio/voice".to_string()),
            ("POST".to_string(), "/twilio/voice".to_string()),
            ("GET".to_string(), "/twilio/voice/transcription".to_string()),
            (
                "POST".to_string(),
                "/twilio/voice/transcription".to_string(),
            ),
        ];
        expected.sort();
        assert_eq!(signatures, expected);
    }

    #[tokio::test]
    async fn dispatches_verified_inbound_text_with_from_to_as_continuation_token() {
        let channel = twilio_channel(base_config("*"));
        let route = find_route(&channel, ChannelMethod::Post, "/eve/v1/twilio/messages");
        let runtime = Arc::new(FakeRuntime::default());
        let collector = WaitUntilCollector::default();
        let args = test_args(runtime.clone(), &collector);

        let request = signed_post(
            "https://example.com/eve/v1/twilio/messages",
            &[
                ("Body", "hello"),
                ("From", "+15551234567"),
                ("MessageSid", "SM123"),
                ("To", "+15557654321"),
            ],
        );
        let response = (route.handler)(request, args).await.unwrap();
        assert_eq!(response.status, StatusCode::OK);
        let body = String::from_utf8(response.body_bytes().to_vec()).unwrap();
        assert_eq!(body, "<Response></Response>");

        collector.drain().await;
        let calls = runtime.create_calls.lock();
        assert_eq!(calls.len(), 1);
        let call = &calls[0];
        assert_eq!(
            call.continuation_token.as_deref(),
            Some("twilio:+15551234567:+15557654321")
        );
        let message_text = match &call.input.message {
            Some(adam_protocol::UserContent::Text(text)) => text.clone(),
            other => panic!("expected text message, got {other:?}"),
        };
        assert_eq!(message_text, "hello");
        let context_block = &call.input.context.as_ref().unwrap()[0];
        assert!(context_block.contains("<twilio_context>"));
        assert!(context_block.contains("channel: text"));
        assert!(context_block.contains("response_medium: sms"));
        assert!(context_block.contains("Reply for SMS in plain text."));
        let auth = call.auth.as_ref().unwrap();
        assert_eq!(auth.authenticator, "twilio-webhook");
        assert_eq!(auth.principal_id, "twilio:+15551234567");
        let state = call.adapter.state.as_ref().unwrap();
        assert_eq!(state["from"], "+15551234567");
        assert_eq!(state["lastMessageSid"], "SM123");
        assert_eq!(state["to"], "+15557654321");
    }

    #[tokio::test]
    async fn dispatches_verified_get_inbound_text_webhooks() {
        let channel = twilio_channel(base_config("*"));
        let route = find_route(&channel, ChannelMethod::Get, "/eve/v1/twilio/messages");
        let runtime = Arc::new(FakeRuntime::default());
        let collector = WaitUntilCollector::default();
        let args = test_args(runtime.clone(), &collector);

        let request = signed_get(
            "https://example.com/eve/v1/twilio/messages",
            &[
                ("Body", "hello from get"),
                ("From", "+15551234567"),
                ("MessageSid", "SM123"),
                ("To", "+15557654321"),
            ],
        );
        let response = (route.handler)(request, args).await.unwrap();
        assert_eq!(response.status, StatusCode::OK);

        collector.drain().await;
        let calls = runtime.create_calls.lock();
        assert_eq!(calls.len(), 1);
        assert_eq!(
            calls[0].continuation_token.as_deref(),
            Some("twilio:+15551234567:+15557654321")
        );
    }

    #[tokio::test]
    async fn passes_inbound_media_metadata_from_twilio_message_webhooks() {
        let channel = twilio_channel(base_config("*"));
        let route = find_route(&channel, ChannelMethod::Post, "/eve/v1/twilio/messages");
        let runtime = Arc::new(FakeRuntime::default());
        let collector = WaitUntilCollector::default();
        let args = test_args(runtime.clone(), &collector);

        let request = signed_post(
            "https://example.com/eve/v1/twilio/messages",
            &[
                ("Body", "see attached"),
                ("From", "+15551234567"),
                ("To", "+15557654321"),
                ("NumMedia", "1"),
                (
                    "MediaUrl0",
                    "https://api.twilio.com/2010-04-01/Accounts/AC123/Messages/MM123/Media/ME123",
                ),
                ("MediaContentType0", "image/png"),
            ],
        );
        (route.handler)(request, args).await.unwrap();
        collector.drain().await;
        assert_eq!(runtime.create_calls.lock().len(), 1);
    }

    #[tokio::test]
    async fn drops_inbound_text_when_sender_is_not_in_allow_from() {
        let channel = twilio_channel(base_config(["+15550000000"]));
        let route = find_route(&channel, ChannelMethod::Post, "/eve/v1/twilio/messages");
        let runtime = Arc::new(FakeRuntime::default());
        let collector = WaitUntilCollector::default();
        let args = test_args(runtime.clone(), &collector);

        let request = signed_post(
            "https://example.com/eve/v1/twilio/messages",
            &[
                ("Body", "hello"),
                ("From", "+15551234567"),
                ("To", "+15557654321"),
            ],
        );
        let response = (route.handler)(request, args).await.unwrap();
        assert_eq!(response.status, StatusCode::FORBIDDEN);
        collector.drain().await;
        assert!(runtime.create_calls.lock().is_empty());
    }

    #[tokio::test]
    async fn accepts_inbound_text_when_allow_from_is_a_single_sender_string() {
        let channel = twilio_channel(base_config("+15551234567"));
        let route = find_route(&channel, ChannelMethod::Post, "/eve/v1/twilio/messages");
        let runtime = Arc::new(FakeRuntime::default());
        let collector = WaitUntilCollector::default();
        let args = test_args(runtime.clone(), &collector);

        let request = signed_post(
            "https://example.com/eve/v1/twilio/messages",
            &[
                ("Body", "hello"),
                ("From", "+15551234567"),
                ("To", "+15557654321"),
            ],
        );
        let response = (route.handler)(request, args).await.unwrap();
        assert_eq!(response.status, StatusCode::OK);
        collector.drain().await;
        assert_eq!(runtime.create_calls.lock().len(), 1);
    }

    #[tokio::test]
    async fn resolves_allow_from_dynamically_for_inbound_text() {
        let call_count = Arc::new(Mutex::new(0u32));
        let counter = call_count.clone();
        let config = TwilioChannelConfig {
            allow_from: Some(TwilioAllowFrom::Resolver(Arc::new(move || {
                *counter.lock() += 1;
                Box::pin(async { Ok(TwilioAllowFromValue::Many(vec!["+15551234567".to_string()])) })
            }))),
            ..base_config("*")
        };
        let channel = twilio_channel(config);
        let route = find_route(&channel, ChannelMethod::Post, "/eve/v1/twilio/messages");
        let runtime = Arc::new(FakeRuntime::default());
        let collector = WaitUntilCollector::default();
        let args = test_args(runtime.clone(), &collector);

        let request = signed_post(
            "https://example.com/eve/v1/twilio/messages",
            &[
                ("Body", "hello"),
                ("From", "+15551234567"),
                ("To", "+15557654321"),
            ],
        );
        let response = (route.handler)(request, args).await.unwrap();
        assert_eq!(response.status, StatusCode::OK);
        assert_eq!(*call_count.lock(), 1);
        collector.drain().await;
        assert_eq!(runtime.create_calls.lock().len(), 1);
    }

    #[tokio::test]
    async fn does_not_dispatch_when_on_text_returns_none() {
        let config = TwilioChannelConfig {
            on_text: Some(Arc::new(|_ctx, _message| Box::pin(async { Ok(None) }))),
            ..base_config("*")
        };
        let channel = twilio_channel(config);
        let route = find_route(&channel, ChannelMethod::Post, "/eve/v1/twilio/messages");
        let runtime = Arc::new(FakeRuntime::default());
        let collector = WaitUntilCollector::default();
        let args = test_args(runtime.clone(), &collector);

        let request = signed_post(
            "https://example.com/eve/v1/twilio/messages",
            &[
                ("Body", "hello"),
                ("From", "+15551234567"),
                ("To", "+15557654321"),
            ],
        );
        (route.handler)(request, args).await.unwrap();
        collector.drain().await;
        assert!(runtime.create_calls.lock().is_empty());
    }

    #[tokio::test]
    async fn rejects_inbound_text_with_a_bad_signature() {
        let channel = twilio_channel(base_config("*"));
        let route = find_route(&channel, ChannelMethod::Post, "/eve/v1/twilio/messages");
        let runtime = Arc::new(FakeRuntime::default());
        let collector = WaitUntilCollector::default();
        let args = test_args(runtime.clone(), &collector);

        let request = ChannelRequest::new(
            Method::POST,
            Url::parse("https://example.com/eve/v1/twilio/messages").unwrap(),
        )
        .with_header("content-type", "application/x-www-form-urlencoded")
        .with_header("x-twilio-signature", "wrong")
        .with_body(b"Body=hello&From=%2B15551234567".to_vec());
        let response = (route.handler)(request, args).await.unwrap();
        assert_eq!(response.status, StatusCode::UNAUTHORIZED);
        collector.drain().await;
        assert!(runtime.create_calls.lock().is_empty());
    }

    #[tokio::test]
    async fn keeps_the_same_sender_separate_across_different_twilio_receiver_numbers() {
        let channel = twilio_channel(base_config("*"));
        let route = find_route(&channel, ChannelMethod::Post, "/eve/v1/twilio/messages");
        let runtime = Arc::new(FakeRuntime::default());
        let collector = WaitUntilCollector::default();

        let args = test_args(runtime.clone(), &collector);
        let request = signed_post(
            "https://example.com/eve/v1/twilio/messages",
            &[
                ("Body", "first"),
                ("From", "+15551234567"),
                ("To", "+15550000001"),
            ],
        );
        (route.handler)(request, args).await.unwrap();

        let args = test_args(runtime.clone(), &collector);
        let request = signed_post(
            "https://example.com/eve/v1/twilio/messages",
            &[
                ("Body", "second"),
                ("From", "+15551234567"),
                ("To", "+15550000002"),
            ],
        );
        (route.handler)(request, args).await.unwrap();

        collector.drain().await;
        let calls = runtime.create_calls.lock();
        assert_eq!(calls.len(), 2);
        assert_eq!(
            calls[0].continuation_token.as_deref(),
            Some("twilio:+15551234567:+15550000001")
        );
        assert_eq!(
            calls[1].continuation_token.as_deref(),
            Some("twilio:+15551234567:+15550000002")
        );
    }

    #[tokio::test]
    async fn accepts_an_inbound_call_by_returning_gather_twiml() {
        let config = TwilioChannelConfig {
            public_base_url: Some("https://public.example.com".into()),
            ..base_config("*")
        };
        let channel = twilio_channel(config);
        let route = find_route(&channel, ChannelMethod::Post, "/eve/v1/twilio/voice");
        let runtime = Arc::new(FakeRuntime::default());
        let collector = WaitUntilCollector::default();
        let args = test_args(runtime.clone(), &collector);

        let request = signed_post(
            "https://example.com/eve/v1/twilio/voice",
            &[
                ("CallSid", "CA123"),
                ("From", "+15551234567"),
                ("To", "+15557654321"),
            ],
        );
        let response = (route.handler)(request, args).await.unwrap();
        assert_eq!(response.status, StatusCode::OK);
        let body = String::from_utf8(response.body_bytes().to_vec()).unwrap();
        assert!(body.contains("<Gather input=\"speech\""));
        assert!(
            body.contains(
                "action=\"https://public.example.com/eve/v1/twilio/voice/transcription\""
            )
        );
        assert!(runtime.create_calls.lock().is_empty());
    }

    #[tokio::test]
    async fn uses_on_voice_result_fields_when_answering_an_inbound_call() {
        let config = TwilioChannelConfig {
            public_base_url: Some("https://public.example.com".into()),
            on_voice: Some(Arc::new(|_ctx, _call| {
                Box::pin(async {
                    Ok(Some(TwilioVoiceResult {
                        language: Some("en-US".to_string()),
                        prompt: Some("How can I help?".to_string()),
                        speech_model: Some("phone_call".to_string()),
                        speech_timeout: Some("2".to_string()),
                        voice: Some("Polly.Joanna-Neural".to_string()),
                        ..Default::default()
                    }))
                })
            })),
            ..base_config("*")
        };
        let channel = twilio_channel(config);
        let route = find_route(&channel, ChannelMethod::Post, "/eve/v1/twilio/voice");
        let runtime = Arc::new(FakeRuntime::default());
        let collector = WaitUntilCollector::default();
        let args = test_args(runtime.clone(), &collector);

        let request = signed_post(
            "https://example.com/eve/v1/twilio/voice",
            &[
                ("CallSid", "CA123"),
                ("From", "+15551234567"),
                ("To", "+15557654321"),
            ],
        );
        let response = (route.handler)(request, args).await.unwrap();
        let body = String::from_utf8(response.body_bytes().to_vec()).unwrap();
        assert!(body.contains("language=\"en-US\""));
        assert!(body.contains("speechModel=\"phone_call\""));
        assert!(body.contains("speechTimeout=\"2\""));
        assert!(body.contains("<Say voice=\"Polly.Joanna-Neural\" language=\"en-US\">"));
        assert!(body.contains("How can I help?"));
    }

    #[tokio::test]
    async fn rejects_an_inbound_call_when_on_voice_returns_none() {
        let config = TwilioChannelConfig {
            public_base_url: Some("https://public.example.com".into()),
            on_voice: Some(Arc::new(|_ctx, _call| Box::pin(async { Ok(None) }))),
            ..base_config("*")
        };
        let channel = twilio_channel(config);
        let route = find_route(&channel, ChannelMethod::Post, "/eve/v1/twilio/voice");
        let runtime = Arc::new(FakeRuntime::default());
        let collector = WaitUntilCollector::default();
        let args = test_args(runtime.clone(), &collector);

        let request = signed_post(
            "https://example.com/eve/v1/twilio/voice",
            &[
                ("CallSid", "CA123"),
                ("From", "+15551234567"),
                ("To", "+15557654321"),
            ],
        );
        let response = (route.handler)(request, args).await.unwrap();
        assert_eq!(response.status, StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn accepts_an_inbound_call_with_a_dynamic_single_number_allow_from_resolver() {
        let call_count = Arc::new(Mutex::new(0u32));
        let counter = call_count.clone();
        let config = TwilioChannelConfig {
            allow_from: Some(TwilioAllowFrom::Resolver(Arc::new(move || {
                *counter.lock() += 1;
                Box::pin(async { Ok(TwilioAllowFromValue::One("+15551234567".to_string())) })
            }))),
            public_base_url: Some("https://public.example.com".into()),
            ..base_config("*")
        };
        let channel = twilio_channel(config);
        let route = find_route(&channel, ChannelMethod::Post, "/eve/v1/twilio/voice");
        let runtime = Arc::new(FakeRuntime::default());
        let collector = WaitUntilCollector::default();
        let args = test_args(runtime.clone(), &collector);

        let request = signed_post(
            "https://example.com/eve/v1/twilio/voice",
            &[
                ("CallSid", "CA123"),
                ("From", "+15551234567"),
                ("To", "+15557654321"),
            ],
        );
        let response = (route.handler)(request, args).await.unwrap();
        let body = String::from_utf8(response.body_bytes().to_vec()).unwrap();
        assert_eq!(response.status, StatusCode::OK);
        assert!(body.contains("<Gather"));
        assert_eq!(*call_count.lock(), 1);
        collector.drain().await;
        assert!(runtime.create_calls.lock().is_empty());
    }

    #[tokio::test]
    async fn dispatches_a_gather_speech_result_as_voice_transcription() {
        let config = TwilioChannelConfig {
            on_voice_transcription: Some(Arc::new(|_ctx, _transcription| {
                Box::pin(async {
                    Ok(Some(TwilioInboundResult {
                        auth: None,
                        title: Some("Twilio voice run".to_string()),
                    }))
                })
            })),
            ..base_config("*")
        };
        let channel = twilio_channel(config);
        let route = find_route(
            &channel,
            ChannelMethod::Post,
            "/eve/v1/twilio/voice/transcription",
        );
        let runtime = Arc::new(FakeRuntime::default());
        let collector = WaitUntilCollector::default();
        let args = test_args(runtime.clone(), &collector);

        let request = signed_post(
            "https://example.com/eve/v1/twilio/voice/transcription",
            &[
                ("CallSid", "CA123"),
                ("From", "+15551234567"),
                ("SpeechResult", "book a table"),
                ("To", "+15557654321"),
            ],
        );
        let response = (route.handler)(request, args).await.unwrap();
        assert_eq!(response.status, StatusCode::OK);
        let body = String::from_utf8(response.body_bytes().to_vec()).unwrap();
        assert!(body.contains("Thanks. I&apos;ll follow up by text."));

        collector.drain().await;
        let calls = runtime.create_calls.lock();
        assert_eq!(calls.len(), 1);
        assert_eq!(
            calls[0].continuation_token.as_deref(),
            Some("twilio:+15551234567:+15557654321")
        );
        assert_eq!(calls[0].title.as_deref(), Some("Twilio voice run"));
        let message_text = match &calls[0].input.message {
            Some(adam_protocol::UserContent::Text(text)) => text.clone(),
            other => panic!("expected text message, got {other:?}"),
        };
        assert_eq!(message_text, "book a table");
    }

    #[tokio::test]
    async fn ignores_real_time_partial_transcription_callbacks() {
        let channel = twilio_channel(base_config("*"));
        let route = find_route(
            &channel,
            ChannelMethod::Post,
            "/eve/v1/twilio/voice/transcription",
        );
        let runtime = Arc::new(FakeRuntime::default());
        let collector = WaitUntilCollector::default();
        let args = test_args(runtime.clone(), &collector);

        let request = signed_post(
            "https://example.com/eve/v1/twilio/voice/transcription",
            &[
                ("CallSid", "CA123"),
                ("Final", "false"),
                ("From", "+15551234567"),
                ("TranscriptionData", r#"{"transcript":"partial words"}"#),
                ("To", "+15557654321"),
            ],
        );
        let response = (route.handler)(request, args).await.unwrap();
        assert_eq!(response.status, StatusCode::OK);
        let body = String::from_utf8(response.body_bytes().to_vec()).unwrap();
        assert!(body.contains("<Gather"));
        collector.drain().await;
        assert!(runtime.create_calls.lock().is_empty());
    }

    #[tokio::test]
    async fn receive_starts_a_phone_pair_session_with_an_explicit_continuation_token() {
        let config = TwilioChannelConfig {
            messaging: Some(TwilioMessagingConfig {
                from: Some("+15557654321".to_string()),
                ..Default::default()
            }),
            ..base_config("*")
        };
        let channel = twilio_channel(config);
        let receive = channel.receive.clone().expect("receive hook registered");
        let runtime = Arc::new(FakeRuntime::default());
        let adapter = channel.adapter.clone();
        let receive_ctx = create_channel_operations(ChannelAddressInput {
            task_delivery_policy: None,
            adapter,
            channel_name: "twilio".to_string(),
            metadata: None,
            runtime: runtime.clone(),
            turn_policy: None,
        });

        let session = receive(
            ReceiveInput {
 history: Some(receive_imported_history()),
                context: Some(vec!["receiver caller context".into()]),
                title: Some("Receiver caller title".into()),
                output_schema: Some(serde_json::json!({"type":"object","properties":{"count":{"type":"number"},"title":{"type":"string"}},"required":["count","title"]}).as_object().unwrap().clone()),
                idempotency_key: None,
                message: adam_protocol::UserContent::text("start"),
                target: serde_json::json!({ "phoneNumber": "+15551234567" }),
                auth: None,
            },
            receive_ctx,
        )
        .await
        .unwrap();
        assert!(!session.receipt().session_id.is_empty());

        let calls = runtime.create_calls.lock();
        assert_eq!(
            calls[0].input.context,
            Some(vec!["receiver caller context".into()])
        );
        assert_eq!(calls[0].title.as_deref(), Some("Receiver caller title"));
        assert_eq!(calls[0].input.history, Some(receive_imported_history()));
        assert_eq!(calls[0].input.output_schema, Some(serde_json::json!({"type":"object","properties":{"count":{"type":"number"},"title":{"type":"string"}},"required":["count","title"]}).as_object().unwrap().clone()));
        assert_eq!(calls.len(), 1);
        assert_eq!(
            calls[0].continuation_token.as_deref(),
            Some("twilio:+15551234567:+15557654321")
        );
        let state = calls[0].adapter.state.as_ref().unwrap();
        assert_eq!(state["from"], "+15551234567");
        assert_eq!(state["to"], "+15557654321");
    }

    #[tokio::test]
    async fn message_completed_sends_an_sms_via_twilio_messages_api() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({"sid": "SM999"})),
            )
            .mount(&server)
            .await;

        let config = TwilioChannelConfig {
            api: TwilioApiOptions {
                api_base_url: Some(server.uri()),
                http_client: None,
            },
            messaging: Some(TwilioMessagingConfig {
                from: Some("+15557654321".to_string()),
                ..Default::default()
            }),
            ..base_config("*")
        };
        let handle = build_twilio_handle(
            &config,
            "+15551234567",
            Some("+15557654321".to_string()),
            None,
        );
        let twilio_context = TwilioContext { twilio: handle };
        let channel_context = adam_channel::ChannelContext {
            channel: Arc::new(twilio_context),
            state: Arc::new(parking_lot::Mutex::new(JsonObject::new())),
            ctx: adam_context::share(adam_context::ContextContainer::new()),
            session: adam_channel::build_session_handle(adam_context::share(
                adam_context::ContextContainer::new(),
            )),
        };

        struct StubSessionContext;
        impl adam_definitions::SessionContext for StubSessionContext {
            fn session(&self) -> &adam_definitions::SessionInfo {
                unimplemented!("unused by default_message_completed")
            }
            fn get_sandbox(
                &self,
            ) -> BoxFuture<
                '_,
                Result<
                    Arc<dyn adam_definitions::RuntimeSandboxSession>,
                    adam_definitions::BoxError,
                >,
            > {
                unimplemented!("unused by default_message_completed")
            }
            fn get_skill(
                &self,
                _identifier: &str,
            ) -> Result<Box<dyn adam_definitions::SkillHandle>, adam_definitions::BoxError>
            {
                unimplemented!("unused by default_message_completed")
            }
        }

        default_message_completed(
            adam_protocol::MessageCompletedData {
                finish_reason: adam_protocol::AssistantStepFinishReason::Stop,
                message: Some("Hello from the agent".to_string()),
                sequence: 0,
                step_index: 0,
                turn_id: "t1".to_string(),
            },
            channel_context,
            Arc::new(StubSessionContext),
        )
        .await
        .unwrap();

        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1);
        let body: std::collections::BTreeMap<String, String> =
            url::form_urlencoded::parse(&requests[0].body)
                .into_owned()
                .collect();
        assert_eq!(body.get("Body").unwrap(), "Hello from the agent");
        assert_eq!(body.get("From").unwrap(), "+15557654321");
        assert_eq!(body.get("To").unwrap(), "+15551234567");
    }
    mod typing_routes {
        use super::*;
        include!("typing_route_tests.rs");
    }
}

#[cfg(test)]
#[path = "typing_upstream_tests.rs"]
mod typing_upstream_tests;

#[cfg(test)]
#[path = "ordered_prompt_tests.rs"]
mod ordered_prompt_tests;
