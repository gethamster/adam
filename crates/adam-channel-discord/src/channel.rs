//! The native Discord channel (`discordChannel.ts`): HTTP interactions, HITL delivery, and the
//! Discord handle exposed to command hooks and event handlers.

use std::future::Future;
use std::sync::Arc;

use adam_channel::adapter_context::SharedAdapterState;
use adam_channel::audience::AudienceContext;
use adam_channel::channel_operations::{
    ChannelFrom, ChannelReceiveContext, ChannelRespondOptions, ChannelSendOptions,
};
use adam_channel::compiled_channel::{Channel, ReceiveInput};
use adam_channel::define_channel::{ChannelDefinition, ChannelEvents, define_channel};
use adam_channel::http::{ChannelRequest, ChannelResponse};
use adam_channel::routes::{RouteHandlerArgs, WaitUntilFn, post};
use adam_channel::session::SessionHandle;
use adam_protocol::{
    ChannelAudience, InputResponse, JsonObject, JsonValue, SessionAuthContext, TurnPolicy,
};
use http::StatusCode;
use parking_lot::Mutex;

use crate::BoxError;
use crate::BoxFuture;
use crate::api::{
    DiscordApiMethod, DiscordApiOptions, DiscordApiResponse, DiscordCredentials, DiscordFetch,
    DiscordMessageBody, DiscordPostedMessage, call_discord_api, create_discord_followup_message,
    discord_continuation_token, edit_discord_original_response, send_discord_channel_message,
    split_discord_message_content, trigger_discord_typing_indicator,
};
use crate::audience::{discord_audience, discord_instrumentation_metadata};
use crate::clock::SystemDiscordClock;
use crate::defaults::{default_events, default_input_response_auth, default_on_command};
use crate::hitl::{
    build_freeform_modal_response, derive_component_input_responses, derive_modal_input_responses,
    is_discord_freeform_component,
};
use crate::inbound::{
    DISCORD_INTERACTION_RESPONSE_TYPE, DISCORD_INTERACTION_TYPE, DiscordCommandInteraction,
    DiscordComponentInteraction, DiscordInboundContext, DiscordInteraction,
    DiscordModalSubmitInteraction, command_interaction_message, format_discord_context_block,
    non_empty_string, parse_discord_interaction,
};
use crate::responses::{
    DiscordJsonInput, discord_deferred_json, discord_json, discord_json_body, read_message_content,
};
use crate::secret::{DiscordApplicationId, DiscordBotToken, DiscordPublicKey};
use crate::verify::{DiscordWebhookVerifierFn, verify_discord_inbound};

/// Concrete return type of [`discord_channel`].
pub type DiscordChannel = Channel;

/// Pre-dispatch Discord context passed to inbound command hooks.
#[derive(Clone)]
pub struct DiscordContext {
    pub discord: DiscordHandle,
}

/// Verified Discord interaction that answers a pending input request.
#[derive(Clone, Debug, PartialEq)]
pub enum DiscordInputResponseInteraction {
    Component(DiscordComponentInteraction),
    ModalSubmit(DiscordModalSubmitInteraction),
}

impl DiscordInputResponseInteraction {
    /// The verified Discord user who pressed or submitted the control.
    pub fn user(&self) -> &crate::inbound::DiscordUser {
        match self {
            Self::Component(interaction) => &interaction.user,
            Self::ModalSubmit(interaction) => &interaction.user,
        }
    }
}

/// Context passed to the input-response admission hook before delivering an answer.
#[derive(Clone)]
pub struct DiscordInputResponseContext {
    pub discord: DiscordHandle,
    /// Verified presser identity; identifying a user does not itself authorize an approval.
    pub default_auth: SessionAuthContext,
}

/// Accepted input-response admission. `auth: None` deliberately delivers an anonymous answer.
#[derive(Clone, Debug, Default)]
pub struct DiscordInputResponseResultValue {
    pub auth: Option<SessionAuthContext>,
}

/// `Some` admits the response; `None` drops it and leaves the request pending.
pub type DiscordInputResponseResult = Option<DiscordInputResponseResultValue>;

/// Maps or rejects a verified component/modal responder before session delivery.
pub type OnInputResponseFn = Arc<
    dyn Fn(
            DiscordInputResponseContext,
            DiscordInputResponseInteraction,
        ) -> BoxFuture<'static, Result<DiscordInputResponseResult, BoxError>>
        + Send
        + Sync,
>;

/// Builds an input-response admission hook from an async closure.
pub fn discord_on_input_response<F, Fut>(f: F) -> OnInputResponseFn
where
    F: Fn(DiscordInputResponseContext, DiscordInputResponseInteraction) -> Fut
        + Send
        + Sync
        + 'static,
    Fut: Future<Output = Result<DiscordInputResponseResult, BoxError>> + Send + 'static,
{
    Arc::new(move |ctx, interaction| Box::pin(f(ctx, interaction)))
}

/// Channel-owned Discord context returned by `context()`, handed to `deliver` and event
/// handlers as `ChannelContext<DiscordChannelContext>`.
#[derive(Clone)]
pub struct DiscordChannelContext {
    pub discord: DiscordHandle,
    state: SharedAdapterState,
}

impl DiscordChannelContext {
    /// Typed snapshot of the current adapter state (eve's `channel.state`).
    pub fn state(&self) -> DiscordChannelState {
        read_discord_state(&self.state)
    }
}

/// JSON-serializable Discord channel state.
#[derive(Clone, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscordChannelState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audience: Option<ChannelAudience>,
    /// Discord channel id.
    pub channel_id: Option<String>,
    /// Discord message id once anchored, or an interaction placeholder before the first reply.
    pub conversation_id: Option<String>,
    /// Discord guild id, when the interaction was invoked in a guild.
    pub guild_id: Option<String>,
    /// Discord application id from the inbound interaction.
    pub application_id: Option<String>,
    /// Latest interaction token available to the channel.
    pub interaction_token: Option<String>,
    /// Whether the channel has already edited the deferred original interaction response.
    #[serde(default)]
    pub initial_response_sent: bool,
    /// Whether `conversation_id` is a real Discord message id.
    #[serde(default)]
    pub has_message_anchor: bool,
}

/// Discord channel credentials.
#[derive(Clone, Default)]
pub struct DiscordChannelCredentials {
    pub application_id: Option<DiscordApplicationId>,
    pub bot_token: Option<DiscordBotToken>,
    pub public_key: Option<DiscordPublicKey>,
    /// Custom inbound webhook verifier. When supplied, the channel skips the
    /// `DISCORD_PUBLIC_KEY` fallback and delegates verification to it.
    pub webhook_verifier: Option<DiscordWebhookVerifierFn>,
}

impl DiscordChannelCredentials {
    fn as_api_credentials(&self) -> DiscordCredentials {
        DiscordCredentials {
            application_id: self.application_id.clone(),
            bot_token: self.bot_token.clone(),
            public_key: self.public_key.clone(),
        }
    }
}

/// HTTP client / base-URL override for [`DiscordChannelConfig`] (`Omit<DiscordApiOptions,
/// "credentials">` in eve).
#[derive(Clone, Default)]
pub struct DiscordApiConfig {
    pub api_base_url: Option<String>,
    pub fetch: Option<DiscordFetch>,
}

/// Target accepted by `receive(discord, { target })` for proactive sessions.
#[derive(Clone, Debug, PartialEq)]
pub struct DiscordReceiveTarget {
    pub channel_id: String,
    pub conversation_id: Option<String>,
    pub initial_message: Option<DiscordMessageBody>,
}

/// Result of an inbound Discord command hook. `None` acknowledges the interaction without
/// dispatching the agent.
pub type DiscordCommandResult = Option<DiscordCommandResultValue>;

/// - `auth`: session auth context for the dispatched turn, or `None` for anonymous.
/// - `ephemeral`: when `true`, the deferred reply is visible only to the invoking user.
/// - `context`: model-visible context lines appended after the Discord context block.
/// - `title`: workflow run title override that does not change model input.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct DiscordCommandResultValue {
    pub auth: Option<SessionAuthContext>,
    pub ephemeral: Option<bool>,
    pub context: Option<Vec<String>>,
    pub title: Option<String>,
}

/// Inbound command hook. Defaults to user-scoped Discord auth and dispatch. Return `Ok(Some(...))`
/// to dispatch, `Ok(None)` to acknowledge without running the agent, or `Err` to report the
/// command handler as failed.
pub type OnCommandFn = Arc<
    dyn Fn(
            DiscordContext,
            DiscordCommandInteraction,
        ) -> BoxFuture<'static, Result<DiscordCommandResult, BoxError>>
        + Send
        + Sync,
>;

/// Builds an [`OnCommandFn`] from an async closure.
pub fn discord_on_command<F, Fut>(f: F) -> OnCommandFn
where
    F: Fn(DiscordContext, DiscordCommandInteraction) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<DiscordCommandResult, BoxError>> + Send + 'static,
{
    Arc::new(move |ctx, interaction| Box::pin(f(ctx, interaction)))
}

/// Per-event handlers for `discord_channel({ events, .. })`. This is the full shared
/// [`ChannelEvents`] surface (a superset of eve's narrower `DiscordChannelEvents` interface, which
/// only types the subset of lifecycle events the TS channel happens to expose); every event eve
/// implements a default for is covered. Supplied handlers override built-in defaults per field;
/// unspecified fields keep their defaults.
pub type DiscordChannelEvents = ChannelEvents<DiscordChannelContext>;

/// Configuration for [`discord_channel`].
#[derive(Default)]
pub struct DiscordChannelConfig {
    pub api: Option<DiscordApiConfig>,
    pub credentials: Option<DiscordChannelCredentials>,
    /// Override the default interaction route path (`/eve/v1/discord`).
    pub route: Option<String>,
    /// Policy for accepted messages that arrive while a turn is active.
    pub turn_policy: Option<TurnPolicy>,
    /// Inbound command hook. Defaults to [`crate::defaults::default_on_command`].
    pub on_command: Option<OnCommandFn>,
    /// Maps or rejects button/select/modal answers. Defaults to the verified presser's auth.
    /// With custom `on_command`, an absent mapper drops every answer. `None` or errors returned
    /// by the hook drop the answer; `Some({ auth: None })` explicitly admits anonymously.
    pub on_input_response: Option<OnInputResponseFn>,
    pub events: Option<DiscordChannelEvents>,
}

/// Options for [`DiscordHandle::request`].
#[derive(Clone, Copy, Debug, Default)]
pub struct DiscordRequestOptions {
    /// When `true`, attaches bot-token authorization; otherwise the raw request runs
    /// unauthenticated, suiting interaction webhook endpoints.
    pub bot_auth: bool,
    /// HTTP method for the raw request. Defaults to `POST`.
    pub method: Option<DiscordApiMethod>,
}

/// Low-level Discord handle exposed to hooks and event handlers.
#[derive(Clone)]
pub struct DiscordHandle {
    /// Discord application id when known.
    pub application_id: Option<String>,
    /// Discord channel id.
    pub channel_id: String,
    /// Current conversation id, usually the Discord anchor message id.
    pub conversation_id: String,
    /// Discord guild id when known.
    pub guild_id: Option<String>,
    /// Latest Discord interaction token when known.
    pub interaction_token: Option<String>,
    state: SharedAdapterState,
    session: Option<SessionHandle>,
    api: Option<DiscordApiConfig>,
    credentials: DiscordChannelCredentials,
}

impl DiscordHandle {
    fn api_options(&self) -> DiscordApiOptions {
        DiscordApiOptions {
            api_base_url: self.api.as_ref().and_then(|api| api.api_base_url.clone()),
            credentials: Some(self.credentials.as_api_credentials()),
            fetch: self.api.as_ref().and_then(|api| api.fetch.clone()),
        }
    }

    fn anchor(&self, posted: &DiscordPostedMessage) {
        if posted.id.is_empty() {
            return;
        }
        let current = read_discord_state(&self.state);
        if current.has_message_anchor {
            return;
        }
        let channel_id = current.channel_id.clone();
        update_discord_state(&self.state, |state| {
            state.conversation_id = Some(posted.id.clone());
            state.has_message_anchor = true;
        });
        if let (Some(channel_id), Some(session)) = (channel_id, &self.session)
            && let Some(continuation) = session.continuation()
        {
            let _ = continuation.alias(&discord_continuation_token(&channel_id, Some(&posted.id)));
        }
    }

    /// Raw Discord API escape hatch.
    pub async fn request(
        &self,
        path: &str,
        body: Option<&JsonObject>,
        options: DiscordRequestOptions,
    ) -> Result<DiscordApiResponse, BoxError> {
        let bot_token = if options.bot_auth {
            self.credentials.bot_token.clone()
        } else {
            None
        };
        call_discord_api(crate::api::CallDiscordApiInput {
            api_base_url: self
                .api
                .as_ref()
                .and_then(|api| api.api_base_url.as_deref()),
            body,
            bot_token: bot_token.as_ref(),
            fetch: self.api.as_ref().and_then(|api| api.fetch.clone()),
            method: options.method,
            path,
        })
        .await
    }

    /// Sends a bot-authenticated message to this Discord channel.
    pub async fn send_channel_message(
        &self,
        message: impl Into<DiscordMessageBody>,
    ) -> Result<DiscordPostedMessage, BoxError> {
        let channel_id = read_discord_state(&self.state)
            .channel_id
            .unwrap_or_default();
        if channel_id.is_empty() {
            return Err("discordChannel: missing channel id for outbound message.".into());
        }
        let posted =
            send_discord_channel_message(&self.api_options(), &channel_id, &message.into()).await?;
        self.anchor(&posted);
        Ok(posted)
    }

    /// Edits the deferred original interaction response.
    pub async fn edit_original_response(
        &self,
        message: impl Into<DiscordMessageBody>,
    ) -> Result<DiscordPostedMessage, BoxError> {
        let interaction_token = read_discord_state(&self.state)
            .interaction_token
            .unwrap_or_default();
        if interaction_token.is_empty() {
            return Err(
                "discordChannel: missing interaction token for original response edit.".into(),
            );
        }
        let posted = edit_discord_original_response(
            &self.api_options(),
            &interaction_token,
            &message.into(),
        )
        .await?;
        update_discord_state(&self.state, |state| state.initial_response_sent = true);
        self.anchor(&posted);
        Ok(posted)
    }

    /// Creates an interaction followup message.
    pub async fn followup(
        &self,
        message: impl Into<DiscordMessageBody>,
    ) -> Result<DiscordPostedMessage, BoxError> {
        let interaction_token = read_discord_state(&self.state)
            .interaction_token
            .unwrap_or_default();
        if interaction_token.is_empty() {
            return Err("discordChannel: missing interaction token for followup message.".into());
        }
        let posted = create_discord_followup_message(
            &self.api_options(),
            &interaction_token,
            &message.into(),
        )
        .await?;
        self.anchor(&posted);
        Ok(posted)
    }

    /// Triggers Discord's short-lived typing indicator. Ignores any failure.
    pub async fn start_typing(&self) {
        let channel_id = read_discord_state(&self.state)
            .channel_id
            .unwrap_or_default();
        if channel_id.is_empty() {
            return;
        }
        if let Err(error) = trigger_discord_typing_indicator(&self.api_options(), &channel_id).await
        {
            tracing::warn!(error = %error, channel_id, "Discord typing indicator failed — swallowed");
        }
    }

    async fn post_one(&self, body: DiscordMessageBody) -> Result<DiscordPostedMessage, BoxError> {
        let state = read_discord_state(&self.state);
        if let (Some(interaction_token), Some(_application_id)) = (
            state.interaction_token.clone(),
            state.application_id.clone(),
        ) && !interaction_token.is_empty()
        {
            let result = if !state.initial_response_sent {
                self.edit_original_response(body.clone()).await
            } else {
                self.followup(body.clone()).await
            };
            match result {
                Ok(posted) => return Ok(posted),
                Err(error) => {
                    tracing::warn!(error = %error, "Discord interaction-token delivery failed, falling back to channel message");
                }
            }
        }
        self.send_channel_message(body).await
    }

    /// Posts to the current conversation: interaction response or followup when an interaction
    /// token and application id exist, else a channel message. Splits over-length content,
    /// returning the first.
    pub async fn post(
        &self,
        message: impl Into<DiscordMessageBody>,
    ) -> Result<DiscordPostedMessage, BoxError> {
        let bodies = expand_post_bodies(message.into());
        let mut first: Option<DiscordPostedMessage> = None;
        for body in bodies {
            let posted = self.post_one(body).await?;
            if first.is_none() {
                first = Some(posted);
            }
        }
        Ok(first.unwrap_or(DiscordPostedMessage {
            channel_id: None,
            id: String::new(),
            raw: crate::api::DiscordApiResponseBody::Null,
        }))
    }
}

fn expand_post_bodies(body: DiscordMessageBody) -> Vec<DiscordMessageBody> {
    let Some(content) = body.content.clone() else {
        return vec![body];
    };
    split_discord_message_content(&content)
        .into_iter()
        .enumerate()
        .map(|(index, chunk)| {
            if index == 0 {
                let mut first = body.clone();
                first.content = Some(chunk);
                first
            } else {
                DiscordMessageBody {
                    allowed_mentions: body.allowed_mentions.clone(),
                    components: None,
                    content: Some(chunk),
                    flags: None,
                    tts: None,
                }
            }
        })
        .collect()
}

fn read_discord_state(state: &SharedAdapterState) -> DiscordChannelState {
    let snapshot = state.lock().clone();
    serde_json::from_value(JsonValue::Object(snapshot)).unwrap_or_default()
}

fn write_discord_state(state: &SharedAdapterState, value: &DiscordChannelState) {
    if let Ok(JsonValue::Object(object)) = serde_json::to_value(value) {
        *state.lock() = object;
    }
}

fn update_discord_state(state: &SharedAdapterState, mutate: impl FnOnce(&mut DiscordChannelState)) {
    let mut current = read_discord_state(state);
    mutate(&mut current);
    write_discord_state(state, &current);
}

fn discord_state_to_object(state: &DiscordChannelState) -> JsonObject {
    match serde_json::to_value(state) {
        Ok(JsonValue::Object(object)) => object,
        _ => JsonObject::new(),
    }
}

fn initial_discord_state() -> DiscordChannelState {
    DiscordChannelState::default()
}

fn merge_credentials(
    credentials: Option<&DiscordChannelCredentials>,
    state: &DiscordChannelState,
) -> DiscordChannelCredentials {
    DiscordChannelCredentials {
        application_id: state
            .application_id
            .clone()
            .map(DiscordApplicationId::from)
            .or_else(|| credentials.and_then(|c| c.application_id.clone())),
        bot_token: credentials.and_then(|c| c.bot_token.clone()).or_else(|| {
            Some(DiscordBotToken::provider(|| async {
                crate::secret::resolve_discord_bot_token(None).await
            }))
        }),
        public_key: credentials.and_then(|c| c.public_key.clone()),
        webhook_verifier: credentials.and_then(|c| c.webhook_verifier.clone()),
    }
}

fn build_discord_handle(
    config: &DiscordChannelConfig,
    session: Option<SessionHandle>,
    state: SharedAdapterState,
) -> DiscordHandle {
    let snapshot = read_discord_state(&state);
    let credentials = merge_credentials(config.credentials.as_ref(), &snapshot);
    DiscordHandle {
        application_id: snapshot.application_id.clone(),
        channel_id: snapshot.channel_id.clone().unwrap_or_default(),
        conversation_id: snapshot.conversation_id.clone().unwrap_or_default(),
        guild_id: snapshot.guild_id.clone(),
        interaction_token: snapshot.interaction_token.clone(),
        state,
        session,
        api: config.api.clone(),
        credentials,
    }
}

fn new_state_handle(state: DiscordChannelState) -> SharedAdapterState {
    Arc::new(Mutex::new(discord_state_to_object(&state)))
}

fn merge_discord_events(
    user: Option<DiscordChannelEvents>,
    default: DiscordChannelEvents,
) -> DiscordChannelEvents {
    let Some(user) = user else {
        return default;
    };
    DiscordChannelEvents {
        approval_candidate: user.approval_candidate.or(default.approval_candidate),
        approval_settled: user.approval_settled.or(default.approval_settled),
        context_cleared: user.context_cleared.or(default.context_cleared),
        compaction_requested: user.compaction_requested.or(default.compaction_requested),
        compaction_completed: user.compaction_completed.or(default.compaction_completed),
        turn_started: user.turn_started.or(default.turn_started),
        actions_requested: user.actions_requested.or(default.actions_requested),
        action_partial: user.action_partial.or(default.action_partial),
        action_result: user.action_result.or(default.action_result),
        message_completed: user.message_completed.or(default.message_completed),
        message_appended: user.message_appended.or(default.message_appended),
        reasoning_appended: user.reasoning_appended.or(default.reasoning_appended),
        reasoning_completed: user.reasoning_completed.or(default.reasoning_completed),
        input_requested: user.input_requested.or(default.input_requested),
        input_resolved: user.input_resolved.or(default.input_resolved),
        turn_failed: user.turn_failed.or(default.turn_failed),
        turn_completed: user.turn_completed.or(default.turn_completed),
        turn_cancelled: user.turn_cancelled.or(default.turn_cancelled),
        session_waiting: user.session_waiting.or(default.session_waiting),
        authorization_required: user
            .authorization_required
            .or(default.authorization_required),
        authorization_completed: user
            .authorization_completed
            .or(default.authorization_completed),
        session_failed: user.session_failed.or(default.session_failed),
        session_completed: user.session_completed.or(default.session_completed),
    }
}

/// Discord channel factory for HTTP Interactions and proactive channel messages.
pub fn discord_channel(config: DiscordChannelConfig) -> DiscordChannel {
    try_discord_channel(config).unwrap_or_else(|error| panic!("{error}"))
}

/// [`discord_channel`] returning configuration errors instead of panicking.
pub fn try_discord_channel(config: DiscordChannelConfig) -> Result<DiscordChannel, BoxError> {
    let on_command = config.on_command.clone().unwrap_or_else(|| {
        discord_on_command(|ctx, interaction| async move { default_on_command(&ctx, &interaction) })
    });
    let merged_events = merge_discord_events(config.events.clone(), default_events());
    let route_path = config
        .route
        .clone()
        .unwrap_or_else(|| "/eve/v1/discord".to_string());
    let turn_policy = config.turn_policy;
    let config = Arc::new(config);

    let route_config = config.clone();
    let route_on_command = on_command.clone();
    let routes = vec![post(route_path, move |request, args| {
        let config = route_config.clone();
        let on_command = route_on_command.clone();
        async move { discord_interaction_route(config, on_command, request, args).await }
    })];

    let context_config = config.clone();
    let receive_config = config.clone();

    let definition = ChannelDefinition::<DiscordChannelContext>::new(routes)
        .state(initial_discord_state())
        .metadata(|state| {
            let discord_state: DiscordChannelState =
                serde_json::from_value(JsonValue::Object(state.clone())).unwrap_or_default();
            Ok(serde_json::to_value(discord_instrumentation_metadata(
                &discord_state,
            ))?)
        })
        .audience(|audience_context: &AudienceContext| {
            let discord_state: DiscordChannelState = audience_context
                .state
                .as_ref()
                .and_then(|state| serde_json::from_value(JsonValue::Object(state.clone())).ok())
                .unwrap_or_default();
            Ok(discord_state.audience.unwrap_or(ChannelAudience::Unknown))
        })
        .context(move |state: SharedAdapterState, session: SessionHandle| {
            Ok(DiscordChannelContext {
                discord: build_discord_handle(&context_config, Some(session), state.clone()),
                state,
            })
        })
        .receive(move |input: ReceiveInput, ctx: ChannelReceiveContext| {
            let config = receive_config.clone();
            async move { discord_receive(config, input, ctx).await }
        })
        .events(merged_events)
        .kind_hint("discord");
    let definition = match turn_policy {
        Some(policy) => definition.turn_policy(policy),
        None => definition,
    };
    Ok(define_channel(definition))
}

async fn discord_interaction_route(
    config: Arc<DiscordChannelConfig>,
    on_command: OnCommandFn,
    request: ChannelRequest,
    args: RouteHandlerArgs,
) -> Result<ChannelResponse, BoxError> {
    let clock = SystemDiscordClock;
    let Some(body) = verify_discord_inbound(&request, config.credentials.as_ref(), &clock).await
    else {
        return Ok(ChannelResponse::text(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
        ));
    };

    let raw: JsonValue = match serde_json::from_str(&body) {
        Ok(value) => value,
        Err(error) => {
            tracing::warn!(error = %error, "inbound Discord body is not valid JSON");
            return Ok(discord_json(DiscordJsonInput::Content {
                content: "invalid request".to_string(),
                ephemeral: true,
            }));
        }
    };

    if raw.get("type").and_then(JsonValue::as_i64) == Some(DISCORD_INTERACTION_TYPE.ping) {
        let mut pong = JsonObject::new();
        pong.insert(
            "type".to_string(),
            JsonValue::from(DISCORD_INTERACTION_RESPONSE_TYPE.pong),
        );
        return Ok(discord_json(DiscordJsonInput::Raw(pong)));
    }

    let Some(interaction) = parse_discord_interaction(&raw) else {
        return Ok(discord_json(DiscordJsonInput::Content {
            content: "Unsupported Discord interaction.".to_string(),
            ephemeral: true,
        }));
    };

    handle_interaction(config, interaction, on_command, args.from, args.wait_until).await
}

async fn handle_interaction(
    config: Arc<DiscordChannelConfig>,
    interaction: DiscordInteraction,
    on_command: OnCommandFn,
    from: ChannelFrom,
    wait_until: WaitUntilFn,
) -> Result<ChannelResponse, BoxError> {
    match interaction {
        DiscordInteraction::Command(interaction) => {
            handle_command_interaction(config, interaction, on_command, from, wait_until).await
        }
        DiscordInteraction::Component(interaction) => {
            handle_component_interaction(config, interaction, from, wait_until)
        }
        DiscordInteraction::ModalSubmit(interaction) => Ok(handle_modal_submit_interaction(
            config,
            interaction,
            from,
            wait_until,
        )),
    }
}

async fn handle_command_interaction(
    config: Arc<DiscordChannelConfig>,
    interaction: DiscordCommandInteraction,
    on_command: OnCommandFn,
    from: ChannelFrom,
    wait_until: WaitUntilFn,
) -> Result<ChannelResponse, BoxError> {
    let state = state_from_interaction(&interaction, interaction.id.clone(), false, false);
    let discord_handle = build_discord_handle(&config, None, new_state_handle(state.clone()));
    let ctx = DiscordContext {
        discord: discord_handle,
    };

    let result = match on_command(ctx, interaction.clone()).await {
        Ok(result) => result,
        Err(error) => {
            tracing::error!(error = %error, "command handler failed");
            return Ok(discord_json(DiscordJsonInput::Content {
                content: "The Discord command handler failed.".to_string(),
                ephemeral: true,
            }));
        }
    };

    let Some(result) = result else {
        return Ok(discord_json(DiscordJsonInput::Content {
            content: "Command ignored.".to_string(),
            ephemeral: true,
        }));
    };

    let ephemeral = result.ephemeral == Some(true);
    wait_until(Box::pin(dispatch_command(interaction, result, from, state)));
    Ok(discord_deferred_json(ephemeral))
}

fn handle_component_interaction(
    config: Arc<DiscordChannelConfig>,
    interaction: DiscordComponentInteraction,
    from: ChannelFrom,
    wait_until: WaitUntilFn,
) -> Result<ChannelResponse, BoxError> {
    if is_discord_freeform_component(&interaction.custom_id) {
        let prompt = read_message_content(&interaction.raw);
        let modal = build_freeform_modal_response(&interaction.custom_id, prompt.as_deref())?;
        let JsonValue::Object(body) = modal else {
            return Err("discordChannel: malformed modal response.".into());
        };
        return Ok(discord_json_body(&body));
    }

    let input_responses = derive_component_input_responses(&interaction);
    if !input_responses.is_empty() {
        let conversation_id = interaction.message_id.clone();
        wait_until(Box::pin(dispatch_input_responses(
            config,
            DiscordInputResponseInteraction::Component(interaction),
            conversation_id,
            input_responses,
            from,
        )));
    }
    let mut body = JsonObject::new();
    body.insert(
        "type".to_string(),
        JsonValue::from(DISCORD_INTERACTION_RESPONSE_TYPE.deferred_update_message),
    );
    Ok(discord_json_body(&body))
}

fn handle_modal_submit_interaction(
    config: Arc<DiscordChannelConfig>,
    interaction: DiscordModalSubmitInteraction,
    from: ChannelFrom,
    wait_until: WaitUntilFn,
) -> ChannelResponse {
    let input_responses = derive_modal_input_responses(&interaction);
    if !input_responses.is_empty() {
        let conversation_id = interaction
            .message_id
            .clone()
            .unwrap_or_else(|| interaction.id.clone());
        wait_until(Box::pin(dispatch_input_responses(
            config,
            DiscordInputResponseInteraction::ModalSubmit(interaction),
            conversation_id,
            input_responses,
            from,
        )));
    }
    discord_json(DiscordJsonInput::Content {
        content: "Answer received.".to_string(),
        ephemeral: true,
    })
}

async fn dispatch_command(
    interaction: DiscordCommandInteraction,
    result: DiscordCommandResultValue,
    from: ChannelFrom,
    state: DiscordChannelState,
) {
    let turn_message = command_interaction_message(&interaction);
    let context_block = format_discord_context_block(&DiscordInboundContext {
        application_id: Some(interaction.application_id.clone()),
        channel_id: interaction.channel_id.clone(),
        command_name: Some(interaction.command_name.clone()),
        guild_id: interaction.guild_id.clone(),
        interaction_id: interaction.id.clone(),
        user_id: interaction.user.id.clone(),
        username: Some(interaction.user.username.clone()),
    });
    let mut context = vec![context_block];
    if let Some(extra) = &result.context {
        context.extend(extra.iter().cloned());
    }

    let token = discord_continuation_token(&interaction.channel_id, Some(&interaction.id));
    let source = match from(&token) {
        Ok(source) => source,
        Err(error) => {
            tracing::error!(error = %error, "command delivery failed");
            return;
        }
    };
    let send_result = source
        .send(
            turn_message,
            ChannelSendOptions {
                auth: result.auth,
                context: Some(context),
                state: Some(discord_state_to_object(&state)),
                title: result.title,
                ..Default::default()
            },
        )
        .await;
    if let Err(error) = send_result {
        tracing::error!(error = %error, "command delivery failed");
    }
}

async fn dispatch_input_responses(
    config: Arc<DiscordChannelConfig>,
    interaction: DiscordInputResponseInteraction,
    conversation_id: String,
    input_responses: Vec<InputResponse>,
    from: ChannelFrom,
) {
    let (application_id, channel_id, guild_id, interaction_id, interaction_token, channel_type) =
        match &interaction {
            DiscordInputResponseInteraction::Component(value) => (
                &value.application_id,
                &value.channel_id,
                &value.guild_id,
                &value.id,
                &value.token,
                value.channel_type,
            ),
            DiscordInputResponseInteraction::ModalSubmit(value) => (
                &value.application_id,
                &value.channel_id,
                &value.guild_id,
                &value.id,
                &value.token,
                value.channel_type,
            ),
        };
    let channel_id = channel_id.clone();
    let default_auth = default_input_response_auth(&interaction);
    let result = if let Some(handler) = &config.on_input_response {
        let state = DiscordChannelState {
            audience: Some(discord_audience(channel_type)),
            application_id: Some(application_id.clone()),
            channel_id: Some(channel_id.clone()),
            guild_id: guild_id.clone(),
            conversation_id: Some(conversation_id.clone()),
            interaction_token: Some(interaction_token.clone()),
            initial_response_sent: true,
            has_message_anchor: conversation_id != *interaction_id,
        };
        let ctx = DiscordInputResponseContext {
            discord: build_discord_handle(&config, None, new_state_handle(state)),
            default_auth,
        };
        match handler(ctx, interaction).await {
            Ok(result) => result,
            Err(_) => {
                tracing::error!("input response handler failed");
                return;
            }
        }
    } else if config.on_command.is_some() {
        tracing::warn!(
            "dropped a Discord input response: on_command is customized; set on_input_response to admit answers"
        );
        return;
    } else {
        Some(DiscordInputResponseResultValue {
            auth: Some(default_auth),
        })
    };
    let Some(result) = result else {
        return;
    };
    let token = discord_continuation_token(&channel_id, Some(&conversation_id));
    let source = match from(&token) {
        Ok(source) => source,
        Err(error) => {
            tracing::error!(error = %error, "interaction response delivery failed");
            return;
        }
    };
    let respond_result = source
        .respond(
            input_responses,
            ChannelRespondOptions {
                auth: result.auth,
                ..Default::default()
            },
        )
        .await;
    if let Err(error) = respond_result {
        tracing::error!(error = %error, "interaction response delivery failed");
    }
}

fn state_from_interaction(
    interaction: &DiscordCommandInteraction,
    conversation_id: String,
    has_message_anchor: bool,
    initial_response_sent: bool,
) -> DiscordChannelState {
    DiscordChannelState {
        audience: Some(discord_audience(interaction.channel_type)),
        application_id: Some(interaction.application_id.clone()),
        channel_id: Some(interaction.channel_id.clone()),
        conversation_id: Some(conversation_id),
        guild_id: interaction.guild_id.clone(),
        has_message_anchor,
        initial_response_sent,
        interaction_token: Some(interaction.token.clone()),
    }
}

async fn discord_receive(
    config: Arc<DiscordChannelConfig>,
    input: ReceiveInput,
    ctx: ChannelReceiveContext,
) -> Result<adam_channel::Delivery, BoxError> {
    adam_protocol::session::validate_delivery_idempotency_key(input.idempotency_key.as_deref())?;
    let target_object = input.target.as_object();
    let channel_id = target_object.and_then(|object| non_empty_string(object.get("channelId")));
    let Some(channel_id) = channel_id else {
        return Err("discordChannel().receive requires target.channelId.".into());
    };
    let requested_conversation_id =
        target_object.and_then(|object| non_empty_string(object.get("conversationId")));
    let initial_message_value = target_object.and_then(|object| object.get("initialMessage"));
    if initial_message_value.is_some() && requested_conversation_id.is_some() {
        return Err(
            "discordChannel().receive: `conversationId` and `initialMessage` are mutually exclusive.".into(),
        );
    }

    let mut conversation_id = requested_conversation_id.clone().unwrap_or_default();
    let mut has_message_anchor = requested_conversation_id.is_some();
    if let Some(initial_message_value) = initial_message_value {
        let body: DiscordMessageBody = match initial_message_value {
            JsonValue::String(text) => DiscordMessageBody::text(text.clone()),
            other => serde_json::from_value(other.clone())?,
        };
        let handle = build_discord_handle(
            &config,
            None,
            new_state_handle(DiscordChannelState {
                channel_id: Some(channel_id.clone()),
                ..DiscordChannelState::default()
            }),
        );
        let posted = handle.send_channel_message(body).await?;
        conversation_id = posted.id.clone();
        has_message_anchor = !posted.id.is_empty();
    }

    let token = discord_continuation_token(&channel_id, Some(&conversation_id));
    ctx.from(&token)?
        .send_delivery(
            input.message,
            ChannelSendOptions {
                context: input.context,
                history: input.history,
                title: input.title,
                idempotency_key: input.idempotency_key,
                auth: input.auth,
                output_schema: input.output_schema,
                state: Some(discord_state_to_object(&DiscordChannelState {
                    application_id: None,
                    channel_id: Some(channel_id),
                    conversation_id: if conversation_id.is_empty() {
                        None
                    } else {
                        Some(conversation_id)
                    },
                    guild_id: None,
                    has_message_anchor,
                    initial_response_sent: true,
                    interaction_token: None,
                    audience: None,
                })),
                ..Default::default()
            },
        )
        .await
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
    use crate::clock::DiscordClock;
    use crate::defaults::default_discord_auth;
    use crate::hitl::render_input_request_components;
    use adam_channel::channel_address::ChannelAddressInput;
    use adam_channel::channel_operations::create_channel_operations;
    use adam_channel::cross_channel_receive::CrossChannelToFn;
    use adam_channel::define_channel::ChannelContext;
    use adam_channel::route_context::TypeMap;
    use adam_channel::routes::HttpRouteDefinition;
    use adam_channel::runtime::{
        EventStream, ResolvedContinuation, RunHandle, RunInput, Runtime, SharedRuntime,
    };
    use adam_channel::session::{SessionHandleMetadata, create_attach_session_fn};
    use adam_context::keys::{
        AUTH_KEY, CONTINUATION_TOKEN_KEY, SESSION_ID_KEY, SESSION_KEY, Session as ContextSession,
    };
    use adam_context::{ContextContainer, share};
    use adam_definitions::channel::ChannelMethod;
    use adam_protocol::{
        AuthorizationCompletedData, GetEventStreamOptions, InputRequest, MessageCompletedData,
        SendCommand, SessionAuth, SessionCommand, SessionCommandResult, SessionFailedData,
        SessionSendCommandResult, SessionTurn, TurnFailedData, TurnStartedData,
    };
    use ed25519_dalek::{Signer, SigningKey};
    use futures::StreamExt;
    use rand_core::OsRng;
    use std::collections::HashSet;
    use std::sync::atomic::{AtomicU64, Ordering};
    use url::Url;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn test_keys() -> (SigningKey, DiscordPublicKey) {
        let signing_key = SigningKey::generate(&mut OsRng);
        let public_key_hex = hex::encode(signing_key.verifying_key().to_bytes());
        (signing_key, DiscordPublicKey::from(public_key_hex))
    }

    fn signed_request(signing_key: &SigningKey, body: &str) -> ChannelRequest {
        let timestamp = SystemDiscordClock.now_unix_seconds().to_string();
        let message = format!("{timestamp}{body}");
        let signature = hex::encode(signing_key.sign(message.as_bytes()).to_bytes());
        ChannelRequest::new(
            http::Method::POST,
            Url::parse("https://example.com/eve/v1/discord").unwrap(),
        )
        .with_header("content-type", "application/json")
        .with_header("x-signature-ed25519", &signature)
        .with_header("x-signature-timestamp", &timestamp)
        .with_body(body.to_string().into_bytes())
    }

    /// A [`Runtime`] whose `dispatch_continuation` accepts pre-registered continuation tokens
    /// (simulating an existing session, exercised by the HITL tests) and otherwise reports no
    /// active session, which routes discord's command dispatch through `create_session` (the
    /// path that carries the full `RunInput` — auth, message, context, state, title — asserted
    /// on by the command-interaction tests below).
    #[derive(Default)]
    struct FakeRuntime {
        known: Mutex<HashSet<String>>,
        create_calls: Mutex<Vec<RunInput>>,
        dispatch_calls: Mutex<Vec<(String, SendCommand)>>,
        next_id: AtomicU64,
    }

    #[async_trait::async_trait]
    impl Runtime for FakeRuntime {
        fn supports_delivery_publication(&self) -> bool {
            true
        }

        async fn create_delivery(
            &self,
            input: RunInput,
        ) -> Result<adam_channel::delivery::AcceptedCommand, BoxError> {
            self.create_calls.lock().push(input);
            let id = self.next_id.fetch_add(1, Ordering::SeqCst);
            let session_id = format!("sess_{id}");
            Ok(adam_channel::delivery::AcceptedCommand {
                receipt: adam_protocol::DeliveryReceipt {
                    session_id,
                    delivery_id: "fixture-delivery".into(),
                },
                acknowledgement: None,
            })
        }

        async fn create_session(&self, input: RunInput) -> Result<RunHandle, BoxError> {
            self.create_calls.lock().push(input);
            let id = self.next_id.fetch_add(1, Ordering::SeqCst);
            Ok(RunHandle {
                session_id: format!("sess_{id}"),
                events: futures::stream::empty().boxed() as EventStream,
            })
        }

        async fn dispatch_continuation(
            &self,
            continuation_token: &str,
            command: SessionCommand,
        ) -> Result<SessionCommandResult, BoxError> {
            let SessionCommand::Send(send) = command else {
                return Err("FakeRuntime only supports Send commands".into());
            };
            if self.known.lock().contains(continuation_token) {
                self.dispatch_calls
                    .lock()
                    .push((continuation_token.to_string(), send));
                return Ok(SessionCommandResult::Send(
                    SessionSendCommandResult::Accepted {
                        receipt: None,
                        session_id: "existing-session".to_string(),
                        delivery_id: None,
                    },
                ));
            }
            Ok(SessionCommandResult::Send(
                SessionSendCommandResult::SessionNotActive {
                    retryable: Some(false),
                },
            ))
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
            Err("FakeRuntime does not support get_event_stream".into())
        }

        async fn get_stream_tail_index(&self, _session_id: &str) -> Result<i64, BoxError> {
            Err("FakeRuntime does not support get_stream_tail_index".into())
        }
    }

    struct FiredPost {
        response: ChannelResponse,
        runtime: Arc<FakeRuntime>,
    }

    async fn fire_post(
        channel: &DiscordChannel,
        request: ChannelRequest,
        known_tokens: &[&str],
    ) -> FiredPost {
        let runtime = Arc::new(FakeRuntime::default());
        for token in known_tokens {
            runtime.known.lock().insert(format!("discord:{token}"));
        }
        let receive_ctx = create_channel_operations(ChannelAddressInput {
            task_delivery_policy: None,
            adapter: channel.adapter.clone(),
            channel_name: "discord".to_string(),
            metadata: None,
            runtime: runtime.clone() as SharedRuntime,
            turn_policy: None,
        });
        let attach_session = create_attach_session_fn(
            runtime.clone() as SharedRuntime,
            SessionHandleMetadata::default(),
        );
        let to: CrossChannelToFn = Arc::new(|_, _| Err("not supported in test".into()));
        let pending: Arc<Mutex<Vec<BoxFuture<'static, ()>>>> = Arc::new(Mutex::new(Vec::new()));
        let wait_until: WaitUntilFn = {
            let pending = pending.clone();
            Arc::new(move |task| pending.lock().push(task))
        };

        let route = channel
            .routes
            .iter()
            .find_map(|route| match route {
                adam_channel::routes::RouteDefinition::Http(http)
                    if http.method == ChannelMethod::Post =>
                {
                    Some(http.clone())
                }
                _ => None,
            })
            .expect("discord channel should define a POST route");
        let HttpRouteDefinition { handler, .. } = route;

        let args = RouteHandlerArgs {
            from: receive_ctx.from.clone(),
            resolve_session: receive_ctx.resolve_session.clone(),
            attach_session,
            to,
            params: Default::default(),
            wait_until,
            request_ip: None,
            extensions: TypeMap::default(),
        };
        let response = handler(request, args)
            .await
            .expect("route handler should not error");

        let tasks: Vec<BoxFuture<'static, ()>> = pending.lock().drain(..).collect();
        for task in tasks {
            task.await;
        }

        FiredPost { response, runtime }
    }

    fn command_body(overrides: impl FnOnce(&mut serde_json::Value)) -> String {
        let mut body = serde_json::json!({
            "application_id": "APP1",
            "channel_id": "C01",
            "data": {
                "id": "CMD1",
                "name": "ask",
                "options": [{ "name": "message", "type": 3, "value": "hello discord" }],
            },
            "guild_id": "G01",
            "id": "I01",
            "token": "tok",
            "type": 2,
            "user": { "id": "U01", "username": "ada" },
            "version": 1,
        });
        overrides(&mut body);
        body.to_string()
    }

    #[test]
    fn mounts_the_default_discord_interaction_route() {
        let channel = discord_channel(DiscordChannelConfig::default());
        let paths: Vec<(ChannelMethod, String)> = channel
            .routes
            .iter()
            .filter_map(|route| route.as_http().map(|http| (http.method, http.path.clone())))
            .collect();
        assert_eq!(
            paths,
            vec![(ChannelMethod::Post, "/eve/v1/discord".to_string())]
        );
    }

    #[tokio::test]
    async fn responds_to_discord_ping_interactions() {
        let (signing_key, public_key) = test_keys();
        let channel = discord_channel(DiscordChannelConfig {
            credentials: Some(DiscordChannelCredentials {
                public_key: Some(public_key),
                ..Default::default()
            }),
            ..Default::default()
        });

        let fired = fire_post(&channel, signed_request(&signing_key, r#"{"type":1}"#), &[]).await;
        assert_eq!(fired.response.status, StatusCode::OK);
        let body = fired.response.collect_body().await.unwrap();
        let json: JsonValue = serde_json::from_slice(&body).unwrap();
        assert_eq!(json, serde_json::json!({ "type": 1 }));
        assert!(fired.runtime.create_calls.lock().is_empty());
    }

    #[tokio::test]
    async fn rejects_requests_with_invalid_signatures() {
        let (_signing_key, public_key) = test_keys();
        let channel = discord_channel(DiscordChannelConfig {
            credentials: Some(DiscordChannelCredentials {
                public_key: Some(public_key),
                ..Default::default()
            }),
            ..Default::default()
        });

        let mut request = signed_request(&_signing_key, &command_body(|_| {}));
        request = request.with_header("x-signature-ed25519", &"00".repeat(64));
        let fired = fire_post(&channel, request, &[]).await;
        assert_eq!(fired.response.status, StatusCode::UNAUTHORIZED);
        assert!(fired.runtime.create_calls.lock().is_empty());
    }

    #[tokio::test]
    async fn dispatches_verified_application_commands_with_discord_auth_and_state() {
        let (signing_key, public_key) = test_keys();
        let channel = discord_channel(DiscordChannelConfig {
            credentials: Some(DiscordChannelCredentials {
                public_key: Some(public_key),
                ..Default::default()
            }),
            on_command: Some(discord_on_command(|_ctx, interaction| async move {
                Ok(Some(DiscordCommandResultValue {
                    auth: Some(default_discord_auth(&interaction)),
                    ephemeral: None,
                    context: None,
                    title: Some("Discord run".to_string()),
                }))
            })),
            ..Default::default()
        });

        let fired = fire_post(
            &channel,
            signed_request(&signing_key, &command_body(|_| {})),
            &[],
        )
        .await;
        assert_eq!(fired.response.status, StatusCode::OK);
        let body = fired.response.collect_body().await.unwrap();
        let json: JsonValue = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["type"], 5);

        let creates = fired.runtime.create_calls.lock();
        assert_eq!(creates.len(), 1);
        let created = &creates[0];
        assert_eq!(
            created.continuation_token.as_deref(),
            Some("discord:C01:I01")
        );
        assert_eq!(created.channel_name.as_deref(), Some("discord"));
        assert_eq!(created.title.as_deref(), Some("Discord run"));
        let auth = created.auth.as_ref().unwrap();
        assert_eq!(auth.authenticator, "discord-interaction");
        assert_eq!(auth.principal_id, "discord:G01:U01");
        let context = created.input.context.as_ref().unwrap();
        assert!(context[0].contains("<discord_context>"));
        assert!(context[0].contains("application_id: APP1"));
        let message = created.input.message.as_ref().unwrap();
        assert!(format!("{message:?}").contains("hello discord"));
        let state = created.adapter.state.as_ref().unwrap();
        assert_eq!(
            state.get("applicationId").and_then(JsonValue::as_str),
            Some("APP1")
        );
        assert_eq!(
            state.get("channelId").and_then(JsonValue::as_str),
            Some("C01")
        );
        assert_eq!(
            state.get("conversationId").and_then(JsonValue::as_str),
            Some("I01")
        );
        assert_eq!(
            state.get("guildId").and_then(JsonValue::as_str),
            Some("G01")
        );
        assert_eq!(
            state.get("hasMessageAnchor").and_then(JsonValue::as_bool),
            Some(false)
        );
        assert_eq!(
            state
                .get("initialResponseSent")
                .and_then(JsonValue::as_bool),
            Some(false)
        );
        assert_eq!(
            state.get("interactionToken").and_then(JsonValue::as_str),
            Some("tok")
        );
    }

    #[tokio::test]
    async fn acknowledges_commands_without_dispatch_when_on_command_returns_none() {
        let (signing_key, public_key) = test_keys();
        let channel = discord_channel(DiscordChannelConfig {
            credentials: Some(DiscordChannelCredentials {
                public_key: Some(public_key),
                ..Default::default()
            }),
            on_command: Some(discord_on_command(
                |_ctx, _interaction| async move { Ok(None) },
            )),
            ..Default::default()
        });

        let fired = fire_post(
            &channel,
            signed_request(&signing_key, &command_body(|_| {})),
            &[],
        )
        .await;
        assert_eq!(fired.response.status, StatusCode::OK);
        let body = fired.response.collect_body().await.unwrap();
        let json: JsonValue = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["type"], 4);
        assert_eq!(json["data"]["content"], "Command ignored.");
        assert_eq!(json["data"]["flags"], 64);
        assert!(fired.runtime.create_calls.lock().is_empty());
    }

    #[tokio::test]
    async fn delivers_hitl_button_clicks_as_input_responses() {
        let (signing_key, public_key) = test_keys();
        let components = render_input_request_components(&InputRequest {
            action: adam_protocol::ToolCallActionRequest {
                parent_call_id: None,
                call_id: "call_1".to_string(),
                input: Default::default(),
                kind: adam_protocol::ToolCallKind,
                tool_name: "ask_question".to_string(),
            },
            allow_freeform: None,
            display: None,
            kind: adam_protocol::InputRequestKind::Question,
            options: Some(vec![adam_protocol::InputOption {
                description: None,
                id: "approve".to_string(),
                label: "Approve".to_string(),
                style: None,
            }]),
            prompt: "Approve?".to_string(),
            request_id: "call_1".to_string(),
        })
        .unwrap();
        let custom_id = components[0]["components"][0]["custom_id"]
            .as_str()
            .unwrap();

        let channel = discord_channel(DiscordChannelConfig {
            credentials: Some(DiscordChannelCredentials {
                public_key: Some(public_key),
                ..Default::default()
            }),
            ..Default::default()
        });
        let body = serde_json::json!({
            "application_id": "APP1",
            "channel_id": "C01",
            "data": { "component_type": 2, "custom_id": custom_id },
            "id": "I02",
            "message": { "id": "M01" },
            "token": "tok2",
            "type": 3,
            "user": { "id": "U01", "username": "ada" },
            "version": 1,
        })
        .to_string();

        let fired = fire_post(&channel, signed_request(&signing_key, &body), &["C01:M01"]).await;
        assert_eq!(fired.response.status, StatusCode::OK);
        let response_body = fired.response.collect_body().await.unwrap();
        let json: JsonValue = serde_json::from_slice(&response_body).unwrap();
        assert_eq!(json["type"], 6);

        let dispatched = fired.runtime.dispatch_calls.lock();
        assert_eq!(dispatched.len(), 1);
        assert_eq!(dispatched[0].0, "discord:C01:M01");
        let responses = dispatched[0].1.payload.input_responses.as_ref().unwrap();
        assert_eq!(responses[0].option_id.as_deref(), Some("approve"));
        assert_eq!(responses[0].request_id, "call_1");
    }

    fn responder_payload(kind: &str, user: &str, guild: bool) -> JsonValue {
        let components = render_input_request_components(&serde_json::from_value(serde_json::json!({
            "action":{"callId":"call_1","kind":"tool-call","toolName":"approve_tool","input":{}},
            "kind":"tool-approval","requestId":"approval_1","prompt":"Approve?",
            "display": if kind == "select" { Some("select") } else { None },
            "options": if kind == "modal" { serde_json::json!(null) } else { serde_json::json!([{"id":"approve","label":"Approve"}]) },
        })).unwrap()).unwrap();
        let custom_id = &components[0]["components"][0]["custom_id"];
        let mut payload = serde_json::json!({
            "application_id":"APP1", "channel_id":"C01", "id":format!("I-{user}"), "token":"synthetic",
            "message":{"id":"M01"}, "version":1,
            "type": if kind == "modal" { 5 } else { 3 },
            "data": if kind == "modal" {
                serde_json::json!({"custom_id": custom_id, "components":[{"components":[{"custom_id":"eve_freeform_text","value":"Raw <answer> & text"}]}]})
            } else {
                serde_json::json!({"custom_id":custom_id,"component_type":if kind=="select"{3}else{2},"values":if kind=="select"{vec!["approve"]}else{vec![]}})
            },
        });
        if guild {
            payload["guild_id"] = serde_json::json!("G01");
            payload["channel_type"] = serde_json::json!(0);
            payload["member"] =
                serde_json::json!({"nick":"Verified nickname","user":{"id":user,"username":user}});
        } else {
            payload["channel_type"] = serde_json::json!(1);
            payload["user"] = serde_json::json!({"id":user,"username":user});
        }
        payload
    }

    #[tokio::test]
    async fn answers_buttons_selects_and_modals_as_each_verified_guild_or_dm_presser() {
        let (key, public_key) = test_keys();
        let channel = discord_channel(DiscordChannelConfig {
            credentials: Some(DiscordChannelCredentials {
                public_key: Some(public_key),
                ..Default::default()
            }),
            ..Default::default()
        });
        for guild in [true, false] {
            for kind in ["button", "select", "modal"] {
                for user in ["U_REQUESTER", "U_OTHER"] {
                    let payload = responder_payload(kind, user, guild);
                    let fired = fire_post(
                        &channel,
                        signed_request(&key, &payload.to_string()),
                        &["C01:M01"],
                    )
                    .await;
                    assert_eq!(fired.response.status, StatusCode::OK);
                    let sends = fired.runtime.dispatch_calls.lock();
                    assert_eq!(sends.len(), 1, "{kind}/{guild}/{user}");
                    let (token, send) = &sends[0];
                    assert_eq!(token, "discord:C01:M01");
                    let auth = send
                        .auth
                        .as_ref()
                        .expect("explicit responder auth")
                        .as_ref()
                        .expect("default verified principal");
                    assert_eq!(
                        auth.principal_id,
                        if guild {
                            format!("discord:G01:{user}")
                        } else {
                            format!("discord:{user}")
                        }
                    );
                    assert_eq!(
                        auth.attributes["interaction_id"],
                        adam_protocol::AuthAttributeValue::One(format!("I-{user}"))
                    );
                    if guild {
                        assert_eq!(
                            auth.attributes["member_nick"],
                            adam_protocol::AuthAttributeValue::One("Verified nickname".into())
                        );
                    }
                    let answer = &send.payload.input_responses.as_ref().unwrap()[0];
                    assert_eq!(answer.request_id, "approval_1");
                    if kind == "modal" {
                        assert_eq!(answer.text.as_deref(), Some("Raw <answer> & text"));
                    } else {
                        assert_eq!(answer.option_id.as_deref(), Some("approve"));
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn response_admission_distinguishes_mapped_anonymous_missing_and_rejected_answers() {
        let (key, public_key) = test_keys();
        for mode in [
            "default-auth",
            "mapped",
            "anonymous",
            "none",
            "error",
            "unconfigured",
        ] {
            let mapper = if mode == "unconfigured" {
                None
            } else {
                Some(discord_on_input_response(
                    move |ctx, interaction| async move {
                        assert_eq!(interaction.user().id, "U_REQUESTER");
                        assert_eq!(ctx.default_auth.principal_id, "discord:G01:U_REQUESTER");
                        tokio::task::yield_now().await;
                        let state = read_discord_state(&ctx.discord.state);
                        assert_eq!(state.conversation_id.as_deref(), Some("M01"));
                        assert!(state.has_message_anchor);
                        match mode {
                            "none" => Ok(None),
                            "error" => Err("synthetic admission failure".into()),
                            "anonymous" => Ok(Some(DiscordInputResponseResultValue { auth: None })),
                            "mapped" => Ok(Some(DiscordInputResponseResultValue {
                                auth: Some(SessionAuthContext {
                                    principal_id: "application:user:requester".into(),
                                    ..ctx.default_auth
                                }),
                            })),
                            _ => Ok(Some(DiscordInputResponseResultValue {
                                auth: Some(ctx.default_auth),
                            })),
                        }
                    },
                ))
            };
            let channel = discord_channel(DiscordChannelConfig {
                credentials: Some(DiscordChannelCredentials {
                    public_key: Some(public_key.clone()),
                    ..Default::default()
                }),
                on_command: Some(discord_on_command(|_, _| async { Ok(None) })),
                on_input_response: mapper,
                ..Default::default()
            });
            for kind in ["button", "select", "modal"] {
                let fired = fire_post(
                    &channel,
                    signed_request(
                        &key,
                        &responder_payload(kind, "U_REQUESTER", true).to_string(),
                    ),
                    &["C01:M01"],
                )
                .await;
                assert_eq!(fired.response.status, StatusCode::OK);
                let sends = fired.runtime.dispatch_calls.lock();
                if ["none", "error", "unconfigured"].contains(&mode) {
                    assert!(sends.is_empty(), "{mode}/{kind}");
                    assert!(fired.runtime.create_calls.lock().is_empty());
                    continue;
                }
                assert_eq!(sends.len(), 1, "{mode}/{kind}");
                let auth = sends[0]
                    .1
                    .auth
                    .as_ref()
                    .expect("admission always supplies explicit auth/null");
                if mode == "anonymous" {
                    assert!(auth.is_none());
                } else {
                    assert_eq!(
                        auth.as_ref().unwrap().principal_id,
                        if mode == "mapped" {
                            "application:user:requester"
                        } else {
                            "discord:G01:U_REQUESTER"
                        }
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn unanchored_modal_admission_keeps_the_interaction_address_and_explicit_auth() {
        let (key, public_key) = test_keys();
        let channel = discord_channel(DiscordChannelConfig {
            credentials: Some(DiscordChannelCredentials {
                public_key: Some(public_key),
                ..Default::default()
            }),
            on_input_response: Some(discord_on_input_response(|ctx, _| async move {
                let state = read_discord_state(&ctx.discord.state);
                assert!(!state.has_message_anchor);
                assert_eq!(state.conversation_id.as_deref(), Some("I-U_REQUESTER"));
                Ok(Some(DiscordInputResponseResultValue {
                    auth: Some(ctx.default_auth),
                }))
            })),
            ..Default::default()
        });
        let mut payload = responder_payload("modal", "U_REQUESTER", false);
        payload.as_object_mut().unwrap().remove("message");
        let fired = fire_post(
            &channel,
            signed_request(&key, &payload.to_string()),
            &["C01:I-U_REQUESTER"],
        )
        .await;
        assert_eq!(fired.response.status, StatusCode::OK);
        let sends = fired.runtime.dispatch_calls.lock();
        assert_eq!(sends.len(), 1);
        assert_eq!(sends[0].0, "discord:C01:I-U_REQUESTER");
        assert_eq!(
            sends[0]
                .1
                .auth
                .as_ref()
                .unwrap()
                .as_ref()
                .unwrap()
                .principal_id,
            "discord:U_REQUESTER"
        );
    }

    #[tokio::test]
    async fn invalid_signatures_never_invoke_responder_admission() {
        let (_key, public_key) = test_keys();
        let calls = Arc::new(AtomicU64::new(0));
        let observed = calls.clone();
        let channel = discord_channel(DiscordChannelConfig {
            credentials: Some(DiscordChannelCredentials {
                public_key: Some(public_key),
                ..Default::default()
            }),
            on_input_response: Some(discord_on_input_response(move |_, _| {
                observed.fetch_add(1, Ordering::SeqCst);
                async { Ok(None) }
            })),
            ..Default::default()
        });
        let (other_key, _) = test_keys();
        let fired = fire_post(
            &channel,
            signed_request(
                &other_key,
                &responder_payload("button", "U_REQUESTER", true).to_string(),
            ),
            &["C01:M01"],
        )
        .await;
        assert_eq!(fired.response.status, StatusCode::UNAUTHORIZED);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert!(fired.runtime.dispatch_calls.lock().is_empty());
    }

    #[tokio::test]
    async fn opens_and_resolves_freeform_hitl_modals() {
        let (signing_key, public_key) = test_keys();
        let components = render_input_request_components(&InputRequest {
            action: adam_protocol::ToolCallActionRequest {
                parent_call_id: None,
                call_id: "call_1".to_string(),
                input: Default::default(),
                kind: adam_protocol::ToolCallKind,
                tool_name: "ask_question".to_string(),
            },
            allow_freeform: Some(true),
            display: None,
            kind: adam_protocol::InputRequestKind::Question,
            options: None,
            prompt: "Explain".to_string(),
            request_id: "call_1".to_string(),
        })
        .unwrap();
        let custom_id = components[0]["components"][0]["custom_id"]
            .as_str()
            .unwrap();

        let channel = discord_channel(DiscordChannelConfig {
            credentials: Some(DiscordChannelCredentials {
                public_key: Some(public_key),
                ..Default::default()
            }),
            ..Default::default()
        });

        let open_body = serde_json::json!({
            "application_id": "APP1",
            "channel_id": "C01",
            "data": { "component_type": 2, "custom_id": custom_id },
            "id": "I02",
            "message": { "content": "Explain", "id": "M01" },
            "token": "tok2",
            "type": 3,
            "user": { "id": "U01", "username": "ada" },
            "version": 1,
        })
        .to_string();
        let opened = fire_post(
            &channel,
            signed_request(&signing_key, &open_body),
            &["C01:M01"],
        )
        .await;
        let opened_body = opened.response.collect_body().await.unwrap();
        let modal: JsonValue = serde_json::from_slice(&opened_body).unwrap();
        assert_eq!(modal["type"], 9);
        let modal_custom_id = modal["data"]["custom_id"].as_str().unwrap();

        let submit_body = serde_json::json!({
            "application_id": "APP1",
            "channel_id": "C01",
            "data": {
                "components": [{ "components": [{ "custom_id": "eve_freeform_text", "value": "freeform answer" }] }],
                "custom_id": modal_custom_id,
            },
            "id": "I03",
            "message": { "id": "M01" },
            "token": "tok3",
            "type": 5,
            "user": { "id": "U01", "username": "ada" },
            "version": 1,
        })
        .to_string();
        let submitted = fire_post(
            &channel,
            signed_request(&signing_key, &submit_body),
            &["C01:M01"],
        )
        .await;
        assert_eq!(submitted.response.status, StatusCode::OK);
        let submitted_body = submitted.response.collect_body().await.unwrap();
        let submitted_json: JsonValue = serde_json::from_slice(&submitted_body).unwrap();
        assert_eq!(submitted_json["data"]["content"], "Answer received.");

        let dispatched = submitted.runtime.dispatch_calls.lock();
        assert_eq!(dispatched.len(), 1);
        let responses = dispatched[0].1.payload.input_responses.as_ref().unwrap();
        assert_eq!(responses[0].text.as_deref(), Some("freeform answer"));
        assert_eq!(responses[0].request_id, "call_1");
    }

    #[test]
    fn default_discord_auth_derives_guild_scoped_user_auth() {
        let interaction = DiscordCommandInteraction {
            application_id: "APP1".to_string(),
            channel_id: "C01".to_string(),
            channel_type: None,
            guild_id: Some("G01".to_string()),
            id: "I01".to_string(),
            member: None,
            token: "tok".to_string(),
            user: crate::inbound::DiscordUser {
                avatar: None,
                discriminator: None,
                global_name: None,
                id: "U01".to_string(),
                is_bot: false,
                username: "ada".to_string(),
            },
            raw: Default::default(),
            command_id: None,
            command_name: "ask".to_string(),
            options: Vec::new(),
        };
        let auth = default_discord_auth(&interaction);
        assert_eq!(auth.authenticator, "discord-interaction");
        assert_eq!(auth.principal_id, "discord:G01:U01");
        assert_eq!(auth.principal_type, "user");
    }

    fn test_channel_context(
        state: DiscordChannelState,
        api: DiscordApiConfig,
    ) -> (
        ChannelContext<DiscordChannelContext>,
        Arc<dyn adam_definitions::context::SessionContext>,
    ) {
        test_channel_context_with(
            state,
            api,
            Some(DiscordChannelCredentials {
                bot_token: Some(DiscordBotToken::from("bot-token")),
                ..Default::default()
            }),
        )
    }

    fn test_channel_context_with(
        state: DiscordChannelState,
        api: DiscordApiConfig,
        credentials: Option<DiscordChannelCredentials>,
    ) -> (
        ChannelContext<DiscordChannelContext>,
        Arc<dyn adam_definitions::context::SessionContext>,
    ) {
        let mut container = ContextContainer::new();
        container.set(&SESSION_ID_KEY, "sess_1".to_string());
        container.set(&AUTH_KEY, None);
        container.set(&CONTINUATION_TOKEN_KEY, "discord:C01:I01".to_string());
        container.set(
            &SESSION_KEY,
            ContextSession {
                auth: SessionAuth::default(),
                parent: None,
                session_id: "sess_1".to_string(),
                turn: SessionTurn {
                    id: "test-turn".to_string(),
                    sequence: 0,
                },
            },
        );
        let ctx = share(container);
        let session = adam_channel::session::build_session_handle(ctx.clone());
        let shared_state = new_state_handle(state);
        let config = DiscordChannelConfig {
            api: Some(api),
            credentials,
            ..Default::default()
        };
        let discord = build_discord_handle(&config, Some(session.clone()), shared_state.clone());
        let channel_context = ChannelContext {
            channel: Arc::new(DiscordChannelContext {
                discord,
                state: shared_state.clone(),
            }),
            state: shared_state,
            ctx: ctx.clone(),
            session,
        };
        let session_context = Arc::new(
            adam_context::callback_context::build_callback_context_from(&*ctx.lock()).unwrap(),
        ) as Arc<dyn adam_definitions::context::SessionContext>;
        (channel_context, session_context)
    }

    #[tokio::test]
    async fn refuses_overlong_select_ids_before_posting_and_preserves_the_next_answer() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/channels/C01/messages"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({ "channel_id": "C01", "id": "M01" })),
            )
            .expect(1)
            .mount(&server)
            .await;
        let (channel_context, session_context) = test_channel_context(
            DiscordChannelState {
                channel_id: Some("C01".into()),
                ..Default::default()
            },
            DiscordApiConfig {
                api_base_url: Some(server.uri()),
                fetch: None,
            },
        );
        let request = |id: String| -> InputRequest {
            serde_json::from_value(serde_json::json!({
                "action": { "callId": "call_1", "kind": "tool-call", "toolName": "ask_question", "input": {} },
                "display": "select", "kind": "question", "prompt": "Choose one", "requestId": "call_1",
                "options": [{ "id": id, "label": "Visible label" }],
            })).unwrap()
        };
        let requested = |id| adam_protocol::InputRequestedData {
            requests: vec![request(id)],
            sequence: 0,
            step_index: 0,
            turn_id: "turn_1".into(),
        };
        let handler = default_events().input_requested.unwrap();
        let before = channel_context.channel.state();
        let error = handler(
            requested("x".repeat(101)),
            channel_context.clone(),
            session_context.clone(),
        )
        .await
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("select option ids must be at most 100 characters")
        );
        assert!(server.received_requests().await.unwrap().is_empty());
        assert_eq!(channel_context.channel.state(), before);

        let id = "x".repeat(100);
        handler(requested(id.clone()), channel_context, session_context)
            .await
            .unwrap();
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1);
        let posted: JsonValue = requests[0].body_json().unwrap();
        let select = &posted["components"][0]["components"][0];
        assert_eq!(select["options"][0]["value"], id);
        assert_eq!(select["options"][0]["label"], "Visible label");

        let (signing_key, public_key) = test_keys();
        let channel = discord_channel(DiscordChannelConfig {
            credentials: Some(DiscordChannelCredentials {
                public_key: Some(public_key),
                ..Default::default()
            }),
            ..Default::default()
        });
        let body = serde_json::json!({
            "application_id": "APP1", "channel_id": "C01", "id": "I02", "type": 3,
            "data": { "component_type": 3, "custom_id": select["custom_id"], "values": [id] },
            "message": { "id": "M01" }, "token": "synthetic", "user": { "id": "U01", "username": "ada" }, "version": 1,
        }).to_string();
        let fired = fire_post(&channel, signed_request(&signing_key, &body), &["C01:M01"]).await;
        assert_eq!(fired.response.status, StatusCode::OK);
        let dispatched = fired.runtime.dispatch_calls.lock();
        assert_eq!(dispatched.len(), 1);
        assert_eq!(dispatched[0].0, "discord:C01:M01");
        let response = &dispatched[0].1.payload.input_responses.as_ref().unwrap()[0];
        assert_eq!(response.request_id, "call_1");
        assert_eq!(response.option_id.as_deref(), Some(id.as_str()));
    }

    #[tokio::test]
    async fn default_events_post_typing_indicators_for_turn_authorization_and_action_progress() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/channels/C01/typing"))
            .respond_with(ResponseTemplate::new(204))
            .expect(3)
            .mount(&server)
            .await;

        let (channel_context, session_context) = test_channel_context(
            DiscordChannelState {
                channel_id: Some("C01".to_string()),
                ..DiscordChannelState::default()
            },
            DiscordApiConfig {
                api_base_url: Some(server.uri()),
                fetch: None,
            },
        );
        let events = default_events();

        (events.turn_started.unwrap())(
            TurnStartedData {
                sequence: 0,
                turn_id: "t1".to_string(),
                trace: None,
            },
            channel_context.clone(),
            session_context.clone(),
        )
        .await
        .unwrap();
        (events.authorization_completed.unwrap())(
            AuthorizationCompletedData {
                attempt_id: None,
                authorization: None,
                candidate_id: None,
                name: "notion".to_string(),
                outcome: adam_protocol::AuthorizationOutcome::Authorized,
                reason: None,
                sequence: 0,
                step_index: 0,
                turn_id: "t1".to_string(),
            },
            channel_context.clone(),
            session_context.clone(),
        )
        .await
        .unwrap();
        (events.actions_requested.unwrap())(
            adam_protocol::ActionsRequestedData {
                actions: Vec::new(),
                presentation: None,
                sequence: 0,
                step_index: 0,
                turn_id: "t1".to_string(),
            },
            channel_context,
            session_context,
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn default_events_post_the_completed_assistant_message() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/channels/C01/messages"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({ "channel_id": "C01", "id": "M01" })),
            )
            .expect(1)
            .mount(&server)
            .await;

        let (channel_context, session_context) = test_channel_context(
            DiscordChannelState {
                channel_id: Some("C01".to_string()),
                initial_response_sent: true,
                ..DiscordChannelState::default()
            },
            DiscordApiConfig {
                api_base_url: Some(server.uri()),
                fetch: None,
            },
        );
        let events = default_events();
        (events.message_completed.unwrap())(
            MessageCompletedData {
                finish_reason: adam_protocol::AssistantStepFinishReason::Stop,
                message: Some("Hello from the agent".to_string()),
                sequence: 0,
                step_index: 0,
                turn_id: "t1".to_string(),
            },
            channel_context,
            session_context,
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn uses_the_environment_bot_token_for_proactive_messages() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/channels/C01/messages"))
            .and(wiremock::matchers::header(
                "authorization",
                "Bot environment-token",
            ))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({ "channel_id": "C01", "id": "M01" })),
            )
            .expect(1)
            .mount(&server)
            .await;

        let (channel_context, session_context) = test_channel_context_with(
            DiscordChannelState {
                channel_id: Some("C01".to_string()),
                initial_response_sent: true,
                ..DiscordChannelState::default()
            },
            DiscordApiConfig {
                api_base_url: Some(server.uri()),
                fetch: None,
            },
            None,
        );
        let previous = crate::secret::env_var("DISCORD_BOT_TOKEN");
        // SAFETY: no other test in this crate reads or writes `DISCORD_BOT_TOKEN`; every other
        // case configures an explicit bot token. Restored below.
        unsafe { std::env::set_var("DISCORD_BOT_TOKEN", "environment-token") };
        let result = (default_events().message_completed.unwrap())(
            MessageCompletedData {
                finish_reason: adam_protocol::AssistantStepFinishReason::Stop,
                message: Some("Hello from the agent".to_string()),
                sequence: 0,
                step_index: 0,
                turn_id: "t1".to_string(),
            },
            channel_context,
            session_context,
        )
        .await;
        // SAFETY: as above.
        unsafe {
            match previous {
                Some(value) => std::env::set_var("DISCORD_BOT_TOKEN", value),
                None => std::env::remove_var("DISCORD_BOT_TOKEN"),
            }
        }
        result.unwrap();
    }

    /// eve `discordChannel.test.ts` "classifies the %s audience".
    #[test]
    fn classifies_the_s_audience() {
        for audience in [ChannelAudience::Private, ChannelAudience::Unknown] {
            let patch = serde_json::json!({ "audience": audience })
                .as_object()
                .cloned()
                .unwrap();
            let adapter = discord_channel(DiscordChannelConfig::default())
                .adapter
                .merge_state(&patch);
            let project = adapter
                .instrumentation()
                .audience
                .expect("discord declares an audience projector");
            let classified = project(&AudienceContext {
                state: adapter.state.clone(),
                auth: None,
                caller: adam_protocol::AudienceCaller::Anonymous,
                channel: adam_protocol::ConversationChannel {
                    kind: adam_protocol::InstrumentationChannelKind::normalize(Some(
                        "channel:discord",
                    )),
                    name: None,
                },
                mode: adam_protocol::RunMode::Conversation,
                environment: adam_protocol::ConversationEnvironment::Production,
            })
            .unwrap();
            assert_eq!(classified, audience);
        }
    }

    /// eve `discordChannel.test.ts` "swallows typing indicator failures".
    #[tokio::test]
    async fn swallows_typing_indicator_failures() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/channels/C01/typing"))
            .respond_with(ResponseTemplate::new(500))
            .expect(1)
            .mount(&server)
            .await;
        let (channel_context, session_context) = test_channel_context(
            DiscordChannelState {
                channel_id: Some("C01".to_string()),
                ..DiscordChannelState::default()
            },
            DiscordApiConfig {
                api_base_url: Some(server.uri()),
                fetch: None,
            },
        );
        (default_events().turn_started.unwrap())(
            TurnStartedData {
                sequence: 0,
                turn_id: "t1".to_string(),
                trace: None,
            },
            channel_context,
            session_context,
        )
        .await
        .expect("a failed typing indicator must not fail the event");
    }

    /// eve `discordChannel.test.ts` "edits the original response and aliases the session on the
    /// first post".
    #[tokio::test]
    async fn edits_the_original_response_and_aliases_the_session_on_the_first_post() {
        let server = MockServer::start().await;
        Mock::given(method("PATCH"))
            .and(path("/webhooks/APP1/tok/messages/@original"))
            .and(wiremock::matchers::body_partial_json(serde_json::json!({
                "allowed_mentions": { "parse": [] },
                "content": "Hello from the agent",
            })))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({ "channel_id": "C01", "id": "M01" })),
            )
            .expect(1)
            .mount(&server)
            .await;
        let (channel_context, session_context) = test_channel_context(
            DiscordChannelState {
                application_id: Some("APP1".to_string()),
                channel_id: Some("C01".to_string()),
                conversation_id: Some("I01".to_string()),
                guild_id: Some("G01".to_string()),
                has_message_anchor: false,
                initial_response_sent: false,
                interaction_token: Some("tok".to_string()),
                ..DiscordChannelState::default()
            },
            DiscordApiConfig {
                api_base_url: Some(server.uri()),
                fetch: None,
            },
        );
        (default_events().message_completed.unwrap())(
            MessageCompletedData {
                finish_reason: adam_protocol::AssistantStepFinishReason::Stop,
                message: Some("Hello from the agent".to_string()),
                sequence: 0,
                step_index: 0,
                turn_id: "t1".to_string(),
            },
            channel_context.clone(),
            session_context,
        )
        .await
        .unwrap();
        assert_eq!(
            channel_context.state.lock()["conversationId"],
            serde_json::json!("M01")
        );
        assert_eq!(
            adam_context::ContextReaderExt::get(
                &*channel_context.ctx.lock(),
                &CONTINUATION_TOKEN_KEY
            )
            .cloned()
            .as_deref(),
            Some("discord:C01:M01")
        );
    }

    #[tokio::test]
    async fn default_events_post_a_terminal_error_message_on_turn_failure() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/channels/C01/messages"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({ "channel_id": "C01", "id": "M01" })),
            )
            .expect(1)
            .mount(&server)
            .await;

        let (channel_context, session_context) = test_channel_context(
            DiscordChannelState {
                channel_id: Some("C01".to_string()),
                initial_response_sent: true,
                ..DiscordChannelState::default()
            },
            DiscordApiConfig {
                api_base_url: Some(server.uri()),
                fetch: None,
            },
        );
        let events = default_events();
        (events.turn_failed.unwrap())(
            TurnFailedData {
                failure: None,
                code: "internal".to_string(),
                details: None,
                message: "boom".to_string(),
                sequence: 0,
                turn_id: "t1".to_string(),
            },
            channel_context,
            session_context,
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn default_events_post_a_terminal_error_message_on_session_failure() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/channels/C01/messages"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({ "channel_id": "C01", "id": "M01" })),
            )
            .expect(1)
            .mount(&server)
            .await;

        let (channel_context, _session_context) = test_channel_context(
            DiscordChannelState {
                channel_id: Some("C01".to_string()),
                initial_response_sent: true,
                ..DiscordChannelState::default()
            },
            DiscordApiConfig {
                api_base_url: Some(server.uri()),
                fetch: None,
            },
        );
        let events = default_events();
        (events.session_failed.unwrap())(
            SessionFailedData {
                code: "internal".to_string(),
                details: None,
                message: "boom".to_string(),
                session_id: "sess_1".to_string(),
            },
            channel_context,
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn receive_starts_a_proactive_channel_session() {
        let channel = discord_channel(DiscordChannelConfig::default());
        let runtime = Arc::new(FakeRuntime::default());
        let receive_ctx = create_channel_operations(ChannelAddressInput {
            task_delivery_policy: None,
            adapter: channel.adapter.clone(),
            channel_name: "discord".to_string(),
            metadata: None,
            runtime: runtime.clone() as SharedRuntime,
            turn_policy: None,
        });
        let receive = channel
            .receive
            .clone()
            .expect("discord channel should declare receive()");

        let mut target = JsonObject::new();
        target.insert(
            "channelId".to_string(),
            JsonValue::String("C01".to_string()),
        );
        let session = receive(
            ReceiveInput {
 history: Some(receive_imported_history()),
                context: Some(vec!["receiver caller context".into()]),
                title: Some("Receiver caller title".into()),
                output_schema: Some(serde_json::json!({"type":"object","properties":{"count":{"type":"number"},"title":{"type":"string"}},"required":["count","title"]}).as_object().unwrap().clone()),
                idempotency_key: None,
                message: adam_protocol::UserContent::text("start"),
                target: JsonValue::Object(target),
                auth: None,
            },
            receive_ctx,
        )
        .await
        .unwrap();
        assert!(session.receipt().session_id.starts_with("sess_"));

        let creates = runtime.create_calls.lock();
        assert_eq!(
            creates[0].input.context,
            Some(vec!["receiver caller context".into()])
        );
        assert_eq!(creates[0].title.as_deref(), Some("Receiver caller title"));
        assert_eq!(creates[0].input.history, Some(receive_imported_history()));
        assert_eq!(creates[0].input.output_schema, Some(serde_json::json!({"type":"object","properties":{"count":{"type":"number"},"title":{"type":"string"}},"required":["count","title"]}).as_object().unwrap().clone()));
        assert_eq!(creates.len(), 1);
        assert_eq!(
            creates[0].continuation_token.as_deref(),
            Some("discord:C01:")
        );
        let state = creates[0].adapter.state.as_ref().unwrap();
        assert_eq!(
            state.get("channelId").and_then(JsonValue::as_str),
            Some("C01")
        );
        assert_eq!(
            state
                .get("initialResponseSent")
                .and_then(JsonValue::as_bool),
            Some(true)
        );
    }
}
