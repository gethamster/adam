//! `adam-channel-discord`: the Discord channel (eve `public/channels/discord/*`).
//!
//! Discord interactions arrive as signed HTTP POSTs (no websocket gateway connection). This
//! crate verifies each request's Ed25519 signature, parses application-command / message-component
//! / modal-submit interactions, renders HITL controls as Discord message components, and talks to
//! Discord's REST API for typing indicators, channel messages, deferred-interaction edits, and
//! interaction followups.
//!
//! Wire names stay `eve` (route path `/eve/v1/discord`, HITL custom-id prefixes, the
//! `eve.continuationToken` context key) so durable state written by eve deployments rehydrates
//! unchanged.

pub mod api;
pub mod audience;
pub mod channel;
pub mod clock;
pub mod defaults;
pub mod hitl;
pub mod inbound;
pub mod responses;
pub mod secret;
pub mod verify;

pub use api::{
    CallDiscordApiInput, DISCORD_MESSAGE_CONTENT_MAX_LENGTH, DISCORD_NO_MENTIONS, DiscordApiMethod,
    DiscordApiOptions, DiscordApiResponse, DiscordApiResponseBody, DiscordCredentials,
    DiscordFetch, DiscordMessageBody, DiscordPostedMessage, call_discord_api,
    create_discord_followup_message, discord_continuation_token, edit_discord_original_response,
    send_discord_channel_message, split_discord_message_content, trigger_discord_typing_indicator,
};
pub use audience::{discord_audience, discord_instrumentation_metadata};
pub use channel::{
    DiscordApiConfig, DiscordChannel, DiscordChannelConfig, DiscordChannelContext,
    DiscordChannelCredentials, DiscordChannelEvents, DiscordChannelState, DiscordCommandResult,
    DiscordCommandResultValue, DiscordContext, DiscordHandle, DiscordInputResponseContext,
    DiscordInputResponseInteraction, DiscordInputResponseResult, DiscordInputResponseResultValue,
    DiscordReceiveTarget, DiscordRequestOptions, OnCommandFn, OnInputResponseFn, discord_channel,
    discord_on_command, discord_on_input_response, try_discord_channel,
};
pub use clock::{DiscordClock, FakeDiscordClock, SystemDiscordClock};
pub use defaults::{default_discord_auth, default_events, default_on_command};
pub use hitl::{
    DISCORD_COMPONENT_TYPE, DISCORD_HITL_CUSTOM_ID_PREFIX, DISCORD_HITL_FREEFORM_CUSTOM_ID_PREFIX,
    DISCORD_HITL_FREEFORM_TEXT_INPUT_ID, build_freeform_modal_response,
    derive_component_input_responses, derive_modal_input_responses, is_discord_freeform_component,
    render_input_request_components,
};
pub use inbound::{
    DISCORD_EPHEMERAL_MESSAGE_FLAG, DISCORD_INTERACTION_RESPONSE_TYPE, DISCORD_INTERACTION_TYPE,
    DiscordCommandInteraction, DiscordCommandOption, DiscordComponentInteraction,
    DiscordInboundContext, DiscordInteraction, DiscordMember, DiscordModalSubmitInteraction,
    DiscordOptionValue, DiscordUser, command_interaction_message, format_discord_context_block,
    parse_discord_interaction,
};
pub use responses::{
    DiscordJsonInput, discord_deferred_json, discord_json, discord_json_body, read_message_content,
};
pub use secret::{
    DiscordApplicationId, DiscordBotToken, DiscordPublicKey, DiscordSecret, DiscordSecretProvider,
    resolve_discord_application_id, resolve_discord_bot_token, resolve_discord_public_key,
};
pub use verify::{
    DiscordVerifyOptions, DiscordWebhookVerifierFn, DiscordWebhookVerifierOutcome,
    VerifyDiscordSignatureInput, verify_discord_inbound, verify_discord_request,
    verify_discord_signature,
};

/// Instrumentation metadata the channel's `metadata` callback reports for Discord sessions, used
/// for tracing and observability.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DiscordInstrumentationMetadata {
    /// Originating Discord channel id, or `None` when unavailable.
    pub channel_id: Option<String>,
    /// Originating Discord guild id, or `None` when the interaction was not in a guild.
    pub guild_id: Option<String>,
}

/// Error type used across this crate.
pub type BoxError = adam_definitions::BoxError;
/// Boxed future used by this crate's callbacks.
pub type BoxFuture<'a, T> = adam_definitions::BoxFuture<'a, T>;
