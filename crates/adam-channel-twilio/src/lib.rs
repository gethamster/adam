//! `adam-channel-twilio`: the Twilio channel (eve `public/channels/twilio/*`).
//!
//! HMAC-SHA1 request signature verification, SMS / voice routes, TwiML response building, the
//! Twilio REST client for outbound messages, and audience / turn policy.
//!
//! Mirrors eve's `public/channels/twilio/index.ts` export list. See each module's doc comment for
//! its eve source file and, where eve delegates to the un-vendored `@chat-adapter/twilio`
//! package, what evidence the reconstruction here is built from.
//!
//! **No HITL / approval reply-keyword parsing**: checked exhaustively against eve's twilio
//! source — see [`mod@twilio_channel`]'s module doc for the full non-finding.

// `TWILIO_AUTH_TOKEN`/`TWILIO_ACCOUNT_SID` fallback reads happen in this channel's own
// config-resolution code (verify::resolve_twilio_credential), never inside a durable workflow
// body — the same justification `adam-channel-auth` uses for its own env reads. The webhook-url
// and public-base-url resolver closures are inherently `Arc<dyn Fn(...) -> BoxFuture<...>>`
// trait objects; splitting them into named `type` aliases (already done for the public ones)
// still trips this lint on the enum variant's own field, so it's allowed crate-wide rather than
// per-site.
#![allow(clippy::disallowed_methods, clippy::type_complexity)]

pub mod api;
pub mod defaults;
mod error_hint;
pub mod inbound;
pub mod messaging;
pub mod routing;
pub mod twilio_channel;
pub mod twiml;
pub mod verify;

pub use api::{
    TwilioAccountSid, TwilioApiOptions, TwilioApiResponse, TwilioCredentials, TwilioFormBody,
    TwilioFormValue, TwilioSendMessageInput, TwilioUpdateCallInput, call_twilio_api,
    resolve_twilio_account_sid, send_twilio_message, twilio_continuation_token, twilio_form_body,
    update_twilio_call,
};
pub use inbound::{
    TwilioInboundChannel, TwilioInboundContext, TwilioMediaPayload, TwilioParams,
    TwilioTextMessage, TwilioVoiceCall, TwilioVoiceTranscription, format_twilio_context_block,
    parse_twilio_text_message, parse_twilio_voice_call, parse_twilio_voice_transcription,
};
pub use messaging::{
    TwilioSendTemplateInput, TwilioTypingIndicator, TwilioTypingIndicatorInput,
    send_twilio_template, send_twilio_typing_indicator,
};
pub use routing::{
    TwilioPublicBaseUrl, TwilioRoutes, build_twilio_action_url, build_twilio_routes,
    verify_twilio_inbound,
};
pub use twilio_channel::{
    TwilioAllowFrom, TwilioAllowFromValue, TwilioChannel, TwilioChannelConfig,
    TwilioChannelContext, TwilioChannelCredentials, TwilioChannelState, TwilioContext,
    TwilioEventContext, TwilioHandle, TwilioInboundResult, TwilioInstrumentationMetadata,
    TwilioMessagingConfig, TwilioOnText, TwilioOnVoice, TwilioOnVoiceTranscription,
    TwilioReceiveTarget, TwilioSendMessageOptions, TwilioVoiceConfig, TwilioVoiceResult,
    try_twilio_channel, twilio_channel,
};
pub use twiml::{
    TwilioGatherTwimlOptions, TwilioHints, empty_twilio_response, escape_xml,
    gather_speech_twilio_response, say_twilio_response, twiml_response,
};
pub use verify::{
    TwilioAuthToken, TwilioCredential, TwilioVerifiedRequest, TwilioVerifyOptions,
    TwilioWebhookUrl, build_twilio_signature_base, resolve_twilio_auth_token, sign_twilio_request,
    verify_twilio_request,
};

/// Error type used across this crate, matching `adam-channel`'s convention.
pub type BoxError = adam_definitions::BoxError;
/// Boxed future used by hook and event-handler closures.
pub type BoxFuture<'a, T> = adam_definitions::BoxFuture<'a, T>;
