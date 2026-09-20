//! `adam-channel-telegram`: the Telegram Bot API channel (eve `public/channels/telegram/*`).
//!
//! [`telegram_channel`] / [`try_telegram_channel`] build a `define_channel` instance serving one
//! webhook route (`POST /eve/v1/telegram` by default): secret-token verification, Bot API
//! delivery with automatic 4096-character message splitting, inline-keyboard HITL with compact
//! `eve:`-prefixed callback data, forum-topic (`message_thread_id`) scoping, attachment upload
//! through the shared upload policy, connection-authorization prompts, and the built-in
//! `turn.started` / `authorization.*` / `input.requested` / `message.completed` /
//! `turn.failed` / `session.failed` event handlers.
//!
//! Wire names stay `eve`: the channel `kind_hint` is `"telegram"` (an adapter discriminator, not
//! a wire string), but callback-data prefixes (`eve:`, `eve_auth:`), the default webhook route
//! path (`/eve/v1/telegram`), and the default env var names (`TELEGRAM_BOT_TOKEN`,
//! `TELEGRAM_WEBHOOK_SECRET_TOKEN`) are copied byte-for-byte from eve.

pub mod api;
pub mod attachments;
pub mod audience;
pub mod authorization;
pub mod authorization_callback;
pub mod channel;
pub mod defaults;
pub mod hitl;
pub mod inbound;
pub mod state;
pub mod verify;

pub use api::{
    CallTelegramApiInput, TELEGRAM_MESSAGE_TEXT_MAX_LENGTH, TelegramApiOptions,
    TelegramApiResponse, TelegramBotToken, TelegramCredentials, TelegramEphemeralMessageParameters,
    TelegramFile, TelegramMessageBody, TelegramMessageResult, answer_telegram_callback_query,
    call_telegram_api, download_telegram_file, edit_telegram_message_reply_markup,
    edit_telegram_message_text, get_telegram_file, resolve_telegram_bot_token,
    send_telegram_chat_action, send_telegram_message, split_telegram_message_text,
    telegram_continuation_token,
};
pub use attachments::{
    TELEGRAM_FILE_URL_PROTOCOL, build_telegram_turn_message, collect_telegram_file_parts,
    create_telegram_fetch_file, create_telegram_file_url,
};
pub use audience::{
    TelegramInstrumentationMetadata, telegram_audience, telegram_instrumentation_metadata,
};
pub use authorization::{
    TELEGRAM_AUTHORIZATION_CALLBACK_PREFIX, TelegramAuthorizationPrompt,
    format_telegram_authorization_display_name, render_telegram_authorization_completed,
    render_telegram_authorization_prompt, render_telegram_authorization_status,
};
pub use channel::{
    TelegramChannelConfig, TelegramChannelCredentials, TelegramChannelEvents, TelegramContext,
    TelegramHandle, TelegramInboundResult, TelegramMessageInput, TelegramOnCallbackQueryFn,
    TelegramOnMessageFn, TelegramReceiveInitialMessage, TelegramReceiveTarget, telegram_channel,
    try_telegram_channel,
};
pub use defaults::{default_telegram_auth, is_telegram_bot_mentioned};
pub use hitl::{
    TELEGRAM_CALLBACK_RESPONSE_PREFIX, TELEGRAM_HITL_CALLBACK_PREFIX,
    TELEGRAM_REPLY_RESPONSE_PREFIX, TelegramHitlState, TelegramInputRequestMessage,
    is_telegram_synthetic_response, register_telegram_freeform_prompt,
    render_telegram_input_request, resolve_telegram_input_responses,
    telegram_callback_input_response, telegram_reply_input_response,
};
pub use inbound::{
    TelegramAttachment, TelegramAttachmentKind, TelegramCallbackQuery, TelegramChat,
    TelegramChatType, TelegramInboundContext, TelegramMessage, TelegramMessageReference,
    TelegramUpdate, TelegramUser, format_telegram_context_block, parse_telegram_chat_type,
    parse_telegram_update,
};
pub use state::{
    TelegramChannelState, initial_telegram_state, state_from_telegram_callback_query,
    state_from_telegram_message, telegram_continuation_token_from_state,
};
pub use verify::{
    TelegramVerifyOptions, TelegramWebhookSecretToken, TelegramWebhookVerifier,
    TelegramWebhookVerifierOutcome, resolve_telegram_webhook_secret_token, verify_telegram_request,
};

/// Error type used across this crate (matches `adam-channel`'s).
pub type BoxError = adam_channel::BoxError;
