//! Instrumentation metadata and conversation audience for the Telegram channel (eve
//! `telegram/audience.ts`).

use adam_channel::audience::AudienceContext;
use adam_protocol::{ChannelAudience, JsonObject};
use serde::Serialize;
use serde_json::Value as JsonValue;

use crate::BoxError;
use crate::inbound::TelegramChatType;
use crate::state::TelegramChannelState;

/// Per-session instrumentation metadata for the Telegram channel, exposed to observability
/// tooling. `chat_id`, `chat_type`, and `triggering_user_id` are derived from the current channel
/// state; each stays `None` until an inbound update populates it.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TelegramInstrumentationMetadata {
    pub chat_id: Option<String>,
    pub chat_type: Option<TelegramChatType>,
    pub triggering_user_id: Option<String>,
}

pub fn telegram_instrumentation_metadata(
    state: &TelegramChannelState,
) -> TelegramInstrumentationMetadata {
    TelegramInstrumentationMetadata {
        chat_id: state.chat_id.clone(),
        chat_type: state.chat_type,
        triggering_user_id: state.triggering_user_id.clone(),
    }
}

pub fn telegram_audience(state: &TelegramChannelState) -> ChannelAudience {
    telegram_audience_for_chat_type(state.chat_type)
}

fn telegram_audience_for_chat_type(chat_type: Option<TelegramChatType>) -> ChannelAudience {
    match chat_type {
        Some(
            TelegramChatType::Private
            | TelegramChatType::Group
            | TelegramChatType::Supergroup
            | TelegramChatType::Channel,
        ) => ChannelAudience::Private,
        None => ChannelAudience::Unknown,
    }
}

/// The `metadata(state)` projector for `define_channel`.
pub fn telegram_metadata_projector(state: &JsonObject) -> Result<JsonValue, BoxError> {
    let parsed: TelegramChannelState = serde_json::from_value(JsonValue::Object(state.clone()))?;
    Ok(serde_json::to_value(telegram_instrumentation_metadata(
        &parsed,
    ))?)
}

/// The `audience(input)` classifier for `define_channel`.
pub fn telegram_audience_projector(input: &AudienceContext) -> Result<ChannelAudience, BoxError> {
    let state = match &input.state {
        Some(state) => serde_json::from_value(JsonValue::Object(state.clone()))?,
        None => TelegramChannelState::default(),
    };
    Ok(telegram_audience(&state))
}
