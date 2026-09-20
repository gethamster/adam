//! Channel-state construction from inbound Telegram updates (eve `telegram/state.ts`).

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_channel::adapter_context::SharedAdapterState;
use adam_protocol::JsonObject;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

use crate::api::telegram_continuation_token;
use crate::hitl::TelegramHitlState;
use crate::inbound::{TelegramCallbackQuery, TelegramChatType, TelegramMessage};

/// JSON-serializable Telegram channel state (eve `TelegramChannelState`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TelegramChannelState {
    /// HITL callback/freeform-reply bookkeeping, flattened to match eve's `extends
    /// TelegramHitlState` wire shape.
    #[serde(flatten)]
    pub hitl: TelegramHitlState,
    /// Telegram bot username used for group mention detection, when configured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bot_username: Option<String>,
    /// Telegram chat id.
    pub chat_id: Option<String>,
    /// Telegram chat type, when known from an inbound update.
    pub chat_type: Option<TelegramChatType>,
    /// Group/supergroup conversation anchor message id.
    pub conversation_id: Option<String>,
    /// Forum topic id, when known.
    pub message_thread_id: Option<i64>,
    /// Telegram user id that triggered the current session/turn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub triggering_user_id: Option<String>,
    /// Public authorization status messages, keyed by connection name.
    #[serde(default)]
    pub pending_auth_message_ids: BTreeMap<String, String>,
}

/// Builds the initial state for a fresh dispatch (no chat/session context yet).
pub fn initial_telegram_state(bot_username: Option<&str>) -> TelegramChannelState {
    TelegramChannelState {
        bot_username: bot_username.map(str::to_string),
        ..Default::default()
    }
}

/// Builds channel state from an inbound Telegram message.
pub fn state_from_telegram_message(
    message: &TelegramMessage,
    bot_username: Option<&str>,
) -> TelegramChannelState {
    let private_chat = message.chat.chat_type == TelegramChatType::Private;
    TelegramChannelState {
        chat_id: Some(message.chat.id.clone()),
        chat_type: Some(message.chat.chat_type),
        conversation_id: if private_chat {
            None
        } else {
            Some(conversation_id_for_message(message))
        },
        message_thread_id: message.message_thread_id,
        triggering_user_id: message.from.as_ref().map(|from| from.id.clone()),
        ..initial_telegram_state(bot_username)
    }
}

/// Builds channel state from an inbound Telegram callback query.
pub fn state_from_telegram_callback_query(
    query: &TelegramCallbackQuery,
    bot_username: Option<&str>,
) -> TelegramChannelState {
    let Some(message) = &query.message else {
        return TelegramChannelState {
            triggering_user_id: Some(query.from.id.clone()),
            ..initial_telegram_state(bot_username)
        };
    };
    let private_chat = message.chat.chat_type == TelegramChatType::Private;
    TelegramChannelState {
        chat_id: Some(message.chat.id.clone()),
        chat_type: Some(message.chat.chat_type),
        conversation_id: if private_chat {
            None
        } else {
            Some(message.message_id.clone())
        },
        message_thread_id: message.message_thread_id,
        triggering_user_id: Some(query.from.id.clone()),
        ..initial_telegram_state(bot_username)
    }
}

/// Derives the channel-local continuation token for the current state.
pub fn telegram_continuation_token_from_state(state: &TelegramChannelState) -> String {
    telegram_continuation_token(
        state.chat_id.as_deref().unwrap_or(""),
        if state.chat_type == Some(TelegramChatType::Private) {
            None
        } else {
            state.conversation_id.as_deref()
        },
        state.message_thread_id,
    )
}

/// Serializes state to the durable JSON shape the adapter stores.
pub fn to_json_object(state: &TelegramChannelState) -> JsonObject {
    match serde_json::to_value(state).expect("TelegramChannelState is always serializable") {
        JsonValue::Object(map) => map,
        _ => JsonObject::new(),
    }
}

/// Wraps a fresh [`TelegramChannelState`] in a new, independently-owned [`SharedAdapterState`]
/// (used before a session exists, e.g. `dispatchMessage`/`dispatchCallbackQuery` in eve, where
/// the state object is plain and only later handed to the framework as the session's initial
/// state).
pub fn to_shared_state(state: &TelegramChannelState) -> SharedAdapterState {
    Arc::new(Mutex::new(to_json_object(state)))
}

/// Reads the current typed state from a shared adapter state, defaulting on any (unexpected)
/// deserialization failure.
pub fn read_state(state: &SharedAdapterState) -> TelegramChannelState {
    let guard = state.lock();
    serde_json::from_value(JsonValue::Object(guard.clone())).unwrap_or_default()
}

/// Writes typed state back into the shared adapter state (round-trips through JSON, matching how
/// the framework snapshots adapter state at step boundaries).
pub fn write_state(state: &SharedAdapterState, value: &TelegramChannelState) {
    *state.lock() = to_json_object(value);
}

fn conversation_id_for_message(message: &TelegramMessage) -> String {
    if message
        .reply_to_message
        .as_ref()
        .and_then(|reply| reply.from.as_ref())
        .is_some_and(|from| from.is_bot)
    {
        message
            .reply_to_message
            .as_ref()
            .unwrap()
            .message_id
            .clone()
    } else {
        message.message_id.clone()
    }
}
