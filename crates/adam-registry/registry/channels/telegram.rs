//! Telegram (`adam add channel/telegram`): Connect your agent to a Telegram bot for 1:1 and group
//! chats.
//!
//! The bot token (`TELEGRAM_BOT_TOKEN`) and webhook secret (`TELEGRAM_WEBHOOK_SECRET_TOKEN`) are
//! read from the environment on every request (eve: `credentials.botToken`).

adam::export!(adam::channels::telegram::telegram_channel(
    adam::channels::telegram::channel::TelegramChannelConfig::default(),
)
.into_export());
