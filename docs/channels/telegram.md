---
title: "Telegram"
description: "Reach your agent from Telegram bot webhooks, with inline-keyboard human-in-the-loop prompts and attachments."
---

The Telegram channel puts your agent behind a Telegram bot. It takes Bot API webhooks, checks the
`X-Telegram-Bot-Api-Secret-Token` header before trusting anything, and routes the messages it
cares about (private chats plus group messages that address the bot) to a reply over
`sendMessage`. See [Channels](./overview.md) for the contract this builds on.

## Add the channel

`agent/channels/telegram.rs` wraps `adam::channels::telegram::telegram_channel` in `adam::export!`
(there is no `channel!` macro yet — see [Custom channels](./custom.md)). Add `adam-channel-telegram`
as a direct dependency alongside `adam`.

```rust
pub fn telegram_channel_env_credentials() -> Channel {
    telegram_channel(TelegramChannelConfig {
        bot_username: Some("my_bot".to_string()),
        ..Default::default()
    })
}
```

(Compiled version: `docs/snippets/src/channels/platforms/telegram.rs`, function
`telegram_channel_env_credentials`.)

```bash
TELEGRAM_BOT_TOKEN=123456:...        # replies, typing, callbacks, proactive sends
TELEGRAM_WEBHOOK_SECRET_TOKEN=...    # must match the secret_token you register
```

You can pass the same values via `credentials: TelegramChannelCredentials { bot_token, webhook_secret_token, .. }`:

```rust
pub fn telegram_channel_explicit_credentials() -> Channel {
    telegram_channel(TelegramChannelConfig {
        bot_username: Some("my_bot".to_string()),
        credentials: TelegramChannelCredentials {
            bot_token: Some("123456:example-token".into()),
            webhook_secret_token: Some("example-secret".into()),
            webhook_verifier: None,
        },
        ..Default::default()
    })
}
```

(Compiled version: `docs/snippets/src/channels/platforms/telegram.rs`, function
`telegram_channel_explicit_credentials`.) The channel mounts `POST /eve/v1/telegram`. Register the
deployed URL yourself; adam does not call `setWebhook`:

```bash
curl -X POST "https://api.telegram.org/bot$TELEGRAM_BOT_TOKEN/setWebhook" \
  -H "Content-Type: application/json" \
  -d '{"url":"https://your-app.example.com/eve/v1/telegram",
       "secret_token":"'"$TELEGRAM_WEBHOOK_SECRET_TOKEN"'",
       "allowed_updates":["message","callback_query"]}'
```

## How the channel handles messages

### Dispatch

In a private chat, text, captions, photos, and documents all go through. Groups are stricter. Only
three things wake the bot: a command (`/ask`, `/ask@my_bot`), an `@my_bot` mention (when
`bot_username` is set), or a reply to one of the bot's own messages. Everything else is ignored.

The model-visible `<telegram_context>` includes `bot_username` and `is_mentioned`. `is_mentioned`
is `true` only for an exact `@bot_username` token or targeted command such as `/ask@my_bot`; other
accepted messages set it to `false`.

Forum topics carry `message_thread_id` in the continuation token, so each topic stays on its own
thread.

To customize auth or filtering, override `on_message`. `default_telegram_auth` returns `None` for
system events with no author, or `Some(SessionAuthContext)` otherwise:

```rust
pub fn telegram_channel_with_on_message() -> Channel {
    telegram_channel(TelegramChannelConfig {
        bot_username: Some("my_bot".to_string()),
        on_message: Some(Arc::new(|_ctx, message| {
            Box::pin(async move {
                Ok(default_telegram_auth(&message).map(|auth| TelegramInboundResult {
                    auth: Some(auth),
                    context: None,
                    title: None,
                }))
            }) as std::pin::Pin<Box<dyn std::future::Future<Output = _> + Send>>
        })),
        ..Default::default()
    })
}
```

(Compiled version: `docs/snippets/src/channels/platforms/telegram.rs`, function
`telegram_channel_with_on_message`.) Group privacy mode itself lives in BotFather, not here.

### Delivery

The default `message.completed` handler sends plain text via `sendMessage`. It passes no
`parse_mode`, so any Markdown shows up literally. Replies longer than Telegram's 4096-char limit
are split across messages (`TELEGRAM_MESSAGE_TEXT_MAX_LENGTH`, via `split_telegram_message_text`).
Custom handlers use the Telegram handle on `channel.telegram`.

### Human-in-the-loop (HITL)

Human-in-the-loop (HITL) turns option requests into inline-keyboard buttons and freeform requests
into `ForceReply`. Telegram caps `callback_data` at 64 bytes, so adam keeps compact callback ids in
channel state instead. It acknowledges its own callbacks with `answerCallbackQuery`; anything it
doesn't recognize goes to `on_callback_query`.

### Proactive sessions

Start a session without an inbound message through the channel's `TelegramReceiveTarget` from a
schedule or another channel's `to(...)` call. `target.chat_id` is required. Add
`message_thread_id` to land in a specific forum topic.

Private proactive chats stay keyed to the chat, or to the chat plus `message_thread_id` when you
target a topic. Group and supergroup proactive sends anchor to the bot message id returned by
Telegram, so replies to different bot messages can resume different sessions in the same chat. If
Telegram does not return a recognized chat type for an outbound send, adam keeps the session
unanchored instead of guessing.

### Attachments

Inbound photos and documents are supported. adam fetches them on demand via `getFile`, only when
an upload policy allows the type:

```rust
pub fn telegram_channel_with_upload_policy() -> Channel {
    telegram_channel(TelegramChannelConfig {
        bot_username: Some("my_bot".to_string()),
        upload_policy: UploadPolicyInput::Partial {
            max_bytes: Some(10 * 1024 * 1024),
            allowed_media_types: Some(AllowedMediaTypes::List(vec![
                "image/*".to_string(),
                "application/pdf".to_string(),
            ])),
        },
        ..Default::default()
    })
}
```

(Compiled version: `docs/snippets/src/channels/platforms/telegram.rs`, function
`telegram_channel_with_upload_policy`.)

## What to read next

- [Channels overview](./overview.md): the channel contract and every built-in channel
- [Auth & route protection](../guides/auth-and-route-protection.md): authenticating inbound traffic
