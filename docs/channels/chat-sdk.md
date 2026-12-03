---
title: "Chat SDK"
description: "Bridge a ChatAdapter implementation — Slack, Discord, Telegram, email, and more — to your agent through one channel, using your own credentials and state store."
---

The Chat SDK channel connects your agent to any `adam_chat_adapter::ChatAdapter` implementation.
You register handlers for the messages you care about and call `bridge.send` to hand each turn to
adam. Use it to reach a surface adam does not ship a first-class channel for, or when you want to
manage credentials and state with the chat-adapter crate's own primitives rather than a
platform-specific channel crate. See [Channels](./overview.md) for the contract this builds on.

You supply an adapter and a state store: the adapter owns provider auth, webhook verification, and
delivery, while adam owns session dispatch, streaming, typing, and human-in-the-loop. First-class
channels such as [Slack](./slack.md) use their own channel crates and manage credentials directly.

eve's version of this page assumes an npm ecosystem of published Chat SDK adapters
(`@chat-adapter/slack`, `@resend/chat-sdk-adapter`, and similar). adam has no npm ecosystem to
draw on: `adam-chat-adapter` defines the `ChatAdapter` trait and a generic in-memory state
adapter, and two concrete platform adapters ship today — `adam-chat-adapter-linq` and
`adam-chat-adapter-imessage` (used by [Linq](./linq.md) and [Photon](./photon.md)). For any other
surface, implement `ChatAdapter` yourself (`crates/adam-chat-adapter/src/adapter.rs`) — the trait
is the reconstructed surface eve's `chat-sdk` channel actually touches: message post/edit/delete,
threads, typing, cards, reactions, file attachments, thread/channel lookup, webhook handling, and
per-provider event normalization.

## Add the channel

`chat_channel(config)` returns a `ChatSdkChannelBridge { bot, channel }`. Register handlers on
`bot`, call `bridge.send` from those handlers to start or resume an adam session, and export
`channel`:

```rust title="agent/channels/support.rs"
use std::sync::Arc;

use adam_chat_adapter::MemoryStateAdapter;
use adam::channels::chat_sdk::channel::{ChatSdkChannelConfig, ChatSdkSendOptions, chat_channel};

// `MyAdapter` implements `adam_chat_adapter::ChatAdapter` for your surface.
let bridge = chat_channel(
    ChatSdkChannelConfig::new("Support Bot", Arc::new(MemoryStateAdapter::default()))
        .adapter("resend", Arc::new(MyResendAdapter::new())),
);

bridge.bot.on_new_mention(|thread, message| async move {
    thread.subscribe().await?;
    bridge.send(message.text.clone(), ChatSdkSendOptions::new(thread)).await?;
    Ok(())
});

bridge.bot.on_subscribed_message(|thread, message| async move {
    bridge.send(message.text.clone(), ChatSdkSendOptions::new(thread)).await?;
    Ok(())
});

adam::export!(bridge.channel.into_export());
```

`adapters` is a map of adapter name to `Arc<dyn ChatAdapter>`; each entry mounts its own webhook
(see below). `state` takes any `Arc<dyn StateAdapter>`: `MemoryStateAdapter` is fine for local
development, but use a durable adapter in production (backed by `adam-memory`'s storage backends,
or your own) so thread subscriptions and inbound deduplication survive restarts. `send` accepts
anything convertible into `UserContent` (a plain string, or a `Vec` of text/file parts — see
[File uploads](./custom.md#file-uploads)) and must be called from inside a registered handler for
this bridge — it dispatches the turn on the webhook that is currently running
(`crates/adam-channel-chat/src/channel.rs` keeps the active `from` operations in a
`tokio::task_local!` for exactly this reason).

Deploy once the channel file is in place with `adam deploy` (see
[Deployment](../guides/deployment/overview.md)), or build and run the binary yourself:

```bash
adam build --release
./target/release/<bin> serve
```

## Configure the webhook route

Each adapter registers `GET` and `POST` handlers at `/eve/v1/{adapterName}`, so the `resend`
adapter above is served at `/eve/v1/resend`. Point your provider's webhook at that path. The
adapter handles the incoming method. For example, X sends its webhook-verification challenge with
`GET` and delivers events with `POST`.

Override the base path for every adapter with `route`, or pin an individual adapter's path with
`routes`:

```rust
let config = ChatSdkChannelConfig::new("Resend Bot", state)
    .adapter("resend", Arc::new(MyResendAdapter::new()));
let mut config = config;
config.route = Some("/webhooks".to_string()); // resend now mounts at /webhooks/resend
config.routes.insert("resend".to_string(), "/webhooks/inbound-email".to_string()); // …or pin it exactly
```

Use `routes` when a provider requires a fixed URL or when you are migrating an existing endpoint
without changing the provider's settings.

## Audience

Workspace-visible threads are `public`. DMs and private or external threads are `private`; threads
without a known visibility are `unknown`. The audience controls observability content capture, not
access to the thread (`crates/adam-channel-chat/src/audience.rs`'s `chat_sdk_classify_audience`).
See [Audience](./overview.md#audience) for the shared channel model.

## How the channel handles messages

### Dispatch

You choose which events start a turn by registering handlers on `bot` and calling `bridge.send`:

- `on_new_mention(thread, message)` fires on a fresh `@mention` (or, for surfaces like email, a
  new inbound thread). Call `thread.subscribe()` when you want later replies in the same thread to
  keep reaching the agent.
- `on_subscribed_message(thread, message)` fires on subsequent messages in a subscribed thread.
- `on_action`, `on_reaction`, and pattern-routed `on_new_message` handlers are available for
  adapters that emit them.

`send(input, options)` starts or resumes the adam session. The `thread` in `options` determines the
continuation token and the persisted channel state, so replies land back on the originating
thread. `ChatSdkSendOptions` carries `thread`, `auth`, `title`, `mode`, `callback`, `adapter_name`,
and `turn_policy`; `title` sets the adam session's display title without changing the model
message, and `auth` attaches an authenticated principal to the turn.

### Steering

Messages default to `TurnPolicy::Steer`. Before assistant answer output or local tool execution
begins, steering interrupts pending model generation and applies the correction in the same turn.
Executing tools finish and checkpoint their results first. After answer output starts, steering
waits for the next committed workflow boundary. Reasoning and search progress do not count as
answer output; interrupted provider-managed search may run again.

Set `turn_policy: Some(TurnPolicy::Queue)` on `ChatSdkSendOptions` when the active turn should
finish first. Steering preserves the turn ID and completed tool work. If no turn is active, the
message starts a turn normally. You can set the policy once on `ChatSdkChannelConfig.turn_policy`
or override it per `send(...)`.

This policy controls overlapping adam turns. `ChatSdkChannelConfig.concurrency`
(`adam_chat_adapter::chat::Concurrency`) controls overlapping webhook handlers instead; set it to
allow concurrent handling when each inbound message should reach the steering path immediately.

### Delivery

The default handlers post the agent's reply back to the thread — no `events` override required.
Completed assistant messages are posted as markdown so adapters render rich text (and email HTML)
rather than a raw string.

Streaming is on by default: the channel posts an initial message and edits it as tokens arrive
(`message.appended`), throttled by `streaming_edit_interval_ms` (default `1000`). Set
`streaming: Some(false)` for surfaces that deliver one message per turn — email, for example — so
the reply posts once on completion instead of editing.

Typing indicators post automatically where the adapter supports them: a working indicator on
`turn.started`, and tool status on `actions.requested`.

### Optional capabilities degrade gracefully

Adapters do not all implement every operation. When an adapter's `start_typing` or `edit_message`
returns `ChatAdapterError::NotImplemented`, the channel swallows it: typing indicators are
skipped, and a streaming edit falls back to a single final post for the rest of the session. You
never have to guard optional capabilities in your own handlers. The same predicate is exported as
`adam_chat_adapter::is_not_implemented` if you want it in custom `events`.

Override any default by passing `events` on `ChatSdkChannelConfig`. Handlers receive the event
data and a `ChatSdkChannelContext` carrying the rebuilt thread:

```rust
use adam::channels::chat_sdk::channel::ChatSdkChannelEvents;

let mut config = ChatSdkChannelConfig::new("Resend Bot", state)
    .adapter("resend", Arc::new(MyResendAdapter::new()));
config.events = Some(ChatSdkChannelEvents::default().message_completed(|event, ctx| async move {
    if event.finish_reason == Some(adam_protocol::message::AssistantStepFinishReason::ToolCalls) {
        return Ok(());
    }
    let (Some(message), Some(thread)) = (&event.message, &ctx.thread) else {
        return Ok(());
    };
    thread.post_markdown(message).await
}));
```

(Exact builder-method names on `ChatSdkChannelEvents` — this is illustrative; confirm against
`crates/adam-channel-chat/src/channel.rs`'s `ChatSdkChannelEvents` before relying on it.)

### Human-in-the-loop (HITL)

HITL prompts render as a card with buttons. Button clicks resume the parked session automatically
— the channel wires the action handler for you. Change the action-id prefix with
`input_action_prefix` (default `eve_input:`) if your app already uses it, and provide a
`resolve_input_auth` resolver to carry user or tenant auth across the resume.

### Proactive sessions

Start a session without an inbound webhook through `to(channel, target).send(message, options)`
from a schedule's `run` handler, or the same call from another channel's route handler. The target
is a serialized thread, or an adapter name plus a provider-native thread id when that's all you
have.

### Attachments

`send` takes plain text or a `UserContent` built from parts. To forward a message's attachments,
convert it with `adam::channels::chat_sdk::message_to_user_content(&message)`, which returns the plain
text when there are no attachments and a multi-part `UserContent` (text plus one file part per
attachment URL) when there are. See [File uploads](./custom.md#file-uploads) for how adam stages
remote file URLs before the model call.

## Configuration reference

| Field | Default | Purpose |
| --- | --- | --- |
| `adapters` | — | Map of adapter name to `Arc<dyn ChatAdapter>`. One webhook per entry. |
| `state` | — | `Arc<dyn StateAdapter>` for subscriptions, locks, and dedupe. |
| `user_name` | — | Display name for the bot. |
| `route` | `/eve/v1` | Base path for generated adapter webhooks (`{route}/{adapter}`). |
| `routes` | — | Per-adapter path overrides for fixed or migrated webhook URLs. |
| `streaming` | `true` | Post-then-edit streaming. Set `false` for one-message-per-turn surfaces. |
| `streaming_edit_interval_ms` | `1000` | Minimum interval between streaming edits. |
| `events` | built-in | Per-event handlers. A supplied handler replaces that built-in default. |
| `input_action_prefix` | `eve_input:` | Prefix for default HITL button action ids. |
| `resolve_input_auth` | `None` | Auth resolver applied when a HITL button click resumes a session. |
| `concurrency` | `Sequential` | Whether overlapping webhook handlers run concurrently. |

## What to read next

- [Channels overview](./overview.md): the channel contract and every built-in channel
- [Custom channels](./custom.md): build a channel for any surface with `define_channel`
- [Auth & route protection](../guides/auth-and-route-protection.md): authenticating inbound traffic
