---
title: Linq
description: Connect an adam agent to iMessage and SMS through Linq.
---

Use `adam_channel_linq::linq_channel` to receive and reply to iMessage and SMS conversations
through Linq. It is a thin wrapper around the generic chat-adapter channel bridge
(`adam_channel_chat::chat_channel`), configured with the `adam_chat_adapter_linq` adapter — see
`adam-channel-linq`'s module doc for the eve-file-to-adam-module mapping.

**Gap versus eve**: `linq_channel` is an `async fn(LinqChannelConfig) -> Channel` (it eagerly
resolves the signing secret to build the inbound HMAC verifier before returning), while
`adam::export!` expands to a synchronous `fn() -> adam::Export`. There is no sync
`try_linq_channel` yet, so `agent/channels/linq.rs` needs a small blocking shim around the async
constructor until one is added — for example, a `once_cell`/`std::sync::OnceLock` initialized from
a short-lived Tokio runtime, or (once `adam-macros` grows one) an async-aware `export!` variant.
The snippets below use `#[tokio::test]` to await the constructor directly rather than inventing a
blocking wrapper that doesn't exist in the crate.

adam also has no trusted-forwarder verifier equivalent to eve's `vercelOidc()` (see
[Auth & route protection](../guides/auth-and-route-protection)): when `linq_channel` is configured
without a `signing_secret` or an explicit `webhook_verifier`, it logs a loud warning and falls back
to trusting every request. Pass one of the two explicitly for production use.

## Add the channel

Add `adam-channel-linq` and `adam-chat-adapter-linq` as direct dependencies alongside `adam`.

```bash
LINQ_API_KEY=...          # outbound API calls
LINQ_WEBHOOK_SECRET=...   # verifies inbound webhook HMAC signatures
```

```rust
pub async fn linq_channel_env_credentials() -> Channel {
    linq_channel(LinqChannelConfig {
        base_url: None,
        credentials: Some(LinqChannelCredentials {
            api_key: std::env::var("LINQ_API_KEY").ok().map(LinqCredentialValue::from),
            signing_secret: std::env::var("LINQ_WEBHOOK_SECRET")
                .ok()
                .map(LinqCredentialValue::from),
            webhook_verifier: None,
        }),
        on_message: None,
        route: None,
        turn_policy: None,
        user_name: Some("my-agent".to_string()),
    })
    .await
}
```

(Compiled version: `docs/snippets/src/channels/platforms/linq.rs`, function
`linq_channel_env_credentials`.) The default webhook route is `/eve/v1/linq`; override it with
`route`. The channel derives user auth from each message author (`default_linq_auth`), marks
accepted messages as read, and continues the same adam session for every message in a Linq
conversation.

After deploying the agent:

1. Create a Linq webhook for your public `https://…/eve/v1/linq` URL with `message.received`,
   `reaction.added`, and `reaction.removed` events.
2. Set `LINQ_API_KEY` and `LINQ_WEBHOOK_SECRET` in the host's encrypted environment variables.

A new accepted message steers the active turn by default. Before answer output or local tool
execution begins, steering can interrupt pending model generation. Executing tools finish first;
after answer output starts, steering waits for the next committed workflow boundary. See
[Overlapping messages](./overview#overlapping-messages). Set `turn_policy: Some(TurnPolicy::Queue)`
when every response should finish before Linq starts the next message.

## Custom dispatch

Customize inbound dispatch with `on_message`. Return `None` to ignore a message, or return
`Some(LinqInboundResult { auth, context, title })` to dispatch, adding background context:

```rust
pub async fn linq_channel_with_on_message() -> Channel {
    linq_channel(LinqChannelConfig {
        base_url: None,
        credentials: Some(LinqChannelCredentials {
            api_key: Some(LinqCredentialValue::from("example-api-key")),
            signing_secret: Some(LinqCredentialValue::from("example-signing-secret")),
            webhook_verifier: None,
        }),
        on_message: Some(Arc::new(|_ctx, message| {
            Box::pin(async move {
                if message.author.is_bot.is_true() {
                    return None;
                }
                Some(LinqInboundResult {
                    auth: None,
                    context: vec![format!("The sender is {}.", message.author.full_name)],
                    title: None,
                })
            }) as std::pin::Pin<Box<dyn std::future::Future<Output = _> + Send>>
        })),
        route: Some("/eve/v1/linq".to_string()),
        turn_policy: Some(TurnPolicy::Queue),
        user_name: Some("my-agent".to_string()),
    })
    .await
}
```

(Compiled version: `docs/snippets/src/channels/platforms/linq.rs`, function
`linq_channel_with_on_message`.) `auth: None` dispatches under the default auth derived by the
chat-adapter bridge from the message author; return `Some(SessionAuthContext { .. })` to override
it explicitly, as [`default_linq_auth`] does.

## Other hosts

For a host without a trusted-forwarder OIDC verifier, pass `signing_secret` directly (as shown
above) rather than relying on `webhook_verifier`. A supplied `webhook_verifier` takes precedence
over `signing_secret`.

## What to read next

- [Channels overview](./overview): the channel contract and every built-in channel
- [Auth & route protection](../guides/auth-and-route-protection): authenticating inbound traffic
