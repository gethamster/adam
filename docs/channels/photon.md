---
title: Photon
description: Connect an adam agent to iMessage through Photon.
---

Use `adam::channels::photon::photon_imessage_channel` to receive and reply to iMessages through a
Photon project. It is a thin wrapper around the generic chat-adapter channel bridge
(`adam::channels::chat_sdk::chat_channel`), configured with the `adam_chat_adapter_imessage` adapter —
see `adam-channel-photon`'s module doc for the eve-file-to-adam-module mapping.

Unlike [Linq](./linq.md), `photon_imessage_channel` is a plain synchronous
`fn(PhotonIMessageChannelConfig) -> Channel`, so it drops straight into `adam::export!` with no
blocking shim needed.

adam has no trusted-forwarder verifier equivalent to eve's `vercelOidc()` (see
[Auth & route protection](../guides/auth-and-route-protection.md)): when the channel is configured
without a `webhook_secret` or an explicit `webhook_verifier`, it logs a loud warning and falls
back to trusting every request. Pass one of the two explicitly for production use.

## Add the channel

Add `adam-channel-photon` and `adam-chat-adapter-imessage` as direct dependencies alongside
`adam`. `credentials` is a required, lazily-invoked provider (`IMessageCredentialProvider`) rather
than an `Option`, so every outbound call re-resolves the Photon project id/secret — useful for
rotating credentials:

```rust
pub fn photon_channel_env_credentials() -> Channel {
    let credentials: IMessageCredentialProvider = Arc::new(|| {
        Box::pin(async move {
            let project_id = std::env::var("IMESSAGE_PROJECT_ID")
                .map_err(|_| "IMESSAGE_PROJECT_ID is required".to_string())?;
            let project_secret = std::env::var("IMESSAGE_PROJECT_SECRET")
                .map_err(|_| "IMESSAGE_PROJECT_SECRET is required".to_string())?;
            Ok(IMessageCredentials { project_id, project_secret })
        })
    });

    photon_imessage_channel(PhotonIMessageChannelConfig {
        credentials,
        on_message: None,
        route: None,
        turn_policy: None,
        user_name: Some("my-agent".to_string()),
        webhook_secret: std::env::var("IMESSAGE_WEBHOOK_SECRET")
            .ok()
            .map(Into::into),
        webhook_verifier: None,
        base_url: None,
    })
}
```

(Compiled version: `docs/snippets/src/channels/platforms/photon.rs`, function
`photon_channel_env_credentials`.) The default webhook route is `/eve/v1/photon`; override it with
`route`. The channel derives user auth from each message author (`default_photon_auth`), marks
accepted messages as read, and continues the same adam session for every message in an iMessage
conversation.

After deploying the agent:

1. Create a Photon webhook for your public `https://…/eve/v1/photon` URL.
2. Copy its signing secret into `IMESSAGE_WEBHOOK_SECRET`.
3. Set `IMESSAGE_PROJECT_ID`, `IMESSAGE_PROJECT_SECRET`, and `IMESSAGE_WEBHOOK_SECRET` in the
   host's encrypted environment variables.

`adam integration setup photon` does steps 1 and 2 itself when the agent's deploy target already
has a public URL: it registers the webhook through Photon's API, which returns the signing secret
only in that response, and stores the secret in the agent's vault (brokered credentials) or
`.env.local` (portable credentials). A webhook already registered for the same URL is replaced,
since Photon cannot show its secret again.

`webhook_secret` takes a plain string (`.into()`) or a lazily resolved secret, such as
`adam::channels::credential("photon").secret("IMESSAGE_WEBHOOK_SECRET").map(Into::into)`, which
the channel reads on every inbound request, so a rotated secret applies without a restart.

A new accepted message steers the active turn by default. Steering can interrupt pending model
generation before answer output or local tool execution begins. Executing tools finish first;
after answer output starts, steering waits for the next committed workflow boundary. See
[Overlapping messages](./overview.md#overlapping-messages). Set `turn_policy: Some(TurnPolicy::Queue)`
when every response should finish before Photon starts the next message.

## Custom dispatch

Customize inbound dispatch with `on_message`. Return `None` to ignore a message, or return
`Some(PhotonInboundResult { auth, context, title })` to dispatch, adding background context:

```rust
pub fn photon_channel_with_on_message() -> Channel {
    photon_imessage_channel(PhotonIMessageChannelConfig {
        credentials: /* .. */,
        on_message: Some(Arc::new(|_ctx, message| {
            Box::pin(async move {
                if message.author.is_bot.is_true() {
                    return None;
                }
                Some(PhotonInboundResult {
                    auth: None,
                    context: vec![format!("The sender is {}.", message.author.full_name)],
                    title: None,
                })
            }) as std::pin::Pin<Box<dyn std::future::Future<Output = _> + Send>>
        })),
        route: None,
        turn_policy: None,
        user_name: Some("my-agent".to_string()),
        webhook_secret: Some("whsec_example".into()),
        webhook_verifier: None,
        base_url: None,
    })
}
```

(Compiled version: `docs/snippets/src/channels/platforms/photon.rs`, function
`photon_channel_with_on_message`, credentials elided above for brevity — see the full source for a
static-credential provider.) `auth: None` dispatches under the default auth derived by the
chat-adapter bridge from the message author; return `Some(SessionAuthContext { .. })` to override
it explicitly, as `default_photon_auth` does.

## Other hosts

For a host without a trusted-forwarder OIDC verifier, pass `webhook_secret` directly (as shown
above) rather than relying on `webhook_verifier`. A supplied `webhook_verifier` takes precedence
over `webhook_secret`.

## What to read next

- [Channels overview](./overview.md): the channel contract and every built-in channel
- [Auth & route protection](../guides/auth-and-route-protection.md): authenticating inbound traffic
