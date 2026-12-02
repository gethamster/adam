---
title: "Twilio"
description: "Reach your agent over SMS and speech-transcribed phone calls with Twilio."
---

The Twilio channel puts your agent on a phone number, so people can text it or call it. Inbound
SMS arrives as a webhook. Inbound calls are answered with TwiML `<Gather input="speech">`, and the
resulting transcript feeds the same adam session that SMS uses, so a caller and a texter look
identical downstream. Every request is checked against `X-Twilio-Signature` before anything else
runs. The raw continuation token is `From:To`. See [Channels](./overview.md) for the contract this
builds on.

**Gap versus eve**: the adam port has no HITL / approval reply-keyword parsing — checked
exhaustively against eve's Twilio source (see `adam::channels::twilio::twilio_channel`'s module
doc). SMS and voice replies to a pending input request are not decoded automatically; you must
handle `input.requested` yourself (see [Human-in-the-loop](#human-in-the-loop-hitl) below).

## Add the channel

`agent/channels/twilio.rs` wraps `adam::channels::twilio::twilio_channel::twilio_channel` in
`adam::export!` (there is no `channel!` macro yet — see [Custom channels](./custom.md)). Add
`adam-channel-twilio` as a direct dependency alongside `adam`.

```rust
pub fn twilio_channel_env_credentials() -> TwilioChannel {
    twilio_channel(TwilioChannelConfig {
        allow_from: Some(TwilioAllowFrom::from("+15551234567")),
        messaging: Some(TwilioMessagingConfig {
            from: Some("+15557654321".to_string()),
            messaging_service_sid: None,
            status_callback_url: None,
        }),
        ..Default::default()
    })
}
```

(Compiled version: `docs/snippets/src/channels/platforms/twilio.rs`, function
`twilio_channel_env_credentials`.)

```bash
TWILIO_ACCOUNT_SID=AC...   # required for default outbound SMS
TWILIO_AUTH_TOKEN=...      # required for inbound signature verification
```

To skip env vars, pass the same values via `credentials: Some(TwilioChannelCredentials { account_sid, auth_token })`:

```rust
pub fn twilio_channel_explicit_credentials() -> TwilioChannel {
    twilio_channel(TwilioChannelConfig {
        allow_from: Some(TwilioAllowFrom::from("+15551234567")),
        credentials: Some(TwilioChannelCredentials {
            account_sid: Some("ACexample".into()),
            auth_token: Some("authtoken".into()),
        }),
        messaging: Some(TwilioMessagingConfig {
            from: Some("+15557654321".to_string()),
            messaging_service_sid: None,
            status_callback_url: None,
        }),
        ..Default::default()
    })
}
```

(Compiled version: `docs/snippets/src/channels/platforms/twilio.rs`, function
`twilio_channel_explicit_credentials`.) The channel mounts three routes under its `route` prefix
(default `/eve/v1/twilio`):

- `POST /eve/v1/twilio/messages`: Messaging webhook
- `POST /eve/v1/twilio/voice`: inbound call webhook
- `POST /eve/v1/twilio/voice/transcription`: speech transcript callback

Point your Twilio number's Messaging webhook at `/messages` and Voice webhook at `/voice`, using
the exact public URL Twilio will call.

## How the channel handles messages

### Dispatch

`allow_from` is required — `try_twilio_channel` errors without it. It gates who can reach the
inbound hooks. Pass a single number, a list, or `"*"` (the wildcard is dangerous; only use it with
an explicit check inside `on_text`/`on_voice`):

```rust
pub fn twilio_channel_multiple_allowed_senders() -> TwilioChannel {
    twilio_channel(TwilioChannelConfig {
        allow_from: Some(TwilioAllowFrom::from(["+15551234567", "+15557654321"])),
        ..Default::default()
    })
}
```

(Compiled version: `docs/snippets/src/channels/platforms/twilio.rs`, function
`twilio_channel_multiple_allowed_senders`.)

`on_text` and `on_voice_transcription` decide dispatch and `auth`. Return `Ok(Some(TwilioInboundResult { auth, title }))`
to proceed or `Ok(None)` to drop the message. `on_voice` fires the moment a call comes in; return
`Ok(None)` to reject it, or return `Ok(Some(TwilioVoiceResult { .. }))` to override the spoken
prompt, language, `<Say voice>`, and speech-recognition options.

```rust
pub fn twilio_channel_with_on_text() -> TwilioChannel {
    twilio_channel(TwilioChannelConfig {
        allow_from: Some(TwilioAllowFrom::from("+15551234567")),
        on_text: Some(Arc::new(|_ctx, message| {
            Box::pin(async move {
                let mut attributes = BTreeMap::new();
                attributes.insert(
                    "to".to_string(),
                    AuthAttributeValue::One(message.to.clone().unwrap_or_default()),
                );
                Ok(Some(TwilioInboundResult {
                    auth: Some(SessionAuthContext {
                        attributes,
                        authenticator: "twilio".to_string(),
                        issuer: None,
                        principal_id: message.from.clone(),
                        principal_type: "user".to_string(),
                        subject: None,
                    }),
                    title: None,
                }))
            }) as std::pin::Pin<Box<dyn std::future::Future<Output = _> + Send>>
        })),
        ..Default::default()
    })
}
```

(Compiled version: `docs/snippets/src/channels/platforms/twilio.rs`, function
`twilio_channel_with_on_text`.)

### Delivery

The default `message.completed` handler sends the reply as SMS through Twilio's Messages API. A
reply to an inbound message can reuse the webhook's `To` as the sender, but a proactive send has
nothing to reuse, so it needs `messaging.from` or `messaging.messaging_service_sid`. Behind a
proxy, set `webhook_url` so signature verification matches the exact configured URL, and
`public_base_url` so voice TwiML can build absolute callback URLs.

### Human-in-the-loop (HITL)

SMS and voice have no native button or card affordance, so HITL prompts do not render as
interactive controls. The agent's `input.requested` event reaches your `events` override for that
event if you declare one. Handle it by sending the prompt as text and mapping the caller's reply
back to the input request yourself — this port does not decode a reply keyword automatically (see
the gap noted above).

### Proactive sessions

Start a session without an inbound message through the channel's `TwilioReceiveTarget` from a
schedule or another channel's `to(...)` call. `target.phone_number` is required, and the channel
needs `messaging.from` or `messaging.messaging_service_sid` for the outbound sender.

### Attachments

Inbound media attachments are not supported on this channel today (`TwilioMediaPayload` is parsed
from MMS `MediaUrl*` fields but not staged as a file attachment).

## Disclaimer

As the deployer, it is your responsibility to ensure your agent complies with applicable laws.

For example, you may be required to inform callers and texters that calls are
recorded/transcribed and processed by an automated AI system, and obtain consent where required
(including two-party-consent jurisdictions). For outbound SMS or calls you initiate, you may be
required to get prior express consent, honor STOP/opt-out and quiet-hour rules, and complete
required carrier registration.

## What to read next

- [Channels overview](./overview.md): the channel contract and every built-in channel
- [Auth & route protection](../guides/auth-and-route-protection.md): authenticating inbound traffic
