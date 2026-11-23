//! Backing code for `docs/channels/overview.md` and `docs/channels/eve.md`.

use adam::channels::auth::{local_dev, placeholder_auth};
use adam::channels::eve::channel::eve_channel;
use adam::channels::eve::types::{
    EveChannelCors, EveChannelCorsOptions, EveChannelEvents, EveChannelInput, EveCorsList,
    EveCorsOrigin, EveMessageContext, EveMessageResult,
};
use adam_channel::compiled_channel::Channel;
use adam_protocol::ChannelAudience;

/// `agent/channels/eve.rs`: the minimal override — same routes, your own auth policy. adam has
/// no Vercel OIDC helper (no Vercel dependency by design); `local_dev()` plus `placeholder_auth()`
/// is the framework default's non-Vercel half (`crates/adam/src/channels.rs`'s
/// `default_eve_auth()`) — swap `placeholder_auth()` for real production auth before going live.
pub fn eve_channel_with_custom_auth() -> Channel {
    eve_channel(EveChannelInput::new(vec![local_dev(), placeholder_auth()]))
}

/// `agent/channels/eve.rs` with CORS narrowed to one browser origin. eve's `cors: { origin, ... }`
/// options object is `EveChannelCors` here.
pub fn eve_channel_with_cors() -> Channel {
    eve_channel(
        EveChannelInput::new(vec![local_dev(), placeholder_auth()]).cors(EveChannelCors::Options(
            EveChannelCorsOptions {
                origin: Some(EveCorsOrigin::One("https://app.example.com".to_string())),
                allowed_headers: Some(EveCorsList::List(vec![
                    "authorization".to_string(),
                    "content-type".to_string(),
                ])),
                ..Default::default()
            },
        )),
    )
}

/// `agent/channels/eve.rs` with a constant public audience, for an endpoint whose conversations
/// are all intentionally public. `audience` controls observability content capture, not access.
pub fn eve_channel_with_public_audience() -> Channel {
    eve_channel(
        EveChannelInput::new(vec![local_dev(), placeholder_auth()])
            .audience(ChannelAudience::Public),
    )
}

/// `agent/channels/eve.rs` using `on_message` to add request-specific context before the agent
/// sees the user message (eve's `onMessage`), and `events` to observe stream events from sessions
/// this channel created.
pub fn eve_channel_with_on_message() -> Channel {
    eve_channel(
        EveChannelInput::new(vec![local_dev(), placeholder_auth()])
            .on_message(|ctx: EveMessageContext, message| async move {
                let caller_id = ctx
                    .eve
                    .caller
                    .as_ref()
                    .map(|caller| caller.principal_id.clone())
                    .unwrap_or_else(|| "anonymous".to_string());
                let _ = message;
                Ok(EveMessageResult {
                    history: None,
                    auth: ctx.eve.caller.clone(),
                    context: Some(vec![format!("HTTP caller {caller_id} sent a message")]),
                    title: None,
                })
            })
            .events(EveChannelEvents::default()),
    )
}

/// Any channel — built-in or custom — can request `turnPolicy: "queue"` so each turn finishes
/// before the next message starts, instead of the default `"steer"` (which lets a new message
/// interrupt pending generation and continue the same turn with the correction). This is
/// `adam_protocol::TurnPolicy`, read wherever a channel or a per-send call accepts one.
pub use adam_protocol::TurnPolicy;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn channels_build() {
        let _ = eve_channel_with_custom_auth();
        let _ = eve_channel_with_cors();
        let _ = eve_channel_with_public_audience();
        let _ = eve_channel_with_on_message();
        assert_eq!(TurnPolicy::Queue, TurnPolicy::Queue);
    }
}
