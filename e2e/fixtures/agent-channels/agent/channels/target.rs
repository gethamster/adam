//! Receive-only target channel for the cross-channel handoff smoke test
//! (`agent/channels/target.ts`). The POST route exists only to satisfy the channel manifest's
//! "every channel mounts at least one route" requirement.
//!
//! `adam::channel!` is not in the macro set yet (see `hello/agent/channels/webhook.rs`), so this
//! definition is exported through the generic `adam::export!` escape hatch. The compiled
//! [`adam::channel::Channel`] is cached behind a `LazyLock` and exposed through [`channel()`] so
//! `agent/channels/webhook.rs` can pass the *same* value to `ctx.to(...)`.

use std::sync::LazyLock;

use adam::channel::{
    Channel, ChannelDefinition, ChannelResponse, ChannelSendOptions, define_channel, post,
};
use adam_protocol::{AudienceCaller, ChannelAudience};

static CHANNEL: LazyLock<Channel> = LazyLock::new(|| {
    define_channel(
        ChannelDefinition::<()>::new(vec![post("/target", |_request, _args| async {
            Ok(ChannelResponse::ok_json(
                &adam::serde_json::json!({ "ok": true }),
            ))
        })])
        .audience(|input| {
            Ok(match &input.caller {
                AudienceCaller::Principal { principal } if principal.kind == "service" => {
                    ChannelAudience::Private
                }
                _ => ChannelAudience::Unknown,
            })
        })
        .receive(|input, ctx| async move {
            let session_ref = input
                .target
                .get("sessionRef")
                .and_then(|value| value.as_str())
                .unwrap_or("default")
                .to_string();
            let source = ctx.from(&format!("target:{session_ref}"))?;
            source
                .send_delivery(
                    input.message.clone(),
                    ChannelSendOptions {
                        context: input.context,
 history: input.history,
                        title: input.title,
                        auth: input.auth.clone(),
                        idempotency_key: input.idempotency_key,
                        output_schema: input.output_schema,
                        ..Default::default()
                    },
                )
                .await
        }),
    )
});

/// The compiled channel value, for `agent/channels/webhook.rs`'s `ctx.to(channel::target::channel(), ..)`.
pub fn channel() -> Channel {
    CHANNEL.clone()
}

adam::export!(CHANNEL.clone().into_export());
