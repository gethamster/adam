//! Delivery target for the `scheduled_export` handler schedule (`channels/schedule-sink.ts`).
//!
//! The only user-facing message this channel may ever receive is the settled report; the
//! launching turn and the pending update wake must stay silent. `pub fn channel()` is exposed
//! (not just `__adam_default`) so `agent/schedules/scheduled_export.rs` can build its own handle
//! to pass to `args.to(..)` — adam's generated module tree for `agent/**` slot files is not a
//! documented cross-referenceable path, so the schedule constructs an equivalent `Channel` value
//! from the same shared constructor rather than importing this file's compiled singleton the way
//! eve's `import scheduleSink from "../channels/schedule-sink"` does.

use adam::channel::channel_operations::ChannelSendOptions;
use adam::channel::compiled_channel::Channel;
use adam::channel::define_channel::{ChannelDefinition, ChannelEvents, define_channel};
use adam::channel::http::ChannelResponse;
use adam::channel::routes::post;
use adam_protocol::message::AssistantStepFinishReason;

pub fn channel() -> Channel {
    define_channel(
        ChannelDefinition::<()>::new(vec![post("/schedule-sink", |_request, _args| async {
            Ok(ChannelResponse::ok_json(&serde_json::json!({ "ok": true })))
        })])
        .receive(|input, ctx| async move {
            let id = input
                .target
                .get("id")
                .and_then(|value| value.as_str())
                .unwrap_or_default()
                .to_string();
            let source = ctx.from(&id)?;
            Ok(source
                .send_delivery(
                    input.message.clone(),
                    ChannelSendOptions {
                        context: input.context,
 history: input.history,
                        title: input.title,
                        output_schema: input.output_schema,
                        idempotency_key: input.idempotency_key,

                        auth: input.auth.clone(),
                        ..Default::default()
                    },
                )
                .await?)
        })
        .events(
            ChannelEvents::default().message_completed(|data, _channel, _ctx| async move {
                let is_settled_report = data
                    .message
                    .as_deref()
                    .is_some_and(|text| text.contains("SCHEDULED-EXPORT-DONE"));
                if data.finish_reason != AssistantStepFinishReason::ToolCalls
                    && data.message.is_some()
                    && !is_settled_report
                {
                    return Err(format!(
                        "Schedule sink received an unexpected message: {:?}",
                        data.message
                    )
                    .into());
                }
                Ok(())
            }),
        ),
    )
}

adam::export!(channel().into_export());
