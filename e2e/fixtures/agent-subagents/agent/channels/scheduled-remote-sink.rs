//! Port of eve's `agent/channels/scheduled-remote-sink.ts`: rejects any non-null scheduled reply
//! except the late remote-agent result. `pub fn channel()` is exposed so
//! `agent/schedules/scheduled-remote.rs` can build its own handle for `args.to(..)` (see
//! agent-background-tools' `schedule-sink.rs` for why).

use adam::channel::channel_operations::ChannelSendOptions;
use adam::channel::compiled_channel::Channel;
use adam::channel::define_channel::{ChannelDefinition, ChannelEvents, define_channel};
use adam::channel::http::ChannelResponse;
use adam::channel::routes::post;
use adam_protocol::message::AssistantStepFinishReason;

pub fn channel() -> Channel {
    define_channel(
        ChannelDefinition::<()>::new(vec![post(
            "/scheduled-remote-sink",
            |_request, _args| async { Ok(ChannelResponse::text(http::StatusCode::OK, "ok")) },
        )])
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
                if data.finish_reason != AssistantStepFinishReason::ToolCalls
                    && let Some(message) = data.message.as_deref()
                    && !message.contains("SCHEDULED-REMOTE-FINAL")
                {
                    return Err(format!(
                        "Scheduled remote sink received an unexpected message: {message}"
                    )
                    .into());
                }
                Ok(())
            }),
        ),
    )
}

adam::export!(channel().into_export());
