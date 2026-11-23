//! Receive-only sink channel (`agent/channels/quiet-sink.ts`) the `quiet-alerts` schedule proactively
//! delivers into via `ctx.to(quiet_sink, {id}).send(...)`. Its `message.completed` hook is the
//! fixture's whole point: when the scheduled prompt's tool result comes back empty, the agent must
//! finish the turn WITHOUT a user-visible message — this hook fails loudly if one slips through.
adam::export!(
    adam::channel::define_channel::define_channel(
        adam::channel::define_channel::ChannelDefinition::<()>::new(vec![
            adam::channel::routes::post("/quiet-sink", |_request, _args| async {
                Ok(adam::channel::http::ChannelResponse::ok_json(
                    &adam::serde_json::json!({ "ok": true }),
                ))
            }),
        ])
        .receive(|input, ctx| async move {
            #[derive(adam::serde::Deserialize)]
            struct QuietSinkTarget {
                id: String,
            }
            let target: QuietSinkTarget = input.target_as()?;
            ctx.from(&target.id)?
                .send_delivery(
                    input.message,
                    adam::channel::ChannelSendOptions {
                        auth: input.auth,
                        context: input.context,
 history: input.history,
                        title: input.title,
                        output_schema: input.output_schema,
                        idempotency_key: input.idempotency_key,
                        ..Default::default()
                    },
                )
                .await
        })
        .events(
            adam::channel::define_channel::ChannelEvents::default().message_completed(
                |data, _channel, _session| async move {
                    if data.finish_reason != adam_protocol::AssistantStepFinishReason::ToolCalls
                        && data.message.is_some()
                    {
                        return Err(format!(
                            "Quiet sink received an unexpected message: {:?}",
                            data.message
                        )
                        .into());
                    }
                    Ok(())
                },
            ),
        ),
    )
    .into_export()
);
