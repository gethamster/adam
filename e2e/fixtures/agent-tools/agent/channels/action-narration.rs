//! Fixture channel that records the narration a channel handler can observe when a streamed
//! action request arrives. The next turn exposes that durable observation through a dynamic
//! tool (`agent/tools/dynamic-channel-action-narration.rs`) so an eval can inspect it over HTTP.
//!
//! `adam::channel!` is not in the macro set yet (see `hello/agent/channels/webhook.rs`), so this
//! definition is exported through the generic `adam::export!` escape hatch.
use adam::JsonValue;
use adam::channel::channel_operations::ChannelSendOptions;
use adam::channel::define_channel::{ChannelDefinition, ChannelEvents, define_channel};
use adam::channel::http::ChannelResponse;
use adam::channel::routes::post;
use adam_protocol::{AssistantStepFinishReason, RuntimeActionRequest};

const STREAMED_ACTION_TOOL: &str = "streamed-action";

#[derive(serde::Deserialize, Default)]
struct StartBody {
    message: Option<String>,
    token: Option<String>,
}

fn first_non_empty_line(message: &str) -> Option<String> {
    message
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .map(str::to_string)
}

fn initial_state() -> adam::JsonObject {
    let mut state = adam::JsonObject::new();
    state.insert("observedNarration".into(), JsonValue::Null);
    state.insert("pendingNarration".into(), JsonValue::Null);
    state
}

adam::export!(
    define_channel(
        ChannelDefinition::<()>::new(vec![post("/action-narration/start", |request, args| async move {
            let body: StartBody = request.json().unwrap_or_default();
            let token = body
                .token
                .filter(|t| !t.trim().is_empty())
                .unwrap_or_else(|| {
                    format!(
                        "{:x}",
                        std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .map(|d| d.as_nanos())
                            .unwrap_or(0)
                    )
                });
            let message = body
                .message
                .filter(|m| !m.trim().is_empty())
                .unwrap_or_else(|| "Reply with the single word: action-narration.".to_string());
            let continuation_token = format!("action-narration:{token}");
            let source = (args.from)(&continuation_token)?;
            let session = source
                .send(
                    message,
                    ChannelSendOptions {
                        state: Some(initial_state()),
                        ..Default::default()
                    },
                )
                .await?;
            Ok(ChannelResponse::ok_json(&adam::serde_json::json!({ "sessionId": session.id })))
        })])
        .metadata(|state: &adam::JsonObject| {
            Ok(adam::serde_json::json!({
                "observedNarration": state.get("observedNarration").cloned().unwrap_or(JsonValue::Null),
            }))
        })
        .events(
            ChannelEvents::default()
                .turn_started(|_data, channel, _ctx| async move {
                    channel.state.lock().insert("pendingNarration".into(), JsonValue::Null);
                    Ok(())
                })
                .message_completed(|data, channel, _ctx| async move {
                    if data.finish_reason != AssistantStepFinishReason::ToolCalls {
                        return Ok(());
                    }
                    let pending = data
                        .message
                        .as_deref()
                        .and_then(first_non_empty_line)
                        .map(JsonValue::String)
                        .unwrap_or(JsonValue::Null);
                    channel.state.lock().insert("pendingNarration".into(), pending);
                    Ok(())
                })
                .actions_requested(|data, channel, _ctx| async move {
                    let requested_streamed_action = data.actions.iter().any(|action| {
                        matches!(
                            action,
                            RuntimeActionRequest::ToolCall { tool_name, .. }
                                if tool_name == STREAMED_ACTION_TOOL
                        )
                    });
                    if !requested_streamed_action {
                        return Ok(());
                    }
                    let mut state = channel.state.lock();
                    let pending = state.get("pendingNarration").cloned().unwrap_or(JsonValue::Null);
                    state.insert("observedNarration".into(), pending);
                    state.insert("pendingNarration".into(), JsonValue::Null);
                    Ok(())
                }),
        )
        .kind_hint("action-narration"),
    )
    .into_export()
);
