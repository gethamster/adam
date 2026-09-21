//! `adam::channel!` is not in the macro set yet (see `hello/agent/channels/webhook.rs`), so this
//! definition is exported through the generic `adam::export!` escape hatch.
use std::sync::atomic::{AtomicU64, Ordering};

use adam::JsonValue;
use adam::channel::channel_operations::ChannelSendOptions;
use adam::channel::define_channel::{ChannelDefinition, ChannelEvents, define_channel};
use adam::channel::http::ChannelResponse;
use adam::channel::routes::post;

#[derive(serde::Deserialize, Default)]
struct AnchorBody {
    marker: Option<String>,
    message: Option<String>,
    #[serde(rename = "threadId")]
    thread_id: Option<String>,
}

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn fresh_id() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let counter = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("{nanos:x}-{counter:x}")
}

fn non_empty(value: Option<String>) -> Option<String> {
    value.map(|s| s.trim().to_string()).filter(|s| !s.is_empty())
}

/// Returns `(threadId, message)`. eve's `marker` only feeds a synthetic auth attribute this
/// port omits (the wired eval never inspects auth), so it is parsed but unused here.
fn read_body(raw: AnchorBody) -> (String, String) {
    let thread_id = non_empty(raw.thread_id).unwrap_or_else(fresh_id);
    let _marker = non_empty(raw.marker).unwrap_or_else(|| format!("anchor-marker-{thread_id}"));
    let message = non_empty(raw.message)
        .unwrap_or_else(|| "Reply with the single word: anchored.".to_string());
    (thread_id, message)
}

fn initial_state(anchor_token: &str) -> adam::JsonObject {
    let mut state = adam::JsonObject::new();
    state.insert("anchorToken".into(), JsonValue::String(anchor_token.to_string()));
    state.insert("completedMessages".into(), JsonValue::Array(vec![]));
    state.insert("completedTurns".into(), JsonValue::Number(0.into()));
    state.insert("turnIds".into(), JsonValue::Array(vec![]));
    state
}

adam::export!(
    define_channel(
        ChannelDefinition::<()>::new(vec![
            post("/anchor/start", |request, args| async move {
                let body: AnchorBody = request.json().unwrap_or_default();
                let (thread_id, message) = read_body(body);
                let anchor_token = format!("thread:{thread_id}");
                let pending_token = format!("pending:{thread_id}");
                let source = (args.from)(&pending_token)?;
                let session = source
                    .send(
                        message,
                        ChannelSendOptions {
                            state: Some(initial_state(&anchor_token)),
                            ..Default::default()
                        },
                    )
                    .await?;
                Ok(ChannelResponse::ok_json(&adam::serde_json::json!({
                    "ok": true,
                    "anchorToken": anchor_token,
                    "initialContinuationToken": pending_token,
                    "sessionId": session.id,
                })))
            }),
            post("/anchor/reply", |request, args| async move {
                let body: AnchorBody = request.json().unwrap_or_default();
                let (thread_id, message) = read_body(body);
                let anchor_token = format!("thread:{thread_id}");
                let source = (args.from)(&anchor_token)?;
                let session = source
                    .send(
                        message,
                        ChannelSendOptions {
                            state: Some(initial_state(&anchor_token)),
                            ..Default::default()
                        },
                    )
                    .await?;
                Ok(ChannelResponse::ok_json(&adam::serde_json::json!({
                    "ok": true,
                    "anchorToken": anchor_token,
                    "sessionId": session.id,
                })))
            }),
        ])
        .events(
            ChannelEvents::default()
                .turn_started(|data, channel, _ctx| async move {
                    let mut state = channel.state.lock();
                    if let Some(JsonValue::Array(turn_ids)) = state.get_mut("turnIds") {
                        turn_ids.push(JsonValue::String(data.turn_id));
                    }
                    Ok(())
                })
                .message_completed(|data, channel, _ctx| async move {
                    let anchor_token = {
                        let mut state = channel.state.lock();
                        if let Some(JsonValue::Number(count)) = state.get("completedTurns") {
                            let next = count.as_u64().unwrap_or(0) + 1;
                            state.insert("completedTurns".into(), JsonValue::Number(next.into()));
                        }
                        if let Some(JsonValue::Array(messages)) = state.get_mut("completedMessages") {
                            messages.push(JsonValue::String(data.message.clone().unwrap_or_default()));
                        }
                        state
                            .get("anchorToken")
                            .and_then(JsonValue::as_str)
                            .map(str::to_string)
                    };

                    if let (Some(anchor_token), Some(continuation)) =
                        (anchor_token, channel.continuation())
                        && !continuation.token.ends_with(&format!(":{anchor_token}"))
                    {
                        continuation.alias(&anchor_token)?;
                    }
                    Ok(())
                }),
        ),
    )
    .into_export()
);
