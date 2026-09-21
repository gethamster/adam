//! `adam::channel!` is not in the macro set yet (see `hello/agent/channels/webhook.rs`), so this
//! definition is exported through the generic `adam::export!` escape hatch, matching that
//! fixture's pattern.
use std::sync::atomic::{AtomicU64, Ordering};

use adam::JsonValue;
use adam::channel::channel_operations::ChannelSendOptions;
use adam::channel::define_channel::{ChannelDefinition, define_channel};
use adam::channel::http::ChannelResponse;
use adam::channel::routes::post;

#[derive(serde::Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct StartBody {
    message: Option<String>,
    topic: Option<String>,
    #[serde(default)]
    context_messages: Vec<String>,
}

static TOKEN_COUNTER: AtomicU64 = AtomicU64::new(0);

fn fresh_token() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let counter = TOKEN_COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("mp:{nanos:x}-{counter:x}")
}

fn initial_state(topic: Option<String>, context_messages: Vec<String>) -> adam::JsonObject {
    let mut state = adam::JsonObject::new();
    state.insert(
        "topic".into(),
        topic.map(JsonValue::String).unwrap_or(JsonValue::Null),
    );
    state.insert(
        "contextMessages".into(),
        JsonValue::Array(context_messages.into_iter().map(JsonValue::String).collect()),
    );
    state
}

adam::export!(
    define_channel(
        ChannelDefinition::<()>::new(vec![post("/metadata-provider/start", |request, args| async move {
            let body: StartBody = request.json().unwrap_or_default();
            let token = fresh_token();
            let source = (args.from)(&token)?;
            let session = source
                .send(
                    body.message.clone().unwrap_or_else(|| "hello".to_string()),
                    ChannelSendOptions {
                        state: Some(initial_state(body.topic.clone(), body.context_messages.clone())),
                        ..Default::default()
                    },
                )
                .await?;
            Ok(ChannelResponse::ok_json(
                &adam::serde_json::json!({ "ok": true, "sessionId": session.id }),
            ))
        })])
        .metadata(|state: &adam::JsonObject| {
            Ok(adam::serde_json::json!({
                "topic": state.get("topic").cloned().unwrap_or(JsonValue::Null),
                "contextMessages": state.get("contextMessages").cloned().unwrap_or(JsonValue::Array(vec![])),
            }))
        })
        // eve's dynamic resolvers narrow the active channel with `isChannel(ctx.channel, metadataProvider)`
        // (a typed identity check against the imported channel module). adam's `DynamicResolveContext`
        // only exposes `channel.kind: Option<String>` (crates/adam-context/src/dynamic_resolve_context.rs),
        // so this is approximated with a string kind hint the resolvers compare against instead.
        .kind_hint("metadata-provider"),
    )
    .into_export()
);
