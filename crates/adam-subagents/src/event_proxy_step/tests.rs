//! eve `execution/session/turn-step.test.ts` (`describe("runProxySubagentEventStep")`).
//!
//! eve's step deserializes the context against a mocked bundle; here the context is handed to
//! [`proxy_subagent_event`] already hydrated, with a real minimal compiled bundle, and the
//! session stream is a real run stream on a `MemoryStore`.

use super::*;
use adam_channel::adapter::{AdapterBehavior, ChannelAdapter};
use adam_channel::adapter_context::AdapterContext;
use adam_channel::{BoxError, BoxFuture};
use adam_context::keys::{
    AUTH_KEY, CONTINUATION_HOOK_TOKENS_KEY, SESSION_ID_KEY, SESSION_TRACE_SEED_KEY,
};
use adam_protocol::JsonValue;
use adam_runtime::runtime_context_keys::CHANNEL_KEY;
use adam_session::durable_session_store::create_durable_session_state;
use adam_workflow::{MemoryStore, WorldStore};
use serde_json::json;

/// eve's caching adapter: its `input.requested` handler appends to `pendingRequests`.
struct Caching;

impl AdapterBehavior for Caching {
    fn event_types(&self) -> Vec<&'static str> {
        vec!["input.requested"]
    }
    fn on_event<'a>(
        &'a self,
        event: &'a StreamEventBody,
        ctx: &'a AdapterContext,
    ) -> BoxFuture<'a, Result<(), BoxError>> {
        Box::pin(async move {
            let data = serde_json::to_value(event)?;
            let mut state = ctx.state.lock();
            let mut pending = state
                .get("pendingRequests")
                .and_then(|value| value.as_array().cloned())
                .unwrap_or_default();
            pending.push(json!({
                "requests": data["data"]["requests"],
                "turnId": data["data"]["turnId"],
            }));
            state.insert("pendingRequests".into(), JsonValue::Array(pending));
            Ok(())
        })
    }
}

/// eve's aliasing adapter: its `input.requested` handler selects two continuation aliases.
struct Aliasing;

impl AdapterBehavior for Aliasing {
    fn event_types(&self) -> Vec<&'static str> {
        vec!["input.requested"]
    }
    fn on_event<'a>(
        &'a self,
        _event: &'a StreamEventBody,
        ctx: &'a AdapterContext,
    ) -> BoxFuture<'a, Result<(), BoxError>> {
        Box::pin(async move {
            ctx.session
                .continuation()
                .expect("a continuation")
                .alias("proxy-first")?;
            ctx.session
                .continuation()
                .expect("a continuation")
                .alias("proxy-second")?;
            Ok(())
        })
    }
}

/// eve's `buildSerializedContextForAdapter(adapter, { acceptedForwardedTracePolicy })`.
async fn context_for(
    behavior: Arc<dyn AdapterBehavior>,
    accepted_forwarded_trace_policy: bool,
) -> ContextContainer {
    let bundle = crate::test_support::bundle_with(None, None, Default::default()).await;
    let mut ctx = ContextContainer::new();
    ctx.set(&AUTH_KEY, None);
    ctx.set(&BUNDLE_KEY, bundle);
    ctx.set(
        &CHANNEL_KEY,
        ChannelAdapter {
            kind: "thread-context".into(),
            state: None,
            behavior,
            activity_presentation: None,
        },
    );
    if accepted_forwarded_trace_policy {
        ctx.set(
            &SESSION_TRACE_SEED_KEY,
            serde_json::from_value(json!({
                "decision": { "action": "record", "recordInputs": false, "recordOutputs": true },
                "forwardedTracePolicy": {
                    "ceiling": { "recordInputs": false, "recordOutputs": true },
                    "originAudience": "private",
                },
                "spanId": "1".repeat(16),
                "traceFlags": 1,
                "traceId": "2".repeat(32),
            }))
            .expect("trace seed"),
        );
    }
    ctx.set(&CONTINUATION_TOKEN_KEY, "http:proxy-test".to_string());
    ctx.set(&MODE_KEY, RunMode::Conversation);
    ctx.set(&SESSION_ID_KEY, "parent-session".to_string());
    ctx
}

/// eve's `buildHookPayload()`.
fn hook_payload() -> HookPayload {
    serde_json::from_value(json!({
        "callId": "call-1",
        "childContinuationToken": "subagent:parent-session:call-1",
        "childSessionId": "child-session",
        "event": {
            "requests": [{
                "action": {
                    "callId": "tool-call-1",
                    "input": {},
                    "kind": "tool-call",
                    "toolName": "dangerous_tool",
                },
                "kind": "tool-approval",
                "options": [
                    { "id": "approve", "label": "Approve" },
                    { "id": "cancel", "label": "Cancel" },
                ],
                "prompt": "Approve?",
                "requestId": "req-1",
            }],
            "sequence": 0,
            "stepIndex": 0,
            "turnId": "child-turn",
        },
        "kind": "subagent-input-request",
        "subagentName": "linear",
    }))
    .expect("hook payload")
}

fn parent_state() -> DurableSessionState {
    create_durable_session_state(&HarnessSession {
        continuation_token: "http:proxy-test".into(),
        session_id: "parent-session".into(),
        ..Default::default()
    })
}

async fn written_events(store: &Arc<MemoryStore>) -> usize {
    let mut count = 0;
    for stream in store.list_streams("parent-session").await.expect("streams") {
        let chunks = store
            .stream_chunks("parent-session", &stream, 0, 10_000)
            .await
            .expect("chunks");
        for chunk in chunks.chunks {
            count += String::from_utf8_lossy(&chunk)
                .lines()
                .filter(|line| !line.trim().is_empty())
                .count();
        }
    }
    count
}

/// eve: "persists adapter-state mutations from the input.requested handler onto the returned
/// serializedContext".
#[tokio::test]
async fn persists_adapter_state_mutations_from_the_input_requested_handler_onto_the_returned_serializedcontext()
 {
    let store = Arc::new(MemoryStore::new());
    let transition = proxy_subagent_event(
        context_for(Arc::new(Caching), true).await,
        &parent_state(),
        RunWritable::new(store.clone(), "parent-session".into(), None),
        &hook_payload(),
        None,
        None,
        true,
    )
    .await
    .expect("proxied");
    let serialized = transition.serialized_context.expect("serialized context");
    let channel = &serialized["eve.channel"];
    assert_eq!(channel["kind"], "thread-context");
    let pending = channel["state"]["pendingRequests"]
        .as_array()
        .expect("pending requests");
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0]["turnId"], "child-turn");
    assert_eq!(pending[0]["requests"][0]["requestId"], "req-1");
    let seed = &serialized["eve.sessionTraceSeed"];
    assert_eq!(
        seed["decision"],
        json!({ "action": "record", "recordInputs": false, "recordOutputs": true })
    );
    assert_eq!(
        seed["forwardedTracePolicy"],
        json!({
            "ceiling": { "recordInputs": false, "recordOutputs": true },
            "originAudience": "private",
        })
    );
    assert!(
        transition
            .session_state
            .expect("session state")
            .has_proxy_input_requests
    );
    // `input.requested`, then the `turn.completed` + `session.waiting` boundary pair.
    assert_eq!(written_events(&store).await, 3);
}

/// eve: "returns every continuation address claimed by the input.requested handler".
#[tokio::test]
async fn returns_every_continuation_address_claimed_by_the_input_requested_handler() {
    let store = Arc::new(MemoryStore::new());
    let transition = proxy_subagent_event(
        context_for(Arc::new(Aliasing), false).await,
        &parent_state(),
        RunWritable::new(store, "parent-session".into(), None),
        &hook_payload(),
        None,
        None,
        true,
    )
    .await
    .expect("proxied");
    assert_eq!(
        transition
            .session_state
            .expect("session state")
            .continuation_token,
        "http:proxy-second"
    );
    let serialized = transition.serialized_context.expect("serialized context");
    assert_eq!(
        serialized[CONTINUATION_TOKEN_KEY.name()],
        json!("http:proxy-second")
    );
    assert_eq!(
        serialized[CONTINUATION_HOOK_TOKENS_KEY.name()],
        json!(["http:proxy-test", "http:proxy-first", "http:proxy-second"])
    );
}
