//! Cases ported 1:1 from eve `public/channels/photon/photonIMessageChannel.test.ts`.
//!
//! eve mocks `chatSdkChannel()` and invokes the registered `onDirectMessage` / `onNewMessage`
//! handlers by hand. Here the same handlers ([`register_handlers`]) are registered on a Chat SDK
//! bridge over the in-memory [`TestAdapter`], and the bridge's webhook route delivers the
//! message, so `bridge.send` runs against [`RecordingRuntime`].

use adam_channel::http::ChannelRequest;
use adam_channel::testing::{RecordingRuntime, fire_route};
use adam_channel_chat::channel::{ChatSdkChannelBridge, ChatSdkChannelConfig};
use adam_chat_adapter::test_adapter::TestAdapter;
use serde_json::{Value as JsonValue, json};

use super::*;

const THREAD_ID: &str = "test:C01:1700000000.000001";

fn bridge(adapter: Arc<TestAdapter>, on_message: PhotonOnMessage) -> Arc<ChatSdkChannelBridge> {
    let mut config = ChatSdkChannelConfig::new("eve", Arc::new(MemoryState::new()));
    config
        .adapters
        .insert("test".to_string(), adapter as Arc<dyn ChatAdapter>);
    config.streaming = Some(false);
    config.concurrency = Concurrency::Concurrent;
    let bridge = Arc::new(chat_channel(config));
    register_handlers(&bridge, on_message);
    bridge
}

async fn deliver(
    bridge: &ChatSdkChannelBridge,
    text: &str,
    runtime: RecordingRuntime,
) -> Arc<RecordingRuntime> {
    let runtime = Arc::new(runtime);
    let request = ChannelRequest::new(
        http::Method::POST,
        url::Url::parse("https://example.com/eve/v1/test").unwrap(),
    )
    .with_header("content-type", "application/json")
    .with_body(serde_json::to_vec(&json!({ "text": text })).unwrap());
    fire_route(&bridge.channel, "photon", request, runtime.clone())
        .await
        .unwrap();
    runtime
}

fn user_auth() -> JsonValue {
    json!({
        "attributes": { "user_name": "alice" },
        "authenticator": "photon-imessage",
        "issuer": "photon",
        "principalId": "photon:user-1",
        "principalType": "user",
        "subject": "user-1",
    })
}

#[tokio::test]
async fn inherits_the_shared_steering_default_for_a_direct_message() {
    let adapter = Arc::new(TestAdapter::new("test").with_dm(true));
    let on_message: PhotonOnMessage = Arc::new(|_ctx, _message| {
        Box::pin(async {
            Some(PhotonInboundResult {
                auth: None,
                context: Vec::new(),
                title: Some("Photon run".to_string()),
            })
        })
    });
    let bridge = bridge(adapter, on_message);

    // No session owns the thread yet, so the send starts one and the title rides on the new run.
    let runtime = deliver(&bridge, "Steer this response", RecordingRuntime::unowned()).await;

    let sends = runtime.sends();
    assert_eq!(sends.len(), 1);
    let (token, send) = &sends[0];
    assert_eq!(token, &format!("photon:{THREAD_ID}"));
    assert!(
        send["payload"]["message"]
            .to_string()
            .contains("Steer this response"),
        "{send}"
    );
    assert_eq!(send["auth"], JsonValue::Null);
    assert_eq!(send["idempotencyKey"], "message-1");
    assert_eq!(
        runtime.created.lock()[0].idempotency_key.as_deref(),
        Some("message-1")
    );
    // No per-send override: the delivery inherits the shared steering default.
    assert!(
        send.get("turnPolicy")
            .is_none_or(|policy| policy.is_null() || policy == "steer"),
        "{send}"
    );
    assert!(runtime.cancels().is_empty());
    assert_eq!(
        runtime.created.lock()[0].title.as_deref(),
        Some("Photon run")
    );
}

#[tokio::test]
async fn derives_user_auth_for_default_direct_message_dispatch() {
    let adapter = Arc::new(TestAdapter::new("test").with_dm(true));
    let bridge = bridge(adapter, default_on_message());

    let runtime = deliver(&bridge, "Hello Photon", RecordingRuntime::default()).await;

    let sends = runtime.sends();
    assert_eq!(sends.len(), 1);
    assert!(
        sends[0].1["payload"]["message"]
            .to_string()
            .contains("Hello Photon")
    );
    assert_eq!(sends[0].1["auth"], user_auth());
    assert_eq!(sends[0].1["idempotencyKey"], "message-1");
}

#[tokio::test]
async fn quoted_reply_context_reaches_the_model_with_the_original_reply() {
    let bridge = bridge(
        Arc::new(TestAdapter::new("test").with_dm(true)),
        default_on_message(),
    );
    let runtime = Arc::new(RecordingRuntime::default());
    let request=ChannelRequest::new(http::Method::POST,url::Url::parse("https://example.com/eve/v1/test").unwrap())
        .with_json_body(&json!({"text":"yes","content":{"type":"reply","target":{"id":"earlier","contentPreview":"Meet at seven?","direction":"outbound"}}}));
    fire_route(&bridge.channel, "photon", request, runtime.clone())
        .await
        .unwrap();
    let sends = runtime.sends();
    let context = sends[0].1["payload"]["context"].to_string();
    assert!(context.contains("Meet at seven?"));
    assert!(context.contains("one of your earlier messages"));
    assert!(context.contains("earlier"));
    assert!(sends[0].1["payload"]["message"].to_string().contains("yes"));
}

#[tokio::test]
async fn drops_blank_inbound_messages_without_cancelling_or_sending() {
    let adapter = Arc::new(TestAdapter::new("test").with_dm(true));
    let bridge = bridge(adapter, default_on_message());

    let runtime = deliver(&bridge, "  \n", RecordingRuntime::default()).await;

    assert!(runtime.sends().is_empty());
    assert!(runtime.cancels().is_empty());
}

#[tokio::test]
async fn routes_group_messages_without_a_chat_sdk_subscription() {
    let adapter = Arc::new(TestAdapter::new("test").with_dm(false));
    let bridge = bridge(adapter, default_on_message());

    let runtime = deliver(&bridge, "Hello group", RecordingRuntime::default()).await;

    let sends = runtime.sends();
    assert_eq!(sends.len(), 1);
    assert_eq!(sends[0].0, format!("photon:{THREAD_ID}"));
    assert!(
        sends[0].1["payload"]["message"]
            .to_string()
            .contains("Hello group")
    );
    assert_eq!(sends[0].1["auth"], user_auth());
}
