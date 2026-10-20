//! Synthetic fixtures follow the exact envelope in pinned @linqapp/chat-sdk-adapter 0.5.1.
use crate::*;
use adam_channel::http::ChannelRequest;
use adam_chat_adapter::{Chat, ChatAdapter, ChatConfig, Concurrency, MemoryState, Message};
use parking_lot::Mutex;
use serde_json::json;
use std::sync::Arc;

#[tokio::test]
async fn real_linq_message_envelope_preserves_identity_parts_reply_and_chat_kind() {
    let adapter = create_linq_adapter(LinqAdapterConfig {
        webhook_verifier: Some(Arc::new(AlwaysTrustVerifier)),
        ..Default::default()
    });
    let chat = Chat::new(ChatConfig {
        user_name: "linq".into(),
        adapters: [("linq".into(), adapter.clone() as Arc<dyn ChatAdapter>)].into(),
        state: Arc::new(MemoryState::new()),
        concurrency: Concurrency::Sequential,
    });
    let seen = Arc::new(Mutex::new(Vec::<Message>::new()));
    let captured = seen.clone();
    chat.on_direct_message(move |thread, message| {
        assert_eq!(thread.id, "linq:chat-one");
        captured.lock().push(message);
        async { Ok(()) }
    });
    chat.on_any_new_message(|_, _| async {
        panic!("known direct messages must use the DM handler")
    });
    adapter.initialize(chat).await.unwrap();
    let payload = json!({"event_type":"message.received","data":{"id":"message-one","chat":{"id":"chat-one","is_group":false},"direction":"inbound","sender_handle":{"id":"handle-one","handle":"+15550000001","is_me":false},"sent_at":"2026-10-20T12:00:00Z","parts":[{"type":"text","value":"yes"},{"type":"media","url":"https://cdn.linqapp.com/photo.png","filename":"photo.png","mime_type":"image/png","size_bytes":12}],"reply_to":{"message_id":"earlier"}}});
    let request = ChannelRequest::new(
        http::Method::POST,
        url::Url::parse("http://localhost/linq").unwrap(),
    )
    .with_json_body(&payload);
    assert_eq!(
        adapter
            .handle_webhook(request, Default::default())
            .await
            .unwrap()
            .status,
        http::StatusCode::OK
    );
    {
        let messages = seen.lock();
        assert_eq!(messages.len(), 1);
        let message = &messages[0];
        assert_eq!(message.id, "message-one");
        assert_eq!(message.author.user_id, "handle-one");
        assert_eq!(message.author.user_name, "+15550000001");
        assert!(!message.author.is_me);
        assert!(message.text.starts_with("yes"));
        assert_eq!(message.attachments.len(), 1);
        assert_eq!(
            message.attachments[0].url.as_deref(),
            Some("https://cdn.linqapp.com/photo.png")
        );
        assert_eq!(message.raw["reply_to"]["message_id"], "earlier");
        assert_eq!(
            message.metadata.date_sent.to_rfc3339(),
            "2026-10-20T12:00:00+00:00"
        );
    }
    for kind in ["message.sent", "chat.typing_indicator.started"] {
        let mut ignored = payload.clone();
        ignored["event_type"] = json!(kind);
        adapter
            .handle_webhook(
                ChannelRequest::new(
                    http::Method::POST,
                    url::Url::parse("http://localhost/linq").unwrap(),
                )
                .with_json_body(&ignored),
                Default::default(),
            )
            .await
            .unwrap();
    }
    let mut outbound = payload;
    outbound["data"]["direction"] = json!("outbound");
    adapter
        .handle_webhook(
            ChannelRequest::new(
                http::Method::POST,
                url::Url::parse("http://localhost/linq").unwrap(),
            )
            .with_json_body(&outbound),
            Default::default(),
        )
        .await
        .unwrap();
    assert_eq!(seen.lock().len(), 1);
}

#[tokio::test]
async fn malformed_provider_messages_never_fall_back_to_legacy_forwarding() {
    let adapter = create_linq_adapter(LinqAdapterConfig {
        webhook_verifier: Some(Arc::new(AlwaysTrustVerifier)),
        ..Default::default()
    });
    for data in [
        json!({"id":"one","text":"unscoped"}),
        json!({"id":"one","chat":{"id":"other:dm"},"direction":"inbound","sender_handle":{"id":"sender"},"parts":[]}),
        json!({"id":"one","chat":{"id":"one"},"direction":"inbound","parts":[]}),
    ] {
        let response = adapter
            .handle_webhook(
                ChannelRequest::new(
                    http::Method::POST,
                    url::Url::parse("http://localhost/linq").unwrap(),
                )
                .with_json_body(&json!({"event_type":"message.received","data":data})),
                Default::default(),
            )
            .await
            .unwrap();
        assert_eq!(response.status, http::StatusCode::BAD_REQUEST);
    }
}
