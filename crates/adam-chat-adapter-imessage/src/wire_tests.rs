//! Synthetic fixtures follow the exact Spectrum envelope in the pinned Photon adapter 3.2.0.
use crate::*;
use adam_channel::http::ChannelRequest;
use adam_chat_adapter::{Chat, ChatAdapter, ChatConfig, Concurrency, MemoryState, Message};
use parking_lot::Mutex;
use serde_json::json;
use std::sync::Arc;

#[tokio::test]
async fn spectrum_message_envelope_preserves_reply_text_scope_and_sender() {
    let adapter = create_imessage_adapter(IMessageAdapterConfig {
        credentials: Arc::new(|| {
            Box::pin(async { panic!("inbound parsing must not fetch project credentials") })
        }),
        webhook_verifier: Some(Arc::new(AlwaysTrustVerifier)),
        base_url: None,
        user_name: None,
    });
    let chat = Chat::new(ChatConfig {
        user_name: "helper".into(),
        adapters: [("imessage".into(), adapter.clone() as Arc<dyn ChatAdapter>)].into(),
        state: Arc::new(MemoryState::new()),
        concurrency: Concurrency::Sequential,
    });
    let seen = Arc::new(Mutex::new(Vec::<Message>::new()));
    let captured = seen.clone();
    chat.on_direct_message(move |thread, message| {
        assert_eq!(thread.id, "imessage:iMessage;-;+15550000001~+15550000002");
        captured.lock().push(message);
        async { Ok(()) }
    });
    chat.on_any_new_message(|_, _| async {
        panic!("known direct messages must use the DM handler")
    });
    adapter.initialize(chat).await.unwrap();
    let payload = json!({"event":"messages","space":{"id":"iMessage;-;+15550000001","phone":"+15550000002"},"message":{"id":"message-one","sender":{"id":"+15550000001"},"direction":"inbound","timestamp":"2026-10-20T12:00:00Z","content":{"type":"reply","content":{"type":"text","text":"yes"},"target":{"id":"earlier","contentPreview":"Meet at seven?"}}}});
    let request = ChannelRequest::new(
        http::Method::POST,
        url::Url::parse("http://localhost/photon").unwrap(),
    )
    .with_header("x-spectrum-event", "messages")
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
        assert_eq!(message.author.user_id, "+15550000001");
        assert!(!message.author.is_me);
        assert_eq!(message.text, "yes");
        assert_eq!(message.raw["content"]["target"]["id"], "earlier");
        assert_eq!(
            message.metadata.date_sent.to_rfc3339(),
            "2026-10-20T12:00:00+00:00"
        );
    }
    let mut outbound = payload;
    outbound["message"]["direction"] = json!("outbound");
    adapter
        .handle_webhook(
            ChannelRequest::new(
                http::Method::POST,
                url::Url::parse("http://localhost/photon").unwrap(),
            )
            .with_json_body(&outbound),
            Default::default(),
        )
        .await
        .unwrap();
    assert_eq!(seen.lock().len(), 1);
}

#[tokio::test]
async fn spectrum_control_events_do_not_start_conversations() {
    let adapter = create_imessage_adapter(IMessageAdapterConfig {
        webhook_verifier: Some(Arc::new(AlwaysTrustVerifier)),
        credentials: Arc::new(|| Box::pin(async { panic!("control events need no credentials") })),
        base_url: None,
        user_name: None,
    });
    for kind in [
        "addMember",
        "removeMember",
        "leaveSpace",
        "rename",
        "avatar",
        "typing",
        "reaction",
    ] {
        let response=adapter.handle_webhook(ChannelRequest::new(http::Method::POST,url::Url::parse("http://localhost/imessage").unwrap()).with_json_body(&json!({"event":"messages","message":{"direction":"inbound","content":{"type":kind}}})),Default::default()).await.unwrap();
        assert_eq!(response.status, http::StatusCode::OK);
    }
    let response=adapter.handle_webhook(ChannelRequest::new(http::Method::POST,url::Url::parse("http://localhost/imessage").unwrap()).with_json_body(&json!({"event":"messages","space":{"id":"chat~foreign"},"message":{"id":"one","sender":{"id":"sender"},"direction":"inbound","content":{"type":"text","text":"unscoped"}}})),Default::default()).await.unwrap();
    assert_eq!(response.status, http::StatusCode::BAD_REQUEST);
}
