//! Linq reaction fixtures from the pinned adapter's processReactionWebhook contract.
use crate::*;
use adam_channel::http::ChannelRequest;
use adam_chat_adapter::{Chat, ChatAdapter, ChatConfig, Concurrency, MemoryState, ReactionEvent};
use parking_lot::Mutex;
use serde_json::json;
use std::sync::Arc;
#[tokio::test]
async fn added_and_removed_tapbacks_reach_bound_reaction_handlers_without_message_dispatch() {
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
    let seen = Arc::new(Mutex::new(Vec::<ReactionEvent>::new()));
    let captured = seen.clone();
    chat.on_reaction(move |event| {
        captured.lock().push(event);
        async { Ok(()) }
    });
    chat.on_any_new_message(|_, _| async {
        panic!("reactions must not become ordinary message deliveries")
    });
    adapter.initialize(chat).await.unwrap();
    for event_type in ["reaction.added", "reaction.removed"] {
        let response=adapter.handle_webhook(ChannelRequest::new(http::Method::POST,url::Url::parse("http://localhost/linq").unwrap()).with_json_body(&json!({"event_type":event_type,"data":{"chat_id":"chat-one","message_id":"target","reaction_type":"love","is_from_me":false,"from_handle":{"id":"sender","handle":"+15550000001"}}})),Default::default()).await.unwrap();
        assert_eq!(response.status, http::StatusCode::OK);
    }
    let seen = seen.lock();
    assert_eq!(seen.len(), 2);
    assert!(seen[0].added);
    assert!(!seen[1].added);
    assert_eq!(seen[0].emoji, "heart");
    assert_eq!(seen[0].raw_emoji, "love");
    assert_eq!(seen[0].user.user_id, "sender");
    assert_eq!(seen[0].message_id, "target");
    assert_eq!(seen[0].thread.id, "linq:chat-one");
    assert_eq!(seen[0].thread.adapter.name(), "linq");
}

#[test]
fn custom_reactions_require_one_actual_emoji_and_an_attributed_sender() {
    assert!(crate::reactions::parse(&json!({"event_type":"reaction.added","data":{"chat_id":"chat-one","message_id":"target","reaction_type":"love"}})).is_err());

    for glyph in ["approve", "🎉🎉", "", "\n"] {
        let payload = json!({"event_type":"reaction.added","data":{"chat_id":"chat-one","message_id":"target","reaction_type":"custom","custom_emoji":glyph,"from_handle":{"id":"sender"}}});
        assert!(crate::reactions::parse(&payload).is_err(), "{glyph:?}");
    }
    for glyph in ["🎉", "👩🏽‍💻", "🇺🇸"] {
        let payload = json!({"event_type":"reaction.added","data":{"chat_id":"chat-one","message_id":"target","reaction_type":"custom","custom_emoji":glyph,"from_handle":{"id":"sender"}}});
        assert_eq!(
            crate::reactions::parse(&payload)
                .unwrap()
                .unwrap()
                .raw_emoji,
            glyph
        );
    }
}

#[tokio::test]
async fn self_tapbacks_are_acknowledged_without_retriggering_handlers() {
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
    chat.on_reaction(|_| async { panic!("self tapback was redispatched") });
    adapter.initialize(chat).await.unwrap();
    for (from_me, handle_me) in [(true, false), (false, true)] {
        let response=adapter.handle_webhook(ChannelRequest::new(http::Method::POST,url::Url::parse("http://localhost/linq").unwrap()).with_json_body(&json!({"event_type":"reaction.added","data":{"chat_id":"chat-one","message_id":"target","reaction_type":"love","is_from_me":from_me,"from_handle":{"id":"sender","is_me":handle_me}}})),Default::default()).await.unwrap();
        assert_eq!(response.status, http::StatusCode::OK);
    }
}
