//! HTTP fixtures transcribed from the pinned Linq SDK resources (not a live vendor qualification).
use crate::*;
use adam_chat_adapter::{AdapterPostableMessage, ChatAdapter, FetchMessagesOptions};
use serde_json::{Value, json};
use std::sync::Arc;
use wiremock::matchers::{bearer_token, body_json, method, path, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};
fn credentials() -> LinqCredentials {
    LinqCredentials {
        api_key: "secret".into(),
        signing_secret: None,
    }
}
fn message(id: &str, chat: &str, time: &str) -> Value {
    json!({"id":id,"chat_id":chat,"is_from_me":false,"from_handle":{"id":"sender","handle":"+15550000001"},"created_at":time,"parts":[{"type":"text","value":"quoted message"}]})
}
fn adapter(server: &MockServer) -> Arc<LinqAdapter> {
    create_linq_adapter(LinqAdapterConfig {
        base_url: Some(server.uri()),
        credentials: Some(Arc::new(|| Box::pin(async { Ok(credentials()) }))),
        ..Default::default()
    })
}
#[tokio::test]
async fn first_dm_posts_to_recipient_then_returns_the_real_thread() {
    let server = MockServer::start().await;
    Mock::given(method("POST")).and(path("/v3/messages")).and(bearer_token("secret")).and(body_json(json!({"to":["+15550000001"],"message":{"parts":[{"type":"text","value":"Hello 🦀","text_decorations":[{"range":[0,8],"style":"bold"}]}]}}))).respond_with(ResponseTemplate::new(201).set_body_json(json!({"chat_id":"new-chat","message":{"id":"first"}}))).expect(1).mount(&server).await;
    let adapter = adapter(&server);
    let pending = adapter.open_dm(" +15550000001 ").unwrap();
    assert_eq!(pending, "linq:pending:+15550000001");
    assert!(adapter.is_dm(Some(&pending)));
    assert!(!adapter.streams_with_edits());
    let sent = adapter
        .post_message(&pending, AdapterPostableMessage::markdown(" **Hello 🦀** "))
        .await
        .unwrap();
    assert_eq!(sent.id, "first");
    assert_eq!(sent.thread_id, "linq:new-chat");
}
#[tokio::test]
async fn history_uses_cursor_and_preserves_legacy_scope_with_chronological_order() {
    let server = MockServer::start().await;
    Mock::given(method("GET")).and(path("/v3/chats/chat-one/messages")).and(query_param("cursor","page+2")).and(query_param("limit","20")).respond_with(ResponseTemplate::new(200).set_body_json(json!({"messages":[message("later","chat-one","2026-10-20T13:00:00Z"),message("earlier","chat-one","2026-10-20T12:00:00Z")],"next_cursor":"next-page"}))).expect(1).mount(&server).await;
    let result = adapter(&server)
        .fetch_messages(
            "linq:chat-one:dm",
            FetchMessagesOptions {
                cursor: Some("page+2".into()),
                limit: Some(20),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        result
            .messages
            .iter()
            .map(|m| m.id.as_str())
            .collect::<Vec<_>>(),
        vec!["earlier", "later"]
    );
    assert_eq!(result.messages[0].thread_id, "linq:chat-one:dm");
    assert_eq!(result.next_cursor.as_deref(), Some("next-page"));
}
#[tokio::test]
async fn by_id_lookup_and_mutations_reject_a_foreign_chat_before_effects() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v3/messages/message-one"))
        .respond_with(ResponseTemplate::new(200).set_body_json(message(
            "message-one",
            "foreign",
            "2026-10-20T12:00:00Z",
        )))
        .expect(3)
        .mount(&server)
        .await;
    let adapter = adapter(&server);
    assert!(
        adapter
            .fetch_message("linq:chat-one", "message-one")
            .await
            .is_err()
    );
    assert!(
        adapter
            .edit_message(
                "linq:chat-one",
                "message-one",
                AdapterPostableMessage::markdown("replace")
            )
            .await
            .is_err()
    );
    assert!(
        adapter
            .add_reaction("linq:chat-one", "message-one", "👍")
            .await
            .is_err()
    );
    assert!(
        server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .all(|request| request.method == http::Method::GET)
    );
}
#[tokio::test]
async fn edits_reactions_and_typing_use_pinned_wire_shapes() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v3/messages/message-one"))
        .respond_with(ResponseTemplate::new(200).set_body_json(message(
            "message-one",
            "chat-one",
            "2026-10-20T12:00:00Z",
        )))
        .expect(3)
        .mount(&server)
        .await;
    Mock::given(method("PATCH"))
        .and(path("/v3/messages/message-one"))
        .and(body_json(json!({"text":"new text","part_index":0})))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"id":"message-one","chat_id":"chat-one"})),
        )
        .expect(1)
        .mount(&server)
        .await;
    for operation in ["add", "remove"] {
        Mock::given(method("POST"))
            .and(path("/v3/messages/message-one/reactions"))
            .and(body_json(json!({"operation":operation,"type":"like"})))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&server)
            .await;
    }
    Mock::given(method("POST"))
        .and(path("/v3/chats/chat-one/typing"))
        .respond_with(ResponseTemplate::new(403))
        .expect(1)
        .mount(&server)
        .await;
    let adapter = adapter(&server);
    adapter
        .edit_message(
            "linq:chat-one",
            "message-one",
            AdapterPostableMessage::markdown("**new text**"),
        )
        .await
        .unwrap();
    adapter
        .add_reaction("linq:chat-one", "message-one", "👍")
        .await
        .unwrap();
    adapter
        .remove_reaction("linq:chat-one", "message-one", "👍")
        .await
        .unwrap();
    adapter.start_typing("linq:chat-one", None).await.unwrap();
    adapter
        .start_typing("linq:chat-one:group", None)
        .await
        .unwrap();
}
#[tokio::test]
async fn missing_message_returns_none_and_redirects_do_not_forward_credentials() {
    let server = MockServer::start().await;
    let other = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v3/messages/missing"))
        .respond_with(ResponseTemplate::new(404))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v3/chats/chat-one"))
        .respond_with(
            ResponseTemplate::new(307).insert_header("Location", format!("{}/stolen", other.uri())),
        )
        .mount(&server)
        .await;
    let adapter = adapter(&server);
    assert!(
        adapter
            .fetch_message("linq:chat-one", "missing")
            .await
            .unwrap()
            .is_none()
    );
    assert!(adapter.fetch_thread("linq:chat-one").await.is_err());
    assert!(other.received_requests().await.unwrap().is_empty());
    assert!(!format!("{:?}", credentials()).contains("\"secret\""));
}

#[tokio::test]
async fn malformed_addresses_and_foreign_history_fail_closed() {
    let server = MockServer::start().await;
    let adapter = adapter(&server);
    for thread in [
        "chat-one",
        "linq:",
        "linq:..",
        "linq:chat/foreign",
        "linq:chat:other",
        "linq:pending:+15550000001",
    ] {
        assert!(adapter.fetch_thread(thread).await.is_err());
    }
    assert!(server.received_requests().await.unwrap().is_empty());
    Mock::given(method("GET"))
        .and(path("/v3/chats/chat-one/messages"))
        .respond_with(ResponseTemplate::new(200).set_body_json(
            json!({"messages":[message("foreign","other-chat","2026-10-20T12:00:00Z")]}),
        ))
        .mount(&server)
        .await;
    assert!(
        adapter
            .fetch_messages("linq:chat-one", Default::default())
            .await
            .is_err()
    );
}
