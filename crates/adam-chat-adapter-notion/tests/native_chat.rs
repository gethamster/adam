use adam_channel::http::ChannelRequest;
use adam_chat_adapter_notion::*;
use hmac::{Hmac, Mac};
use http::{Method, StatusCode};
use serde_json::{Value, json};
use sha2::Sha256;
use std::{collections::BTreeMap, sync::Arc};
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

fn adapter(server: &MockServer) -> Arc<NotionAdapter> {
    Arc::new(
        NotionAdapter::new(NotionAdapterConfig {
            token: "token".into(),
            verification_token: "secret".into(),
            api_url: Some(server.uri()),
            user_name: "bot".into(),
        })
        .unwrap(),
    )
}
fn chat(adapter: Arc<NotionAdapter>) -> Chat {
    Chat::new(ChatConfig {
        user_name: "bot".into(),
        adapters: BTreeMap::from([("receiving".into(), adapter as Arc<dyn ChatAdapter>)]),
        state: Arc::new(MemoryState::new()),
        concurrency: Concurrency::Concurrent,
    })
}
fn signed(body: Value) -> ChannelRequest {
    let body = serde_json::to_vec(&body).unwrap();
    let mut mac = Hmac::<Sha256>::new_from_slice(b"secret").unwrap();
    mac.update(&body);
    let signature = format!("sha256={:x}", mac.finalize().into_bytes());
    ChannelRequest::new(Method::POST, "https://receiver.test/hook".parse().unwrap())
        .with_header("x-notion-signature", &signature)
        .with_body(body)
}

#[tokio::test]
async fn runtime_binding_is_idempotent_cycle_free_and_rejects_other_live_chat() {
    let server = MockServer::start().await;
    let adapter = adapter(&server);
    let first = chat(adapter.clone());
    adapter.initialize(first.clone()).await.unwrap();
    adapter.initialize(first.clone()).await.unwrap();
    let other = chat(adapter.clone());
    assert!(adapter.initialize(other.clone()).await.is_err());
    let weak = first.downgrade();
    drop(first);
    assert!(weak.upgrade().is_none());
    assert!(
        adapter
            .handle_webhook(signed(json!({"type":"ignored"})), Default::default())
            .await
            .unwrap_err()
            .to_string()
            .contains("not been initialized")
    );
    adapter.initialize(other.clone()).await.unwrap();
    assert_eq!(
        other
            .webhook(
                "receiving",
                signed(json!({"type":"ignored"})),
                Default::default()
            )
            .await
            .unwrap()
            .status,
        StatusCode::OK
    );
}

#[tokio::test]
async fn signed_block_comment_resolves_actual_page_and_updates_chat_state_cache() {
    let server = MockServer::start().await;
    let adapter = adapter(&server);
    let chat = chat(adapter.clone());
    Mock::given(method("GET"))
        .and(path("/users/me"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"id":"bot-user"})))
        .mount(&server)
        .await;
    let page = "11111111-1111-1111-1111-111111111111";
    let comment = "33333333-3333-3333-3333-333333333333";
    let block = "44444444-4444-4444-4444-444444444444";
    Mock::given(method("GET")).and(path(format!("/comments/{comment}"))).respond_with(ResponseTemplate::new(200).set_body_json(json!({"id":comment,"parent":{"type":"block_id","block_id":block},"rich_text":[{"text":{"content":"hello"}}]}))).mount(&server).await;
    Mock::given(method("GET"))
        .and(path(format!("/blocks/{block}")))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"parent":{"type":"page_id","page_id":page}})),
        )
        .mount(&server)
        .await;
    chat.on_any_new_message(move |thread, message| async move {
        assert_eq!(thread.id, format!("notion:{page}"));
        assert_eq!(message.text, "hello");
        Ok(())
    });
    chat.webhook("receiving",signed(json!({"id":"event","type":"comment.created","entity":{"id":comment},"data":{"page_id":"untrusted"}})),Default::default()).await.unwrap();
    assert_eq!(adapter.resolve_block_page_id(block).await.unwrap(), page);
    assert_eq!(server.received_requests().await.unwrap().len(), 3);
}

#[tokio::test]
async fn invalid_signatures_methods_oversized_payloads_and_missing_comments_do_not_dispatch() {
    let server = MockServer::start().await;
    let chat = chat(adapter(&server));
    for signature in ["", "bad", &format!("sha256={}", "é".repeat(32))] {
        assert_eq!(
            chat.webhook(
                "receiving",
                signed(json!({})).with_header("x-notion-signature", signature),
                Default::default()
            )
            .await
            .unwrap()
            .status,
            StatusCode::UNAUTHORIZED
        );
    }
    let get = ChannelRequest::new(Method::GET, "https://receiver.test/hook".parse().unwrap());
    assert_eq!(
        chat.webhook("receiving", get, Default::default())
            .await
            .unwrap()
            .status,
        StatusCode::METHOD_NOT_ALLOWED
    );
    let huge = ChannelRequest::new(Method::POST, "https://receiver.test/hook".parse().unwrap())
        .with_body(vec![0; 1024 * 1024 + 1]);
    assert_eq!(
        chat.webhook("receiving", huge, Default::default())
            .await
            .unwrap()
            .status,
        StatusCode::PAYLOAD_TOO_LARGE
    );
    let id = "33333333-3333-3333-3333-333333333333";
    Mock::given(method("GET"))
        .and(path(format!("/comments/{id}")))
        .respond_with(ResponseTemplate::new(404))
        .mount(&server)
        .await;
    chat.webhook(
        "receiving",
        signed(json!({"type":"comment.created","entity":{"id":id}})),
        Default::default(),
    )
    .await
    .unwrap();
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn review_self_created_comment_hook_never_reenters_receiving_handlers() {
    let server = MockServer::start().await;
    let page = "11111111-1111-1111-1111-111111111111";
    let comment = "33333333-3333-3333-3333-333333333333";
    let discussion = "55555555-5555-5555-5555-555555555555";
    let raw = json!({"id":comment,"discussion_id":discussion,"created_by":{"id":"bot-user"},"parent":{"type":"page_id","page_id":page},"rich_text":[{"plain_text":"@bot own reply"}]});
    Mock::given(method("POST"))
        .and(path("/comments"))
        .respond_with(ResponseTemplate::new(200).set_body_json(raw.clone()))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(format!("/comments/{comment}")))
        .respond_with(ResponseTemplate::new(200).set_body_json(raw))
        .mount(&server)
        .await;
    let adapter = adapter(&server);
    let chat = chat(adapter.clone());
    let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    chat.on_any_new_message({
        let hits = hits.clone();
        move |_, _| {
            let hits = hits.clone();
            async move {
                hits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(())
            }
        }
    });
    chat.on_new_mention({
        let hits = hits.clone();
        move |_, _| {
            let hits = hits.clone();
            async move {
                hits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(())
            }
        }
    });
    adapter
        .post_message(
            &format!("notion:{page}"),
            AdapterPostableMessage::markdown("@bot own reply"),
        )
        .await
        .unwrap();
    chat.webhook(
        "receiving",
        signed(json!({"id":"event","type":"comment.created","entity":{"id":comment}})),
        Default::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        hits.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "an actual own post must not reenter any handler"
    );
}

#[tokio::test]
async fn review_cold_identity_comes_from_current_credentials_and_other_bots_still_dispatch() {
    let server = MockServer::start().await;
    let page = "11111111-1111-1111-1111-111111111111";
    Mock::given(method("GET"))
        .and(path("/users/me"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"id":"bot-user"})))
        .expect(1)
        .mount(&server)
        .await;
    let adapter = adapter(&server);
    let chat = chat(adapter.clone());
    let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    chat.on_any_new_message({
        let hits = hits.clone();
        move |_, message| {
            let hits = hits.clone();
            async move {
                assert!(message.author.is_bot.is_true());
                assert!(!message.author.is_me);
                hits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(())
            }
        }
    });
    for (id, user) in [
        ("33333333-3333-3333-3333-333333333333", "bot-user"),
        ("44444444-4444-4444-4444-444444444444", "another-bot"),
    ] {
        Mock::given(method("GET")).and(path(format!("/comments/{id}"))).respond_with(ResponseTemplate::new(200).set_body_json(json!({"id":id,"created_by":{"id":user,"type":"bot"},"parent":{"type":"page_id","page_id":page},"rich_text":[{"plain_text":"ordinary"}]}))).mount(&server).await;
        chat.webhook(
            "receiving",
            signed(
                json!({"id":format!("event-{user}"),"type":"comment.created","entity":{"id":id}}),
            ),
            Default::default(),
        )
        .await
        .unwrap();
    }
    assert_eq!(adapter.bot_user_id(), Some("bot-user"));
    assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 1);
}
