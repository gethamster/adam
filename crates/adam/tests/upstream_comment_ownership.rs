//! Public facade -> signed webhook -> actual receiving Chat -> scoped HTTP mutation fence.
#![cfg(all(feature = "channel-linear-chat", feature = "channel-notion"))]
use adam::channel::http::ChannelRequest;
use adam::channels::{linear_chat as linear, notion};
use http::Method;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{body_partial_json, header, method, path},
};

// Independent fixture signing avoids sharing the verifier implementation under test.
fn signature(secret: &str, body: &[u8]) -> String {
    let mut key = [0u8; 64];
    if secret.len() > 64 {
        key[..32].copy_from_slice(&Sha256::digest(secret.as_bytes()));
    } else {
        key[..secret.len()].copy_from_slice(secret.as_bytes());
    }
    let inner_key: Vec<_> = key.iter().map(|byte| byte ^ 0x36).collect();
    let outer_key: Vec<_> = key.iter().map(|byte| byte ^ 0x5c).collect();
    let mut inner = Sha256::new();
    inner.update(inner_key);
    inner.update(body);
    let mut outer = Sha256::new();
    outer.update(outer_key);
    outer.update(inner.finalize());
    format!("{:x}", outer.finalize())
}

#[tokio::test]
#[expect(
    clippy::disallowed_methods,
    reason = "Signed provider webhook fixture needs a current timestamp outside durable workflow execution"
)]
async fn linear_facade_receiving_alias_cannot_mutate_forged_comment_and_streams_own_anchor() {
    let server = MockServer::start().await;
    for (operation, data) in [
        ("Viewer", json!({"viewer":{"id":"bot-user"}})),
        (
            "Comment",
            json!({"comment":{"id":"forged","issueId":"foreign","body":"private"}}),
        ),
        (
            "CommentCreate",
            json!({"commentCreate":{"comment":{"id":"own"}}}),
        ),
        (
            "CommentUpdate",
            json!({"commentUpdate":{"comment":{"id":"own"}}}),
        ),
    ] {
        Mock::given(method("POST"))
            .and(header("authorization", "token-A"))
            .and(body_partial_json(json!({"operationName":operation})))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data":data})))
            .mount(&server)
            .await;
    }
    let adapter = Arc::new(
        linear::LinearAdapter::new(linear::LinearAdapterConfig {
            token: "token-A".into(),
            webhook_secret: "hook-A".into(),
            api_url: Some(server.uri()),
            user_name: "bot".into(),
        })
        .unwrap(),
    );
    let chat = linear::Chat::new(linear::ChatConfig {
        user_name: "bot".into(),
        adapters: BTreeMap::from([(
            "receiving-linear".into(),
            adapter.clone() as Arc<dyn linear::ChatAdapter>,
        )]),
        state: Arc::new(linear::MemoryState::new()),
        concurrency: linear::Concurrency::Concurrent,
    });
    let observed = Arc::new(Mutex::new(Vec::new()));
    chat.on_any_new_message({
        let weak = chat.downgrade();
        let observed = observed.clone();
        move |thread, _| {
            let weak = weak.clone();
            let observed = observed.clone();
            async move {
                let chat = weak.upgrade().ok_or("receiver expired")?;
                assert_eq!(thread.to_json().adapter_name, "receiving-linear");
                let tools = linear::ScopedChatTools::new(&chat, "receiving-linear", &thread.id)?;
                let error = tools
                    .edit(
                        "forged",
                        linear::AdapterPostableMessage::markdown("changed"),
                    )
                    .await
                    .unwrap_err();
                assert!(
                    error
                        .to_string()
                        .contains("Comment does not belong to this thread")
                );
                observed.lock().unwrap().push(thread.to_json());
                thread
                    .post_stream(
                        futures::stream::iter([Ok("hello".into()), Ok(" world".into())]),
                        linear::TextStreamOptions {
                            fallback_placeholder: Some(None),
                            ..Default::default()
                        },
                    )
                    .await?;
                Ok(())
            }
        }
    });
    let body=serde_json::to_vec(&json!({"type":"Comment","action":"create","webhookTimestamp":std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as u64,"data":{"id":"root","issueId":"ours","body":"hello","user":{"id":"human"}}})).unwrap();
    let request = ChannelRequest::new(
        Method::POST,
        "https://receiver.test/linear".parse().unwrap(),
    )
    .with_header("linear-signature", &signature("hook-A", &body))
    .with_body(body);
    assert_eq!(
        chat.webhook("receiving-linear", request, Default::default())
            .await
            .unwrap()
            .status,
        200
    );
    let requests = server.received_requests().await.unwrap();
    let operations: Vec<_> = requests
        .iter()
        .map(|request| {
            request.body_json::<Value>().unwrap()["operationName"]
                .as_str()
                .unwrap()
                .to_string()
        })
        .collect();
    assert_eq!(
        operations,
        ["Viewer", "Comment", "CommentCreate", "CommentUpdate"]
    );
    assert_eq!(observed.lock().unwrap().len(), 1);
    let saved = observed.lock().unwrap()[0].clone();
    let restored = chat
        .restore_thread(&serde_json::from_slice(&serde_json::to_vec(&saved).unwrap()).unwrap())
        .unwrap();
    assert_eq!(restored.to_json().adapter_name, "receiving-linear");
}

#[tokio::test]
async fn notion_facade_ignores_webhook_page_claim_and_validates_actual_comment_parent() {
    let server = MockServer::start().await;
    let page = "11111111-1111-1111-1111-111111111111";
    let foreign = "22222222-2222-2222-2222-222222222222";
    let inbound = "33333333-3333-3333-3333-333333333333";
    let forged = "44444444-4444-4444-4444-444444444444";
    let discussion = "55555555-5555-5555-5555-555555555555";
    Mock::given(method("GET"))
        .and(path("/users/me"))
        .and(header("authorization", "Bearer token-B"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"id":"bot-user"})))
        .mount(&server)
        .await;
    for (comment, owner) in [(inbound, page), (forged, foreign)] {
        Mock::given(method("GET")).and(path(format!("/comments/{comment}"))).and(header("authorization","Bearer token-B")).respond_with(ResponseTemplate::new(200).set_body_json(json!({"id":comment,"discussion_id":discussion,"parent":{"type":"page_id","page_id":owner},"rich_text":[{"plain_text":"hello"}]}))).mount(&server).await;
    }
    let adapter = Arc::new(
        notion::NotionAdapter::new(notion::NotionAdapterConfig {
            token: "token-B".into(),
            verification_token: "hook-B".into(),
            api_url: Some(server.uri()),
            user_name: "bot".into(),
        })
        .unwrap(),
    );
    let chat = notion::Chat::new(notion::ChatConfig {
        user_name: "bot".into(),
        adapters: BTreeMap::from([(
            "receiving-notion".into(),
            adapter as Arc<dyn notion::ChatAdapter>,
        )]),
        state: Arc::new(notion::MemoryState::new()),
        concurrency: notion::Concurrency::Concurrent,
    });
    let hits = Arc::new(Mutex::new(0));
    chat.on_any_new_message({
        let weak = chat.downgrade();
        let hits = hits.clone();
        move |thread, _| {
            let weak = weak.clone();
            let hits = hits.clone();
            async move {
                assert_eq!(thread.id, format!("notion:{page}:{discussion}"));
                let tools = notion::ScopedChatTools::new(
                    &weak.upgrade().ok_or("receiver expired")?,
                    "receiving-notion",
                    &thread.id,
                )?;
                assert!(
                    tools
                        .delete(forged)
                        .await
                        .unwrap_err()
                        .to_string()
                        .contains("Comment does not belong to this thread")
                );
                *hits.lock().unwrap() += 1;
                Ok(())
            }
        }
    });
    let body=serde_json::to_vec(&json!({"id":"event","type":"comment.created","entity":{"id":inbound},"data":{"page_id":foreign}})).unwrap();
    let request = ChannelRequest::new(
        Method::POST,
        "https://receiver.test/notion".parse().unwrap(),
    )
    .with_header(
        "x-notion-signature",
        &format!("sha256={}", signature("hook-B", &body)),
    )
    .with_body(body);
    assert_eq!(
        chat.webhook(
            "receiving-notion",
            request
                .clone()
                .with_header("x-notion-signature", "sha256=invalid"),
            Default::default()
        )
        .await
        .unwrap()
        .status,
        401
    );
    assert_eq!(
        chat.webhook("receiving-notion", request, Default::default())
            .await
            .unwrap()
            .status,
        200
    );
    assert_eq!(*hits.lock().unwrap(), 1);
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 3);
    assert!(requests.iter().all(|request| request.method == "GET"));
}
