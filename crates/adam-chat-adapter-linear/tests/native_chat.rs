use adam_channel::http::ChannelRequest;
use adam_chat_adapter_linear::*;
use hmac::{Hmac, Mac};
use http::{Method, StatusCode};
use serde_json::{Value, json};
use sha2::Sha256;
use std::{collections::BTreeMap, sync::Arc};
use wiremock::MockServer;
use wiremock::{
    Mock, ResponseTemplate,
    matchers::{body_partial_json, header},
};

fn adapter(server: &MockServer) -> Arc<LinearAdapter> {
    Arc::new(
        LinearAdapter::new(LinearAdapterConfig {
            token: "token".into(),
            webhook_secret: "secret".into(),
            api_url: Some(server.uri()),
            user_name: "bot".into(),
        })
        .unwrap(),
    )
}
fn chat(adapter: Arc<LinearAdapter>) -> Chat {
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
    let signature = format!("{:x}", mac.finalize().into_bytes());
    ChannelRequest::new(Method::POST, "https://receiver.test/hook".parse().unwrap())
        .with_header("linear-signature", &signature)
        .with_body(body)
}
#[expect(
    clippy::disallowed_methods,
    reason = "Signed provider webhook fixtures need current timestamps outside durable workflow execution"
)]
fn payload() -> Value {
    json!({"type":"ignored","webhookTimestamp":std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as u64})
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
    assert!(
        other
            .webhook("receiving", signed(payload()), Default::default())
            .await
            .is_err()
    );
    let weak = first.downgrade();
    drop(first);
    assert!(weak.upgrade().is_none());
    assert!(
        adapter
            .handle_webhook(signed(payload()), Default::default())
            .await
            .unwrap_err()
            .to_string()
            .contains("not been initialized")
    );
    adapter.initialize(other.clone()).await.unwrap();
    assert_eq!(
        other
            .webhook("receiving", signed(payload()), Default::default())
            .await
            .unwrap()
            .status,
        StatusCode::OK
    );
}

#[tokio::test]
async fn signatures_timestamp_and_body_bound_are_checked_before_dispatch() {
    let server = MockServer::start().await;
    let adapter = adapter(&server);
    let chat = chat(adapter);
    for signature in ["", "bad", &"é".repeat(32)] {
        assert_eq!(
            chat.webhook(
                "receiving",
                signed(payload()).with_header("linear-signature", signature),
                Default::default()
            )
            .await
            .unwrap()
            .status,
            StatusCode::UNAUTHORIZED
        );
    }
    let mut stale = payload();
    stale["webhookTimestamp"] = json!(1);
    assert_eq!(
        chat.webhook("receiving", signed(stale), Default::default())
            .await
            .unwrap()
            .status,
        StatusCode::UNAUTHORIZED
    );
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
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn tools_from_another_chat_cannot_be_used_during_a_receiving_webhook() {
    let server = MockServer::start().await;
    Mock::given(body_partial_json(json!({"operationName":"Viewer"})))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"data":{"viewer":{"id":"bot-user"}}})),
        )
        .mount(&server)
        .await;
    let adapter = adapter(&server);
    let first = chat(adapter);
    let unrelated = chat(self::adapter(&server));
    let foreign = ScopedChatTools::new(&unrelated, "receiving", "linear:ours").unwrap();
    first.on_any_new_message(move |_, _| {
        let foreign = foreign.clone();
        async move {
            assert!(
                foreign
                    .post(AdapterPostableMessage::markdown("crossed"))
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("receiving Chat")
            );
            Ok(())
        }
    });
    let mut body = payload();
    body["type"] = json!("Comment");
    body["action"] = json!("create");
    body["data"] = json!({"id":"root","issueId":"ours","body":"hello","user":{"id":"human"}});
    first
        .webhook("receiving", signed(body), Default::default())
        .await
        .unwrap();
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].body_json::<Value>().unwrap()["operationName"],
        "Viewer"
    );
}

#[tokio::test]
async fn concurrent_registered_aliases_keep_scope_and_outbound_credentials_on_the_receiver() {
    let server = MockServer::start().await;
    let mut adapters = BTreeMap::<String, Arc<dyn ChatAdapter>>::new();
    for suffix in ["A", "B"] {
        let token = format!("token-{suffix}");
        let issue = format!("issue-{suffix}");
        Mock::given(header("authorization", &token))
            .and(body_partial_json(json!({"operationName":"Viewer"})))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"data":{"viewer":{"id":format!("bot-{suffix}")}}})),
            )
            .mount(&server)
            .await;
        for (operation, data) in [
            (
                "Comment",
                json!({"comment":{"id":"target","issueId":issue,"parentId":"root"}}),
            ),
            (
                "CommentUpdate",
                json!({"commentUpdate":{"comment":{"id":"target"}}}),
            ),
        ] {
            Mock::given(header("authorization", &token))
                .and(body_partial_json(json!({"operationName":operation})))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data":data})))
                .mount(&server)
                .await;
        }
        let adapter = Arc::new(
            LinearAdapter::new(LinearAdapterConfig {
                token,
                webhook_secret: "secret".into(),
                api_url: Some(server.uri()),
                user_name: "bot".into(),
            })
            .unwrap(),
        );
        adapters.insert(format!("receiver-{suffix}"), adapter.clone());
        if suffix == "B" {
            adapters.insert("linear".into(), adapter);
        }
    }
    let chat = Chat::new(ChatConfig {
        user_name: "bot".into(),
        adapters,
        state: Arc::new(MemoryState::new()),
        concurrency: Concurrency::Concurrent,
    });
    chat.on_any_new_message({
        let weak = chat.downgrade();
        move |thread, _| {
            let weak = weak.clone();
            async move {
                let chat = weak.upgrade().ok_or("expired")?;
                let registration = thread.to_json().adapter_name;
                let wrong = if registration == "receiver-A" {
                    "receiver-B"
                } else {
                    "receiver-A"
                };
                assert!(ScopedChatTools::new(&chat, wrong, &thread.id).is_err());
                ScopedChatTools::new(&chat, &registration, &thread.id)?
                    .edit("target", AdapterPostableMessage::markdown(&registration))
                    .await?;
                Ok(())
            }
        }
    });
    let event = |suffix: &str| {
        let mut body = payload();
        body["type"] = json!("Comment");
        body["action"] = json!("create");
        body["data"] = json!({"id":"root","issueId":format!("issue-{suffix}"),"body":"hello","user":{"id":"human"}});
        signed(body)
    };
    let (a, b) = tokio::join!(
        chat.webhook("receiver-A", event("A"), Default::default()),
        chat.webhook("receiver-B", event("B"), Default::default())
    );
    a.unwrap();
    b.unwrap();
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 6);
    for suffix in ["A", "B"] {
        let token = format!("token-{suffix}");
        let writes: Vec<_> = requests
            .iter()
            .filter(|request| {
                request
                    .headers
                    .get("authorization")
                    .unwrap()
                    .to_str()
                    .unwrap()
                    == token
                    && request.body_json::<Value>().unwrap()["operationName"] == "CommentUpdate"
            })
            .collect();
        assert_eq!(writes.len(), 1);
        assert_eq!(
            writes[0].body_json::<Value>().unwrap()["variables"]["input"]["body"],
            format!("receiver-{suffix}")
        );
    }
}

#[tokio::test]
async fn session_creation_only_dispatches_for_the_current_authenticated_app_user() {
    let server = MockServer::start().await;
    Mock::given(body_partial_json(json!({"operationName":"Viewer"})))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"data":{"viewer":{"id":"bot-user"}}})),
        )
        .expect(1)
        .mount(&server)
        .await;
    let chat = chat(adapter(&server));
    let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    chat.on_new_mention({
        let hits = hits.clone();
        move |thread, message| {
            let hits = hits.clone();
            async move {
                assert_eq!(thread.id, "linear:ours:s:session");
                assert_eq!(message.text, "first prompt");
                hits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(())
            }
        }
    });
    for app_user in ["foreign-bot", "bot-user"] {
        let mut body = payload();
        body["type"] = json!("AgentSessionEvent");
        body["action"] = json!("created");
        body["agentSession"] = json!({"id":"session","issue":{"id":"ours"},"appUserId":app_user,"comment":{"id":"root","body":"first prompt"},"creator":{"id":"human","name":"Ada"}});
        chat.webhook("receiving", signed(body), Default::default())
            .await
            .unwrap();
    }
    assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[tokio::test]
async fn review_self_created_comment_hook_never_reenters_receiving_handlers() {
    let server = MockServer::start().await;
    Mock::given(body_partial_json(json!({"operationName":"CommentCreate"})))
        .respond_with(ResponseTemplate::new(200).set_body_json(
            json!({"data":{"commentCreate":{"comment":{"id":"own","user":{"id":"bot-user"}}}}}),
        ))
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
            "linear:ours",
            AdapterPostableMessage::markdown("@bot own reply"),
        )
        .await
        .unwrap();
    let mut body = payload();
    body["type"] = json!("Comment");
    body["action"] = json!("create");
    body["data"] =
        json!({"id":"own","issueId":"ours","body":"@bot own reply","user":{"id":"bot-user"}});
    chat.webhook("receiving", signed(body), Default::default())
        .await
        .unwrap();
    assert_eq!(
        hits.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "an actual own post must not reenter any handler"
    );
}

#[tokio::test]
async fn review_cold_identity_comes_from_current_credentials_and_other_senders_still_dispatch() {
    let server = MockServer::start().await;
    Mock::given(header("authorization", "token"))
        .and(body_partial_json(json!({"operationName":"Viewer"})))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"data":{"viewer":{"id":"bot-user"}}})),
        )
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
                assert_ne!(message.author.user_id, "bot-user");
                hits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(())
            }
        }
    });
    for user in ["bot-user", "another-bot"] {
        let mut body = payload();
        body["type"] = json!("Comment");
        body["action"] = json!("create");
        body["data"] = json!({"id":format!("comment-{user}"),"issueId":"ours","body":"ordinary","user":{"id":user}});
        chat.webhook("receiving", signed(body), Default::default())
            .await
            .unwrap();
    }
    assert_eq!(adapter.bot_user_id(), Some("bot-user"));
    assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 1);
}
