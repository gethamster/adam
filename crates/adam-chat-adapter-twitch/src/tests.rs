use crate::*;
use adam_channel::http::ChannelRequest;
use adam_chat_adapter::{AdapterPostableMessage, ChatAdapter, WebhookOptions};
use http::{Method, StatusCode};
use serde_json::json;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{body_json, method, path},
};

fn adapter(server: &MockServer) -> TwitchAdapter {
    TwitchAdapter::new(TwitchAdapterConfig {
        client_id: "client-test".into(),
        client_secret: "secret-test".into(),
        webhook_secret: "event-secret-test".into(),
        bot_user_id: "7".into(),
        user_name: "helper".into(),
        api_url: Some(server.uri() + "/helix"),
        auth_url: Some(server.uri() + "/oauth2"),
        user_access_token: Some("user-test".into()),
        refresh_token: None,
        encryption_key: Some([7; 32]),
    })
    .unwrap()
}

#[tokio::test]
async fn helix_user_lookup_preserves_provider_identity_and_empty_results() {
    use wiremock::matchers::query_param;
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/oauth2/token"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"access_token":"app-test","expires_in":3600})),
        )
        .expect(1)
        .mount(&server)
        .await;
    for (id, data) in [
        (
            "42",
            json!([{"id":"42","login":"alice","display_name":"Alice","profile_image_url":"https://example.com/alice.png"}]),
        ),
        (
            "43",
            json!([{"id":"43","login":"bob","display_name":"","profile_image_url":""}]),
        ),
        ("0", json!([])),
        (
            "44",
            json!([{"id":"foreign","login":"private","display_name":"Private"}]),
        ),
    ] {
        Mock::given(method("GET"))
            .and(path("/helix/users"))
            .and(query_param("id", id))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data":data})))
            .mount(&server)
            .await;
    }
    let adapter = adapter(&server);
    let alice = adapter.get_user("42").await.unwrap().unwrap();
    assert_eq!(alice.user_id, "42");
    assert_eq!(alice.user_name, "alice");
    assert_eq!(alice.full_name, "Alice");
    assert_eq!(
        alice.avatar_url.as_deref(),
        Some("https://example.com/alice.png")
    );
    assert!(!alice.is_bot);
    assert_eq!(alice.email, None);
    assert_eq!(
        serde_json::to_value(&alice).unwrap(),
        json!({
            "userId":"42", "userName":"alice", "fullName":"Alice", "isBot":false,
            "avatarUrl":"https://example.com/alice.png"
        })
    );
    let bob = adapter.get_user("43").await.unwrap().unwrap();
    assert_eq!(bob.full_name, "bob");
    assert_eq!(bob.avatar_url, None);
    assert!(adapter.get_user("0").await.unwrap().is_none());
    let error = adapter.get_user("44").await.unwrap_err().to_string();
    assert!(!error.contains("foreign") && !error.contains("private"));
    for id in ["", "42&login=private", "../users", "42\n"] {
        assert!(adapter.get_user(id).await.is_err());
    }
    assert_eq!(server.received_requests().await.unwrap().len(), 5);
}

fn signed(kind: &str, mut body: serde_json::Value) -> ChannelRequest {
    use hmac::{Hmac, Mac};
    let timestamp = chrono::Utc::now().to_rfc3339();
    if kind == "notification"
        && body["subscription"].is_object()
        && body["subscription"]["condition"].is_null()
    {
        body["subscription"]["condition"] = json!({"user_id":"7"});
        if body["subscription"]["type"] == "channel.chat.message" {
            body["subscription"]["condition"]["broadcaster_user_id"] =
                body["event"]["broadcaster_user_id"].clone();
        }
    }
    let id = format!("test-{}", uuid::Uuid::new_v4());
    let body = serde_json::to_vec(&body).unwrap();
    let mut mac = Hmac::<sha2::Sha256>::new_from_slice(b"event-secret-test").unwrap();
    mac.update(id.as_bytes());
    mac.update(timestamp.as_bytes());
    mac.update(&body);
    let signature = mac
        .finalize()
        .into_bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    ChannelRequest::new(
        Method::POST,
        url::Url::parse("http://localhost/twitch").unwrap(),
    )
    .with_header("twitch-eventsub-message-id", &id)
    .with_header("twitch-eventsub-message-timestamp", &timestamp)
    .with_header("twitch-eventsub-message-type", kind)
    .with_header(
        "twitch-eventsub-message-signature",
        &format!("sha256={signature}"),
    )
    .with_body(body)
}

#[tokio::test]
async fn eventsub_challenge_requires_a_fresh_body_bound_signature() {
    let server = MockServer::start().await;
    let adapter = adapter(&server);
    let request = signed(
        "webhook_callback_verification",
        json!({"challenge":"verified"}),
    );
    let result = adapter
        .handle_webhook(request.clone(), WebhookOptions::default())
        .await
        .unwrap();
    assert_eq!(result.status, StatusCode::OK);
    assert_eq!(result.body_bytes(), "verified");
    assert_eq!(
        adapter
            .handle_webhook(
                request.with_body(b"{\"challenge\":\"changed\"}".to_vec()),
                WebhookOptions::default()
            )
            .await
            .unwrap()
            .status,
        StatusCode::FORBIDDEN
    );
    assert!(!verify_eventsub_at(
        &signed("notification", json!({})),
        "event-secret-test",
        chrono::Utc::now().timestamp() + 601
    ));
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn chat_sends_plain_single_line_content_and_checks_delivery_not_just_http_status() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/oauth2/token"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"access_token":"app-test","expires_in":3600})),
        )
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST")).and(path("/helix/chat/messages"))
        .and(body_json(json!({"broadcaster_id":"42","sender_id":"7","message":"Hello world. Docs (https://example.com)"})))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data":[{"message_id":"chat-1","is_sent":true}]}))).expect(1).mount(&server).await;
    let adapter = adapter(&server);
    assert_eq!(
        adapter
            .post_message(
                "twitch:42",
                AdapterPostableMessage::markdown("**Hello**\nworld. [Docs](https://example.com)")
            )
            .await
            .unwrap()
            .id,
        "chat-1"
    );
    Mock::given(method("POST"))
        .and(path("/helix/chat/messages"))
        .and(body_json(
            json!({"broadcaster_id":"42","sender_id":"7","message":"dropped"}),
        ))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(
                json!({"data":[{"is_sent":false,"drop_reason":{"code":"blocked"}}]}),
            ),
        )
        .mount(&server)
        .await;
    assert!(
        adapter
            .post_message("twitch:42", AdapterPostableMessage::markdown("dropped"))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn blank_delete_and_invalid_threads_never_reach_the_provider() {
    let server = MockServer::start().await;
    let adapter = adapter(&server);
    assert!(adapter.delete_message("twitch:42", "").await.is_err());
    assert!(
        adapter
            .delete_message("twitch:whisper:42", "id")
            .await
            .is_err()
    );
    assert!(
        adapter
            .post_message("twitch:../42", AdapterPostableMessage::markdown("bad"))
            .await
            .is_err()
    );
    assert!(server.received_requests().await.unwrap().is_empty());
}

fn chat(
    adapter: std::sync::Arc<TwitchAdapter>,
    state: std::sync::Arc<adam_chat_adapter::MemoryState>,
) -> adam_chat_adapter::Chat {
    adam_chat_adapter::Chat::new(adam_chat_adapter::ChatConfig {
        user_name: "helper".into(),
        adapters: [("twitch".into(), adapter as std::sync::Arc<dyn ChatAdapter>)].into(),
        state,
        concurrency: adam_chat_adapter::Concurrency::Sequential,
    })
}

#[tokio::test]
async fn cold_start_reuses_encrypted_app_token_and_does_not_store_credentials_in_cleartext() {
    use adam_chat_adapter::StateAdapter;
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/oauth2/token"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"access_token":"app-test","expires_in":3600})),
        )
        .expect(1)
        .mount(&server)
        .await;
    let state = std::sync::Arc::new(adam_chat_adapter::MemoryState::new());
    let first = std::sync::Arc::new(adapter(&server));
    first
        .initialize(chat(first.clone(), state.clone()))
        .await
        .unwrap();
    assert_eq!(first.token(false, None).await.unwrap(), "app-test");
    let key = first.token_key(false);
    let stored = state.get(&key).await.unwrap().unwrap();
    assert!(stored["encrypted"].as_str().is_some());
    assert!(!stored.to_string().contains("app-test"));
    let second = std::sync::Arc::new(adapter(&server));
    second
        .initialize(chat(second.clone(), state))
        .await
        .unwrap();
    assert_eq!(second.token(false, None).await.unwrap(), "app-test");
}

#[tokio::test]
async fn expired_bound_user_token_refreshes_with_the_persisted_rotated_refresh_token() {
    use adam_chat_adapter::StateAdapter;
    use sha2::{Digest, Sha256};
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/oauth2/token"))
        .and(wiremock::matchers::body_string_contains(
            "refresh_token=rotated-test",
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(
            json!({"access_token":"fresh-test","expires_in":3600,"refresh_token":"next-test"}),
        ))
        .expect(1)
        .mount(&server)
        .await;
    let state = std::sync::Arc::new(adam_chat_adapter::MemoryState::new());
    let mut adapter = adapter(&server);
    adapter.config.encryption_key = None;
    adapter.config.refresh_token = Some("initial-test".into());
    let adapter = std::sync::Arc::new(adapter);
    adapter
        .initialize(chat(adapter.clone(), state.clone()))
        .await
        .unwrap();
    state
        .set(
            &adapter.token_key(true),
            json!({"access_token":"expired-test","expires_at":1,"refresh_token":"rotated-test","seed":format!("{:x}",Sha256::digest(b"initial-test"))}),
        )
        .await
        .unwrap();
    assert_eq!(adapter.token(true, None).await.unwrap(), "fresh-test");
    assert_eq!(
        state.get(&adapter.token_key(true)).await.unwrap().unwrap()["refresh_token"],
        "next-test"
    );
}

#[tokio::test]
async fn signed_mentions_dispatch_but_display_name_text_and_foreign_whispers_do_not() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let server = MockServer::start().await;
    let adapter = Arc::new(adapter(&server));
    let chat = chat(
        adapter.clone(),
        Arc::new(adam_chat_adapter::MemoryState::new()),
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let recorded = calls.clone();
    chat.on_new_mention(move |_, message| {
        let recorded = recorded.clone();
        async move {
            assert_eq!(message.thread_id, "twitch:42");
            recorded.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    });
    adapter.initialize(chat).await.unwrap();
    let mut event = json!({"subscription":{"type":"channel.chat.message"},"event":{"broadcaster_user_id":"42","chatter_user_id":"8","chatter_user_login":"alice","message_id":"one","message":{"text":"helper hi","fragments":[]}}});
    assert_eq!(
        adapter
            .handle_webhook(
                signed("notification", event.clone()),
                WebhookOptions::default()
            )
            .await
            .unwrap()
            .status,
        StatusCode::OK
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    event["event"]["message"]["fragments"] = json!([{"type":"mention","mention":{"user_id":"7"}}]);
    assert_eq!(
        adapter
            .handle_webhook(signed("notification", event), WebhookOptions::default())
            .await
            .unwrap()
            .status,
        StatusCode::OK
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let foreign = json!({"subscription":{"type":"user.whisper.message"},"event":{"from_user_id":"8","to_user_id":"99","whisper_id":"two","whisper":{"text":"helper hi"}}});
    assert_eq!(
        adapter
            .handle_webhook(signed("notification", foreign), WebhookOptions::default())
            .await
            .unwrap()
            .status,
        StatusCode::OK
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn stream_failure_never_publishes_a_partial_message_and_whispers_use_user_auth() {
    use futures::{StreamExt, stream};
    let server = MockServer::start().await;
    let adapter = adapter(&server);
    assert!(
        adapter
            .stream_message(
                "twitch:42",
                stream::iter([Ok("partial".into()), Err(TwitchError::Transport)]).boxed()
            )
            .await
            .is_err()
    );
    assert!(server.received_requests().await.unwrap().is_empty());
    Mock::given(method("POST"))
        .and(path("/helix/whispers"))
        .and(wiremock::matchers::header(
            "authorization",
            "Bearer user-test",
        ))
        .and(wiremock::matchers::query_param("from_user_id", "7"))
        .and(wiremock::matchers::query_param("to_user_id", "8"))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&server)
        .await;
    let sent = adapter
        .post_message(
            "twitch:whisper:8",
            AdapterPostableMessage::markdown("secret"),
        )
        .await
        .unwrap();
    assert!(sent.id.starts_with("twitch-local:"));
    assert!(sent.raw["providerMessageId"].is_null());
}

#[tokio::test]
async fn concurrent_replays_and_foreign_subscription_scopes_never_repeat_effects() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let server = MockServer::start().await;
    let adapter = Arc::new(adapter(&server));
    let chat = chat(
        adapter.clone(),
        Arc::new(adam_chat_adapter::MemoryState::new()),
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let recorded = calls.clone();
    chat.on_any_new_message(move |_, _| {
        let recorded = recorded.clone();
        async move {
            recorded.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    });
    adapter.initialize(chat).await.unwrap();
    let event = json!({"subscription":{"type":"channel.chat.message","condition":{"user_id":"7","broadcaster_user_id":"42"}},"event":{"broadcaster_user_id":"42","chatter_user_id":"8","message_id":"one","message":{"text":"hello","fragments":[]}}});
    let request = signed("notification", event.clone());
    let (first, second) = tokio::join!(
        adapter.handle_webhook(request.clone(), Default::default()),
        adapter.handle_webhook(request.clone(), Default::default())
    );
    assert!(first.is_ok() && second.is_ok());
    adapter
        .handle_webhook(request, Default::default())
        .await
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    for (user, broadcaster) in [("99", "42"), ("7", "99")] {
        let mut foreign = event.clone();
        foreign["subscription"]["condition"] =
            json!({"user_id":user,"broadcaster_user_id":broadcaster});
        adapter
            .handle_webhook(signed("notification", foreign), Default::default())
            .await
            .unwrap();
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn failed_delivery_requires_explicit_reconciliation_before_retry() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let server = MockServer::start().await;
    let adapter = Arc::new(adapter(&server));
    let chat = chat(
        adapter.clone(),
        Arc::new(adam_chat_adapter::MemoryState::new()),
    );
    let attempts = Arc::new(AtomicUsize::new(0));
    let recorded = attempts.clone();
    chat.on_any_new_message(move |_, _| {
        let recorded = recorded.clone();
        async move {
            if recorded.fetch_add(1, Ordering::SeqCst) == 0 {
                return Err("failed before effects".into());
            }
            Ok(())
        }
    });
    adapter.initialize(chat).await.unwrap();
    let request = signed(
        "notification",
        json!({"subscription":{"type":"channel.chat.message"},"event":{"broadcaster_user_id":"42","chatter_user_id":"8","message_id":"one","message":{"text":"hello"}}}),
    );
    assert!(
        adapter
            .handle_webhook(request.clone(), Default::default())
            .await
            .is_err()
    );
    assert_eq!(
        adapter
            .handle_webhook(request.clone(), Default::default())
            .await
            .unwrap()
            .status,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    adapter
        .reconcile_delivery(request.header("twitch-eventsub-message-id").unwrap(), false)
        .await
        .unwrap();
    assert_eq!(
        adapter
            .handle_webhook(request.clone(), Default::default())
            .await
            .unwrap()
            .status,
        StatusCode::OK
    );
    assert_eq!(
        adapter
            .handle_webhook(request, Default::default())
            .await
            .unwrap()
            .status,
        StatusCode::OK
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn signed_text_mentions_fall_back_and_shared_chat_copies_do_not_dispatch() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let server = MockServer::start().await;
    let adapter = Arc::new(adapter(&server));
    let chat = chat(
        adapter.clone(),
        Arc::new(adam_chat_adapter::MemoryState::new()),
    );
    let mentions = Arc::new(AtomicUsize::new(0));
    let observed = mentions.clone();
    chat.on_new_mention(move |_, _| {
        let observed = observed.clone();
        async move {
            observed.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    });
    adapter.initialize(chat).await.unwrap();
    let base = json!({"subscription":{"type":"channel.chat.message"},"event":{
        "broadcaster_user_id":"42","chatter_user_id":"8","chatter_user_login":"alice",
        "message_id":"one","message":{"text":"@helper why?","fragments":[]}
    }});
    let mut foreign_copy = base.clone();
    foreign_copy["event"]["source_broadcaster_user_id"] = json!("99");
    assert_eq!(
        adapter
            .handle_webhook(signed("notification", foreign_copy), Default::default())
            .await
            .unwrap()
            .status,
        StatusCode::OK
    );
    assert_eq!(mentions.load(Ordering::SeqCst), 0);
    let mut original = base.clone();
    original["event"]["source_broadcaster_user_id"] = json!("42");
    adapter
        .handle_webhook(signed("notification", original), Default::default())
        .await
        .unwrap();
    assert_eq!(mentions.load(Ordering::SeqCst), 1);
    adapter
        .handle_webhook(signed("notification", base), Default::default())
        .await
        .unwrap();
    assert_eq!(mentions.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn parsed_authors_whisper_peers_and_reply_parents_preserve_provider_context() {
    use adam_chat_adapter::IsBot;
    let server = MockServer::start().await;
    let adapter = adapter(&server);
    let raw = json!({"kind":"chat","receivedAt":"2026-10-20T22:00:00Z","event":{
        "broadcaster_user_id":"42","broadcaster_user_login":"channel","broadcaster_user_name":"Channel",
        "chatter_user_id":"8","chatter_user_login":"","chatter_user_name":"",
        "message_id":"child","message":{"text":"why?","fragments":[]},
        "reply":{"parent_message_id":"parent","parent_message_body":"Celeste is a great pick",
            "parent_user_id":"7","parent_user_login":"provider-old-name","parent_user_name":""}
    }});
    let message = adapter.parse_message(&raw).unwrap();
    assert_eq!(message.author.user_name, "8");
    assert_eq!(message.author.full_name, "8");
    assert_eq!(message.author.is_bot, IsBot::Known(false));
    assert_eq!(message.is_mention, Some(true));
    let parent = message.reply_to.as_deref().expect("source replyTo");
    assert_eq!(parent.thread_id, "twitch:42");
    assert_eq!(parent.id, "parent");
    assert_eq!(parent.text, "Celeste is a great pick");
    assert!(parent.author.is_me);
    assert_eq!(parent.author.user_name, "helper");
    assert_eq!(parent.author.full_name, "helper");
    assert_eq!(parent.author.is_bot, IsBot::Known(true));
    assert_eq!(
        parent.metadata.date_sent,
        message.metadata.date_sent - chrono::Duration::milliseconds(1)
    );
    assert!(parent.reply_to.is_none());
    assert_eq!(parent.raw["event"]["message_id"], "parent");
    assert_eq!(parent.raw["event"]["chatter_user_id"], "7");
    assert_eq!(parent.raw["event"]["message"]["text"], parent.text);
    assert!(parent.raw["event"]["reply"].is_null());
    let encoded = message.to_json();
    assert_eq!(encoded["replyTo"]["id"], "parent");
    assert_eq!(
        adam_chat_adapter::Message::from_json(encoded).unwrap(),
        message
    );
    let self_whisper = adapter
        .parse_message(&json!({"kind":"whisper","event":{
            "from_user_id":"7","from_user_login":"old-name","from_user_name":"Helper",
            "to_user_id":"8","whisper_id":"whisper","whisper":{"text":"hello"}
        }}))
        .unwrap();
    assert_eq!(self_whisper.thread_id, "twitch:whisper:8");
    assert_eq!(self_whisper.author.user_name, "helper");
    assert!(self_whisper.author.is_bot.is_true());
    assert_eq!(self_whisper.is_mention, None);
    assert!(self_whisper.to_json().get("replyTo").is_none());
}

#[tokio::test]
async fn reply_metadata_rejects_invalid_parent_identity_without_recursive_reconstruction() {
    let server = MockServer::start().await;
    let adapter = adapter(&server);
    let base = json!({"kind":"chat","event":{
        "broadcaster_user_id":"42","chatter_user_id":"8","message_id":"child",
        "message":{"text":"why?"},"reply":{
            "parent_user_id":"7","parent_message_id":"parent","parent_message_body":"hello",
            "reply":{"parent_message_id":"forged-deep-parent"}
        }
    }});
    assert!(
        adapter
            .parse_message(&base)
            .unwrap()
            .reply_to
            .unwrap()
            .reply_to
            .is_none()
    );
    for (field, value) in [
        ("parent_user_id", "../private".to_string()),
        ("parent_message_id", String::new()),
        ("parent_message_id", "x".repeat(513)),
        ("parent_message_id", "one\ntwo".to_string()),
    ] {
        let mut invalid = base.clone();
        invalid["event"]["reply"][field] = json!(value);
        assert!(adapter.parse_message(&invalid).is_err());
    }
    let mut no_reply = base.clone();
    no_reply["event"]["reply"] = serde_json::Value::Null;
    assert!(adapter.parse_message(&no_reply).unwrap().reply_to.is_none());
    assert!(
        adapter
            .parse_message(&json!({"kind":"unsupported","event":base["event"]}))
            .is_err()
    );
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn signed_shared_chat_copy_is_suppressed_independently_of_mention_routing() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let server = MockServer::start().await;
    let adapter = Arc::new(adapter(&server));
    let chat = chat(
        adapter.clone(),
        Arc::new(adam_chat_adapter::MemoryState::new()),
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    chat.on_any_new_message(move |_, _| {
        let observed = observed.clone();
        async move {
            observed.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    });
    adapter.initialize(chat).await.unwrap();
    let base = json!({"subscription":{"type":"channel.chat.message"},"event":{
        "broadcaster_user_id":"42","chatter_user_id":"8","message_id":"copy-in-this-channel",
        "source_broadcaster_user_id":"99","source_message_id":"original-id",
        "message":{"text":"hello","fragments":[]}
    }});
    assert_eq!(
        adapter
            .handle_webhook(signed("notification", base.clone()), Default::default())
            .await
            .unwrap()
            .status,
        StatusCode::OK
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let mut original = base;
    original["event"]["source_broadcaster_user_id"] = json!("42");
    adapter
        .handle_webhook(signed("notification", original), Default::default())
        .await
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn signed_unknown_eventsub_kinds_are_acknowledged_without_dispatch_or_http() {
    let server = MockServer::start().await;
    let adapter = adapter(&server);
    let request = signed(
        "future-message-kind",
        json!({"event":{"private":"ignored"}}),
    );
    assert_eq!(
        adapter
            .handle_webhook(request.clone(), Default::default())
            .await
            .unwrap()
            .status,
        StatusCode::OK
    );
    assert_eq!(
        adapter
            .handle_webhook(request.with_body(b"changed".to_vec()), Default::default())
            .await
            .unwrap()
            .status,
        StatusCode::FORBIDDEN
    );
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn upstream_twitch_rendering_reaches_the_actual_helix_message_body() {
    use adam_chat_adapter::{Button, Card, CardChild};
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/oauth2/token"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"access_token":"app-test","expires_in":3600})),
        )
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/helix/chat/messages"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"data":[{"message_id":"rendered","is_sent":true}]})),
        )
        .expect(3)
        .mount(&server)
        .await;
    let prefix = "x".repeat(499);
    let cases = vec![
        (
            AdapterPostableMessage::Card(Card {
                children: vec![
                    CardChild::Text {
                        content: "Inside".into(),
                    },
                    CardChild::Actions {
                        children: vec![CardChild::Button {
                            button: Button {
                                id: "a".into(),
                                label: "A".into(),
                                style: None,
                                value: None,
                            },
                        }],
                    },
                ],
            }),
            "Inside".to_string(),
        ),
        (
            AdapterPostableMessage::markdown(format!("{prefix}{{{{emoji:fire}}}}")),
            format!("{prefix}🔥"),
        ),
        (
            AdapterPostableMessage::markdown(
                "| Game | Votes |\n| --- | --- |\n| Celeste | 42 |\n| Hades | 17 |",
            ),
            "Game: Celeste, Votes: 42 · Game: Hades, Votes: 17".to_string(),
        ),
    ];
    let adapter = adapter(&server);
    for (message, _) in &cases {
        assert_eq!(
            adapter
                .post_message("twitch:42", message.clone())
                .await
                .unwrap()
                .id,
            "rendered"
        );
    }
    let requests = server.received_requests().await.unwrap();
    let messages: Vec<_> = requests
        .iter()
        .filter(|request| request.url.path() == "/helix/chat/messages")
        .collect();
    assert_eq!(messages.len(), cases.len());
    for (request, (_, expected)) in messages.iter().zip(&cases) {
        assert_eq!(
            request.body_json::<serde_json::Value>().unwrap(),
            json!({
                "broadcaster_id":"42", "sender_id":"7", "message":expected,
            })
        );
    }
}
