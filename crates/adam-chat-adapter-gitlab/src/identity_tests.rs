//! Public adapter regressions derived from Chat #1006's identity recovery contract.
use crate::*;
use adam_channel::http::ChannelRequest;
use adam_chat_adapter::{
    AdapterPostableMessage, Chat, ChatAdapter, ChatConfig, Concurrency, MemoryState,
};
use http::{Method, StatusCode};
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

struct Harness {
    adapter: Arc<GitLabAdapter>,
    chat: Chat,
    messages: Arc<AtomicUsize>,
    reactions: Arc<AtomicUsize>,
}

fn harness(server: &MockServer, username: Option<&str>, id: Option<u64>) -> Harness {
    let adapter = Arc::new(
        GitLabAdapter::new(GitLabAdapterConfig {
            token: "synthetic-identity-token".into(),
            user_name: username.map(str::to_string),
            bot_user_id: id,
            api_url: Some(server.uri() + "/api/v4"),
            verification: GitLabWebhookVerification::Secret("synthetic-hook-secret".into()),
        })
        .unwrap(),
    );
    // Chat's display name must not become a fallback identity for this adapter.
    let chat = Chat::new(ChatConfig {
        user_name: "chat-display-name".into(),
        adapters: [("gitlab".into(), adapter.clone() as Arc<dyn ChatAdapter>)].into(),
        state: Arc::new(MemoryState::new()),
        concurrency: Concurrency::Sequential,
    });
    let messages = Arc::new(AtomicUsize::new(0));
    let received = messages.clone();
    chat.on_any_new_message(move |_, _| {
        received.fetch_add(1, Ordering::SeqCst);
        async { Ok(()) }
    });
    let reactions = Arc::new(AtomicUsize::new(0));
    let received = reactions.clone();
    chat.on_reaction(move |_| {
        received.fetch_add(1, Ordering::SeqCst);
        async { Ok(()) }
    });
    Harness {
        adapter,
        chat,
        messages,
        reactions,
    }
}

fn user(id: u64, name: &str) -> Value {
    json!({"id": id, "username": name, "name": name})
}

fn note(author: Value) -> Value {
    json!({"object_kind":"note","project_id":42,"project":{"id":42},"issue":{"iid":3},
        "user":author,"object_attributes":{"action":"create","noteable_type":"Issue",
        "id":9,"discussion_id":"abc123","note":"ordinary message","created_at":"2026-10-20T12:00:00Z"}})
}

fn emoji(author: Value) -> Value {
    json!({"object_kind":"emoji","event_type":"award","project_id":42,"project":{"id":42},
        "user":author,"issue":{"iid":3,"confidential":false},
        "object_attributes":{"awardable_type":"Note","name":"thumbsup"},
        "note":{"id":9,"noteable_type":"Issue","discussion_id":"abc123","internal":false}})
}

fn request(event: &str, body: Value) -> ChannelRequest {
    ChannelRequest::new(
        Method::POST,
        url::Url::parse("http://localhost/gitlab").unwrap(),
    )
    .with_header("x-gitlab-event", event)
    .with_header("x-gitlab-token", "synthetic-hook-secret")
    .with_json_body(&body)
}

async fn deliver(h: &Harness, event: &str, body: Value) {
    let response = h
        .adapter
        .handle_webhook(request(event, body), Default::default())
        .await
        .expect("valid identity recovery must not fail webhook delivery");
    assert_eq!(response.status, StatusCode::OK);
}

async fn unavailable(server: &MockServer) {
    Mock::given(method("GET"))
        .and(path("/api/v4/user"))
        .respond_with(ResponseTemplate::new(503))
        .mount(server)
        .await;
}

async fn public_parent(server: &MockServer) {
    Mock::given(method("GET"))
        .and(path("/api/v4/projects/42/issues/3"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id":30,"iid":3,"title":"public","confidential":false
        })))
        .mount(server)
        .await;
}

#[tokio::test]
async fn identity_unknown_initialization_is_best_effort_and_both_hook_types_drop_safely() {
    let server = MockServer::start().await;
    unavailable(&server).await;
    let h = harness(&server, None, None);
    h.adapter
        .initialize(h.chat.clone())
        .await
        .expect("identity discovery is best effort");
    deliver(&h, "Note Hook", note(user(8, "chat-display-name"))).await;
    deliver(&h, "Emoji Hook", emoji(user(8, "alice"))).await;
    assert_eq!(h.messages.load(Ordering::SeqCst), 0);
    assert_eq!(h.reactions.load(Ordering::SeqCst), 0);
    let calls = server.received_requests().await.unwrap();
    assert_eq!(
        calls.len(),
        1,
        "unknown identity must not fetch parent data or retry within cooldown"
    );
    assert_eq!(calls[0].url.path(), "/api/v4/user");
    assert_eq!(h.adapter.bot_user_id(), None);
    assert_eq!(h.adapter.user_name(), "gitlab-bot");
}

#[tokio::test]
#[expect(
    clippy::disallowed_methods,
    reason = "Real loopback HTTP timeout regression, not a durable workflow body"
)]
async fn identity_lookup_has_its_own_five_second_timeout() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/v4/user"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(user(7, "helper"))
                .set_delay(Duration::from_secs(10)),
        )
        .mount(&server)
        .await;
    let h = harness(&server, None, None);
    let result =
        tokio::time::timeout(Duration::from_secs(7), h.adapter.initialize(h.chat.clone())).await;
    assert!(
        matches!(result, Ok(Ok(()))),
        "discovery must stop before the general thirty-second HTTP timeout"
    );
    assert_eq!(h.adapter.bot_user_id(), None);
    assert_eq!(h.messages.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn identity_explicit_username_fallback_is_shared_by_note_emoji_and_fetched_author() {
    let server = MockServer::start().await;
    unavailable(&server).await;
    public_parent(&server).await;
    Mock::given(method("GET"))
        .and(path("/api/v4/projects/42/issues/3/notes/9"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"id":9,"body":"self",
            "created_at":"2026-10-20T12:00:00Z","author":user(12345,"Project_42_Bot_ABC123")})),
        )
        .mount(&server)
        .await;
    let h = harness(&server, Some("project_42_bot_abc123"), None);
    h.adapter.initialize(h.chat.clone()).await.unwrap();
    for (event, body) in [
        ("Note Hook", note(user(12345, "Project_42_Bot_ABC123"))),
        ("Emoji Hook", emoji(user(12345, "PROJECT_42_BOT_ABC123"))),
    ] {
        deliver(&h, event, body).await;
    }
    assert_eq!(h.messages.load(Ordering::SeqCst), 0);
    assert_eq!(h.reactions.load(Ordering::SeqCst), 0);
    assert_eq!(
        server.received_requests().await.unwrap().len(),
        1,
        "self events must stop before parent lookup"
    );
    let fetched = h
        .adapter
        .fetch_message("gitlab:42:issue:3:abc123", "9")
        .await
        .unwrap()
        .unwrap();
    assert!(fetched.author.is_me);
    deliver(&h, "Note Hook", note(user(8, "alice"))).await;
    deliver(&h, "Emoji Hook", emoji(user(8, "alice"))).await;
    assert_eq!(h.messages.load(Ordering::SeqCst), 1);
    assert_eq!(h.reactions.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn identity_numeric_id_wins_over_username_and_explicit_configuration_skips_lookup() {
    let server = MockServer::start().await;
    let h = harness(&server, Some("helper"), Some(7));
    h.adapter.initialize(h.chat.clone()).await.unwrap();
    deliver(&h, "Note Hook", note(user(7, "renamed-bot"))).await;
    deliver(&h, "Note Hook", note(user(8, "helper"))).await;
    assert_eq!(h.messages.load(Ordering::SeqCst), 1);
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
#[expect(
    clippy::disallowed_methods,
    reason = "Public elapsed-time cooldown regression, not a durable workflow body"
)]
async fn identity_failed_discovery_retries_after_cooldown_and_concurrent_hooks_share_lookup() {
    let server = MockServer::start().await;
    unavailable(&server).await;
    let h = harness(&server, None, None);
    h.adapter.initialize(h.chat.clone()).await.unwrap();
    server.reset().await;
    Mock::given(method("GET"))
        .and(path("/api/v4/user"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(user(7, "helper"))
                .set_delay(Duration::from_millis(100)),
        )
        .mount(&server)
        .await;
    deliver(&h, "Note Hook", note(user(8, "alice"))).await;
    assert_eq!(h.messages.load(Ordering::SeqCst), 0);
    assert!(
        server.received_requests().await.unwrap().is_empty(),
        "cooldown suppresses retry"
    );
    // This is deliberately the public elapsed-time boundary, not a private clock seam.
    tokio::time::sleep(Duration::from_secs(31)).await;
    futures::join!(
        deliver(&h, "Note Hook", note(user(8, "alice"))),
        deliver(&h, "Note Hook", note(user(9, "bob")))
    );
    let calls = server.received_requests().await.unwrap();
    assert_eq!(
        calls.len(),
        1,
        "concurrent deliveries must wait for one identity request"
    );
    assert_eq!(calls[0].url.path(), "/api/v4/user");
    assert_eq!(h.adapter.bot_user_id(), Some("7"));
    assert_eq!(h.adapter.user_name(), "helper");
    assert_eq!(h.messages.load(Ordering::SeqCst), 2);
    deliver(&h, "Note Hook", note(user(7, "helper"))).await;
    assert_eq!(h.messages.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn identity_first_created_note_captures_bot_id_without_overwriting_explicit_id() {
    for configured in [None, Some(7)] {
        let server = MockServer::start().await;
        unavailable(&server).await;
        Mock::given(method("POST"))
            .and(path("/api/v4/projects/42/issues/3/notes"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"id":11,"author":user(99,"helper")})),
            )
            .mount(&server)
            .await;
        let h = harness(&server, Some("helper"), configured);
        h.adapter.initialize(h.chat.clone()).await.unwrap();
        h.adapter
            .post_message(
                "gitlab:42:issue:3",
                AdapterPostableMessage::markdown("hello"),
            )
            .await
            .unwrap();
        assert_eq!(
            h.adapter.bot_user_id(),
            Some(if configured.is_some() { "7" } else { "99" })
        );
        deliver(
            &h,
            "Note Hook",
            note(user(
                if configured.is_some() { 7 } else { 99 },
                "renamed-after-send",
            )),
        )
        .await;
        assert_eq!(h.messages.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn identity_verification_and_confidentiality_reject_before_discovery() {
    let server = MockServer::start().await;
    let h = harness(&server, None, None);
    let denied =
        request("Note Hook", note(user(8, "alice"))).with_header("x-gitlab-token", "wrong-secret");
    assert_eq!(
        h.adapter
            .handle_webhook(denied, Default::default())
            .await
            .unwrap()
            .status,
        StatusCode::UNAUTHORIZED
    );
    let private_note = json!({"object_kind":"note","object_attributes":{"internal":true}});
    deliver(&h, "Note Hook", private_note).await;
    assert!(server.received_requests().await.unwrap().is_empty());
    assert_eq!(h.messages.load(Ordering::SeqCst), 0);
}

#[tokio::test]
#[expect(
    clippy::disallowed_methods,
    reason = "Real HTTP cancellation barriers and bounded test waits, not durable workflow bodies"
)]
async fn identity_cancelled_discovery_releases_waiters_without_retrying_inside_cooldown() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/v4/user"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(user(7, "helper"))
                .set_delay(Duration::from_secs(10)),
        )
        .mount(&server)
        .await;
    let h = harness(&server, None, None);
    let adapter = h.adapter.clone();
    let chat = h.chat.clone();
    let initializing = tokio::spawn(async move { adapter.initialize(chat).await });
    // Observe actual HTTP before cancellation; a never-polled future is not this case.
    tokio::time::timeout(Duration::from_secs(2), async {
        while server.received_requests().await.unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("discovery reached the real loopback provider");
    let adapter = h.adapter.clone();
    let follower = tokio::spawn(async move {
        adapter
            .handle_webhook(
                request("Note Hook", note(user(8, "alice"))),
                Default::default(),
            )
            .await
    });
    tokio::task::yield_now().await;
    initializing.abort();
    assert!(initializing.await.unwrap_err().is_cancelled());
    let response = tokio::time::timeout(Duration::from_secs(2), follower)
        .await
        .expect("cancelled lookup must not poison the single-flight lock")
        .unwrap()
        .unwrap();
    assert_eq!(response.status, StatusCode::OK);
    deliver(&h, "Emoji Hook", emoji(user(8, "alice"))).await;
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
    assert_eq!(h.messages.load(Ordering::SeqCst), 0);
    assert_eq!(h.reactions.load(Ordering::SeqCst), 0);
}
