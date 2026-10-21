use crate::*;
use adam_channel::http::ChannelRequest;
use adam_chat_adapter::{
    AdapterPostableMessage, Chat, ChatAdapter, ChatConfig, Concurrency, MemoryState, WebhookOptions,
};
use http::{Method, StatusCode};
use serde_json::json;
use std::sync::Arc;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

fn adapter(server: &MockServer) -> GitLabAdapter {
    GitLabAdapter::new(GitLabAdapterConfig {
        token: "private-test-token".into(),
        user_name: Some("helper".into()),
        bot_user_id: Some(7),
        api_url: Some(server.uri() + "/api/v4"),
        verification: GitLabWebhookVerification::Secret("test-webhook-secret".into()),
    })
    .unwrap()
}

#[tokio::test]
async fn user_profiles_only_expose_public_email_and_verified_numeric_identity() {
    let server = MockServer::start().await;
    for (id, status, body) in [
        (
            "1",
            200,
            json!({"id":1,"username":"ada","name":"Ada Lovelace","avatar_url":"https://example.com/ada.png","public_email":"ada@example.com","email":"private@example.com","bot":false}),
        ),
        (
            "2",
            200,
            json!({"id":2,"username":"project_42_bot","name":"","email":"private@example.com","bot":false}),
        ),
        (
            "4",
            200,
            json!({"id":4,"username":"project_human_bot","name":"Human","bot":false}),
        ),
        ("404", 404, json!({"message":"not found"})),
        (
            "3",
            200,
            json!({"id":99,"username":"foreign","public_email":"foreign@example.com"}),
        ),
        ("500", 500, json!({"error":"private diagnostic"})),
    ] {
        Mock::given(method("GET"))
            .and(path(format!("/api/v4/users/{id}")))
            .respond_with(ResponseTemplate::new(status).set_body_json(body))
            .mount(&server)
            .await;
    }
    let adapter = adapter(&server);
    assert_eq!(
        serde_json::to_value(adapter.get_user("1").await.unwrap().unwrap()).unwrap(),
        json!({
            "userId":"1","userName":"ada","fullName":"Ada Lovelace","isBot":false,
            "avatarUrl":"https://example.com/ada.png","email":"ada@example.com"
        })
    );
    let bot = adapter.get_user("2").await.unwrap().unwrap();
    assert!(bot.is_bot);
    assert_eq!(bot.full_name, "project_42_bot");
    assert_eq!(bot.email, None);
    assert!(!adapter.get_user("4").await.unwrap().unwrap().is_bot);
    assert!(adapter.get_user("404").await.unwrap().is_none());
    for id in [
        "3",
        "500",
        "",
        "0",
        "1/../99",
        "1?private=true",
        "9007199254740992",
    ] {
        let error = adapter.get_user(id).await.unwrap_err().to_string();
        assert!(!error.contains("foreign") && !error.contains("private"));
    }
    assert_eq!(server.received_requests().await.unwrap().len(), 6);
}

#[test]
fn thread_ids_cannot_escape_the_project_or_discussion_path() {
    let valid = GitLabThreadId::parse("gitlab:42:mr:3:abc123").unwrap();
    assert_eq!(valid.to_string(), "gitlab:42:mr:3:abc123");
    for id in [
        "gitlab:42:mr:3:../other",
        "gitlab:42:issue:3:ABC",
        "gitlab:0:mr:1",
        "gitlab:42:mr:0",
        "gitlab:42:mr:3:abc?secret",
    ] {
        assert!(GitLabThreadId::parse(id).is_err(), "{id}");
    }
}

#[tokio::test]
async fn unauthenticated_webhooks_do_not_dispatch_and_confidential_notes_stay_private() {
    let server = MockServer::start().await;
    let adapter = Arc::new(adapter(&server));
    let chat = Chat::new(ChatConfig {
        user_name: "helper".into(),
        adapters: [("gitlab".into(), adapter.clone() as Arc<dyn ChatAdapter>)].into(),
        state: Arc::new(MemoryState::new()),
        concurrency: Concurrency::Sequential,
    });
    chat.on_any_new_message(|_, _| async { panic!("private note must never dispatch") });
    let request = ChannelRequest::new(
        Method::POST,
        url::Url::parse("http://localhost/webhook").unwrap(),
    )
    .with_header("x-gitlab-event", "Note Hook")
    .with_body(
        serde_json::to_vec(&json!({"object_kind":"note","object_attributes":{"internal":true}}))
            .unwrap(),
    );
    adapter.initialize(chat).await.unwrap();
    assert_eq!(
        adapter
            .handle_webhook(request.clone(), WebhookOptions::default())
            .await
            .unwrap()
            .status,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        adapter
            .handle_webhook(
                request.with_header("x-gitlab-token", "test-webhook-secret"),
                WebhookOptions::default()
            )
            .await
            .unwrap()
            .status,
        StatusCode::OK
    );
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn replies_and_edits_keep_the_exact_discussion_and_validate_note_ids() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(
            "/api/v4/projects/42/merge_requests/3/discussions/abc123/notes",
        ))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({"id":9})))
        .expect(1)
        .mount(&server)
        .await;
    let adapter = adapter(&server);
    assert_eq!(
        adapter
            .post_message(
                "gitlab:42:mr:3:abc123",
                AdapterPostableMessage::markdown("reply")
            )
            .await
            .unwrap()
            .id,
        "9"
    );
    assert!(
        adapter
            .edit_message(
                "gitlab:42:mr:3:abc123",
                "../8",
                AdapterPostableMessage::markdown("wrong")
            )
            .await
            .is_err()
    );
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

#[test]
fn signatures_bind_the_body_id_and_timestamp() {
    let key = [7_u8; 32];
    let verification = GitLabWebhookVerification::SigningKey(key);
    let request = ChannelRequest::new(
        Method::POST,
        url::Url::parse("http://localhost/webhook").unwrap(),
    )
    .with_header("webhook-id", "event-1")
    .with_header("webhook-timestamp", "1000")
    .with_header("webhook-signature", "v1,invalid")
    .with_body(b"{}".to_vec());
    assert!(!verification.verify_at(&request, 1000));
    use base64::Engine;
    use hmac::{Hmac, Mac};
    let mut mac = Hmac::<sha2::Sha256>::new_from_slice(&key).unwrap();
    mac.update(b"event-1.1000.{}");
    let signature = base64::engine::general_purpose::STANDARD.encode(mac.finalize().into_bytes());
    let signed = request.with_header("webhook-signature", &format!("v1,{signature}"));
    assert!(verification.verify_at(&signed, 1000));
    assert!(!verification.verify_at(&signed, 1301));
    assert!(!verification.verify_at(&signed.with_body(b"{\"changed\":true}".to_vec()), 1000));
}

#[tokio::test]
async fn history_honors_server_continuation_even_when_private_notes_shorten_a_page() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/v4/projects/42/issues/3"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"confidential":false})))
        .mount(&server)
        .await;
    let note = |id, internal| json!({"id":id,"body":"message","internal":internal,"created_at":"2026-10-20T12:00:00Z","author":{"id":8,"username":"alice"}});
    Mock::given(method("GET"))
        .and(path("/api/v4/projects/42/issues/3/notes"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("x-next-page", "2")
                .set_body_json(json!([note(1, false), note(2, true)])),
        )
        .expect(1)
        .mount(&server)
        .await;
    let result = adapter(&server)
        .fetch_messages("gitlab:42:issue:3", Default::default())
        .await
        .unwrap();
    assert_eq!(result.messages.len(), 1);
    assert_eq!(result.next_cursor.as_deref(), Some("2"));
}

#[tokio::test]
async fn ordinary_notes_in_a_confidential_parent_issue_are_never_exposed() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/v4/projects/42/issues/3"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"confidential":true})))
        .mount(&server)
        .await;
    let note = json!({"id":9,"body":"private parent secret","internal":false,"confidential":false,"author":{"id":8,"username":"alice"}});
    Mock::given(method("GET"))
        .and(path("/api/v4/projects/42/issues/3/notes/9"))
        .respond_with(ResponseTemplate::new(200).set_body_json(note.clone()))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v4/projects/42/issues/3/notes"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([note])))
        .mount(&server)
        .await;
    let adapter = adapter(&server);
    assert!(adapter.fetch_note("gitlab:42:issue:3", "9").await.is_err());
    assert!(
        adapter
            .fetch_messages("gitlab:42:issue:3", Default::default())
            .await
            .is_err()
    );
    assert!(
        server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .all(|r| r.url.path() == "/api/v4/projects/42/issues/3")
    );
}

#[tokio::test]
async fn stream_posts_once_after_all_chunks_and_does_not_post_after_stream_failure() {
    use futures::{StreamExt, stream};
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/v4/projects/42/issues/3/notes"))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({"id":9})))
        .expect(1)
        .mount(&server)
        .await;
    let adapter = adapter(&server);
    let result = adapter
        .stream_message(
            "gitlab:42:issue:3",
            stream::iter([Ok("hello".into()), Ok(" world".into())]).boxed(),
        )
        .await
        .unwrap();
    assert_eq!(result.id, "9");
    assert!(
        adapter
            .stream_message(
                "gitlab:42:issue:3",
                stream::iter([Ok("partial".into()), Err(GitLabError::Transport)]).boxed()
            )
            .await
            .is_err()
    );
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn reaction_removal_only_deletes_the_bots_own_award() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/v4/projects/42/issues/3/notes/9/award_emoji"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([
            {"id":111,"name":"thumbsup","user":{"id":8}},
            {"id":222,"name":"thumbsup","user":{"id":7}}
        ])))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .and(path("/api/v4/projects/42/issues/3/notes/9/award_emoji/222"))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&server)
        .await;
    adapter(&server)
        .remove_reaction("gitlab:42:issue:3", "9", "thumbs_up")
        .await
        .unwrap();
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
}

#[tokio::test]
async fn public_webhook_preserves_discussion_identity_and_mention_context() {
    use parking_lot::Mutex;
    let server = MockServer::start().await;
    let adapter = Arc::new(adapter(&server));
    let chat = Chat::new(ChatConfig {
        user_name: "helper".into(),
        adapters: [("gitlab".into(), adapter.clone() as Arc<dyn ChatAdapter>)].into(),
        state: Arc::new(MemoryState::new()),
        concurrency: Concurrency::Sequential,
    });
    let messages = Arc::new(Mutex::new(Vec::new()));
    let received = messages.clone();
    chat.on_new_mention(move |thread, message| {
        received.lock().push((thread.id, message));
        async { Ok(()) }
    });
    adapter.initialize(chat).await.unwrap();
    let payload = json!({"object_kind":"note","project_id":42,"project":{"id":42},"merge_request":{"iid":3},
        "user":{"id":8,"username":"alice","name":"Alice"},
        "object_attributes":{"action":"create","noteable_type":"MergeRequest","id":9,"discussion_id":"abc123","note":"@helper review `code`","created_at":"2026-10-20T12:00:00Z"}});
    let request = ChannelRequest::new(
        Method::POST,
        url::Url::parse("http://localhost/webhook").unwrap(),
    )
    .with_header("x-gitlab-event", "Note Hook")
    .with_header("x-gitlab-token", "test-webhook-secret")
    .with_body(serde_json::to_vec(&payload).unwrap());
    assert_eq!(
        adapter
            .handle_webhook(request, WebhookOptions::default())
            .await
            .unwrap()
            .status,
        StatusCode::OK
    );
    let messages = messages.lock();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].0, "gitlab:42:mr:3:abc123");
    assert!(messages[0].1.text.contains("code"));
    assert!(!messages[0].1.author.is_me);
}

#[tokio::test]
async fn mentions_in_code_and_quotes_do_not_invoke_the_bot() {
    let server = MockServer::start().await;
    let adapter = adapter(&server);
    for body in [
        "`@helper`",
        "> @helper",
        "```\n@helper\n```",
        "alice@helper.test",
        "@helper-other",
    ] {
        let message = adapter
            .parse_message(
                &json!({"projectId":42,"noteableType":"issue","noteableIid":3,
            "note":{"id":9,"body":body,"author":{"id":8,"username":"alice"}}}),
            )
            .unwrap();
        assert_eq!(message.is_mention, Some(false), "{body}");
    }
}

#[tokio::test]
async fn signed_note_awards_deliver_reactions_but_confidential_or_self_events_do_not() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/v4/projects/42/issues/3"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"confidential":false})))
        .mount(&server)
        .await;
    let adapter = Arc::new(adapter(&server));
    let chat = Chat::new(ChatConfig {
        user_name: "helper".into(),
        adapters: [("gitlab".into(), adapter.clone() as Arc<dyn ChatAdapter>)].into(),
        state: Arc::new(MemoryState::new()),
        concurrency: Concurrency::Sequential,
    });
    let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let captured = seen.clone();
    chat.on_reaction(move |event| {
        captured.lock().push(event);
        async { Ok(()) }
    });
    chat.on_any_new_message(|_, _| async { panic!("emoji hook became a message") });
    adapter.initialize(chat).await.unwrap();
    let payload = json!({"object_kind":"emoji","event_type":"award","project_id":42,"project":{"id":42},"object_attributes":{"awardable_type":"Note","name":"thumbsup"},"note":{"id":9,"noteable_type":"Issue","discussion_id":"abc123","internal":false},"issue":{"iid":3,"confidential":false},"user":{"id":11,"username":"alice","name":"Alice"}});
    for case in [
        payload.clone(),
        {
            let mut p = payload.clone();
            p["event_type"] = json!("revoke");
            p
        },
        {
            let mut p = payload.clone();
            p["note"]["internal"] = json!(true);
            p
        },
        {
            let mut p = payload.clone();
            p["issue"]["confidential"] = json!(true);
            p
        },
        {
            let mut p = payload.clone();
            p["user"]["id"] = json!(7);
            p
        },
    ] {
        assert_eq!(
            adapter
                .handle_webhook(
                    ChannelRequest::new(
                        Method::POST,
                        url::Url::parse("http://localhost/gitlab").unwrap()
                    )
                    .with_header("x-gitlab-event", "Emoji Hook")
                    .with_header("x-gitlab-token", "test-webhook-secret")
                    .with_json_body(&case),
                    Default::default()
                )
                .await
                .unwrap()
                .status,
            StatusCode::OK
        );
    }
    let seen = seen.lock();
    assert_eq!(seen.len(), 2);
    assert!(seen[0].added);
    assert!(!seen[1].added);
    assert_eq!(seen[0].emoji, "thumbs_up");
    assert_eq!(seen[0].raw_emoji, "thumbsup");
    assert_eq!(seen[0].thread_id, "gitlab:42:issue:3:abc123");
    assert_eq!(seen[0].message_id, "9");
    assert_eq!(seen[0].user.user_id, "11");
}

#[tokio::test]
async fn a_parent_made_confidential_after_the_emoji_webhook_is_not_dispatched() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/v4/projects/42/issues/3"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"confidential":true})))
        .expect(1)
        .mount(&server)
        .await;
    let adapter = Arc::new(adapter(&server));
    let chat = Chat::new(ChatConfig {
        user_name: "helper".into(),
        adapters: [("gitlab".into(), adapter.clone() as Arc<dyn ChatAdapter>)].into(),
        state: Arc::new(MemoryState::new()),
        concurrency: Concurrency::Sequential,
    });
    chat.on_reaction(|_| async { panic!("private target reached a reaction handler") });
    adapter.initialize(chat).await.unwrap();
    let payload = json!({"object_kind":"emoji","event_type":"award","project_id":42,"object_attributes":{"awardable_type":"Note","name":"heart"},"note":{"id":9,"noteable_type":"Issue","internal":false},"issue":{"iid":3,"confidential":false},"user":{"id":11,"username":"alice"}});
    assert_eq!(
        adapter
            .handle_webhook(
                ChannelRequest::new(
                    Method::POST,
                    url::Url::parse("http://localhost/gitlab").unwrap()
                )
                .with_header("x-gitlab-event", "Emoji Hook")
                .with_header("x-gitlab-token", "test-webhook-secret")
                .with_json_body(&payload),
                Default::default()
            )
            .await
            .unwrap()
            .status,
        StatusCode::OK
    );
}
