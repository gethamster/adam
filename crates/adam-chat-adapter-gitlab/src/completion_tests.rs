//! Regressions derived from the complete immutable vercel/chat#1006 adapter.
use crate::*;
use adam_chat_adapter::{AdapterPostableMessage, ChatAdapter, FetchMessagesOptions};
use serde_json::{Value, json};
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{body_json, header, method, path, query_param},
};

fn adapter(server: &MockServer) -> GitLabAdapter {
    GitLabAdapter::new(GitLabAdapterConfig {
        token: "test-api-token".into(),
        api_url: Some(server.uri() + "/api/v4"),
        user_name: Some("helper".into()),
        bot_user_id: Some(7),
        verification: GitLabWebhookVerification::Secret("hook".into()),
    })
    .unwrap()
}
fn note(id: u64, body: &str) -> Value {
    json!({"id":id,"body":body,"author":{"id":2,"username":"ada","name":""},"created_at":format!("2026-10-20T00:00:{id:02}Z")})
}

#[tokio::test]
async fn metadata_retains_parent_reference_state_and_discussion_identity() {
    let server = MockServer::start().await;
    Mock::given(method("GET")).and(path("/api/v4/projects/42/merge_requests/3")).respond_with(ResponseTemplate::new(200).set_body_json(json!({"iid":3,"title":"Review","state":"opened","web_url":"https://gitlab.test/a/-/merge_requests/3","references":{"full":"a!3"}}))).mount(&server).await;
    let info = adapter(&server)
        .fetch_thread("gitlab:42:mr:3:abc123")
        .await
        .unwrap();
    assert_eq!(info.metadata["projectId"], 42);
    assert_eq!(info.metadata["noteableType"], "merge_request");
    assert_eq!(info.metadata["noteableIid"], 3);
    assert_eq!(info.metadata["discussionId"], "abc123");
    assert_eq!(info.metadata["channelName"], "a!3");
    assert_eq!(info.metadata["state"], "opened");
    assert!(!info.is_dm);
}

#[tokio::test]
async fn non_note_roots_are_absent_without_network_and_plain_author_name_falls_back() {
    let server = MockServer::start().await;
    let adapter = adapter(&server);
    assert!(
        adapter
            .fetch_message("gitlab:42:mr:3", "mr-3")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(server.received_requests().await.unwrap().len(), 0);
    let message=adapter.parse_message(&json!({"projectId":42,"noteableType":"merge_request","noteableIid":3,"note":note(1,"Hello")})).unwrap();
    assert_eq!(message.author.full_name, "ada");
}

#[tokio::test]
async fn slack_aliases_use_gitlab_canonical_award_names() {
    let server = MockServer::start().await;
    for name in ["thumbsup", "thinking", "sob"] {
        Mock::given(method("POST"))
            .and(path("/api/v4/projects/42/issues/3/notes/1/award_emoji"))
            .and(body_json(json!({"name":name})))
            .respond_with(ResponseTemplate::new(201).set_body_json(json!({})))
            .expect(1)
            .mount(&server)
            .await;
    }
    let adapter = adapter(&server);
    for alias in ["+1", "thinking_face", "cry"] {
        adapter
            .add_reaction("gitlab:42:issue:3", "1", alias)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn card_buttons_render_as_inert_bracketed_actions_and_preserve_markdown() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/v4/projects/42/issues/3/notes"))
        .and(body_json(
            json!({"body":"**hello** !3 ~bug\n\n**[Accept\\_all]**"}),
        ))
        .respond_with(ResponseTemplate::new(201).set_body_json(note(1, "done")))
        .expect(1)
        .mount(&server)
        .await;
    let card = adam_chat_adapter::card(vec![
        adam_chat_adapter::card_text("**hello** !3 ~bug"),
        adam_chat_adapter::actions(vec![adam_chat_adapter::button(
            adam_chat_adapter::ButtonInput {
                id: "accept".into(),
                label: "Accept_all".into(),
                style: None,
                value: None,
            },
        )]),
    ]);
    adapter(&server)
        .post_message("gitlab:42:issue:3", AdapterPostableMessage::Card(card))
        .await
        .unwrap();
}

#[tokio::test]
async fn filtered_short_page_preserves_header_and_timestamps_keep_oldest_first() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/v4/projects/42/issues/3"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"iid":3})))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v4/projects/42/issues/3/notes"))
        .and(query_param("page", "2"))
        .and(header("authorization", "Bearer test-api-token"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("x-next-page", "3")
                .set_body_json(json!([note(3,"new"),{"id":2,"system":true},note(1,"old")])),
        )
        .mount(&server)
        .await;
    let page = adapter(&server)
        .fetch_messages(
            "gitlab:42:issue:3",
            FetchMessagesOptions {
                limit: Some(3),
                cursor: Some("2".into()),
            },
        )
        .await
        .unwrap();
    assert_eq!(page.next_cursor.as_deref(), Some("3"));
    assert_eq!(
        page.messages
            .iter()
            .map(|m| m.id.as_str())
            .collect::<Vec<_>>(),
        ["1", "3"]
    );
}

#[test]
fn custom_verifier_failure_rejects_the_request() {
    let verifier =
        GitLabWebhookVerification::Custom(std::sync::Arc::new(|_| panic!("verifier failed")));
    let request = adam_channel::http::ChannelRequest::new(
        http::Method::POST,
        "https://receiver.test/hook".parse().unwrap(),
    );
    assert!(!verifier.verify_at(&request, 100));
}

#[test]
fn paragraph_boundaries_separate_mentions_and_gfm_plain_text() {
    let adapter = GitLabAdapter::new(GitLabAdapterConfig {
        token: "token".into(),
        api_url: None,
        user_name: Some("helper".into()),
        bot_user_id: Some(7),
        verification: GitLabWebhookVerification::Secret("secret".into()),
    })
    .unwrap();
    for body in ["hello\n\n@helper", "- hello\n- @helper", "hello<br>@helper"] {
        let message = adapter
            .parse_message(
                &json!({"projectId":42,"noteableType":"issue","noteableIid":3,"note":note(1,body)}),
            )
            .unwrap();
        assert_eq!(message.is_mention, Some(true), "{body}");
    }
    let message=adapter.parse_message(&json!({"projectId":42,"noteableType":"issue","noteableIid":3,"note":note(1,"one\n\ntwo\n\n~~removed~~")})).unwrap();
    assert!(!message.text.contains("onetwo"));
    assert!(!message.text.contains("~~"));
}

#[tokio::test]
async fn uninitialized_adapter_ignores_note_hooks_without_effects() {
    let server = MockServer::start().await;
    let request=adam_channel::http::ChannelRequest::new(http::Method::POST,"https://receiver.test/hook".parse().unwrap()).with_header("x-gitlab-event","Note Hook").with_header("x-gitlab-token","hook").with_json_body(&json!({"object_kind":"note","project_id":42,"project":{"id":42},"user":{"id":2,"username":"ada"},"object_attributes":{"id":1,"note":"hello","noteable_type":"Issue"},"issue":{"iid":3}}));
    assert_eq!(
        adapter(&server)
            .handle_webhook(request, Default::default())
            .await
            .unwrap()
            .status,
        http::StatusCode::OK
    );
    assert!(server.received_requests().await.unwrap().is_empty());
}
