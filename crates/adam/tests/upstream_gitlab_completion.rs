//! Public facade -> authenticated webhook -> native channel owner -> buffered GitLab reply.
#![cfg(feature = "channel-gitlab")]
use adam::channel::http::ChannelRequest;
use adam::channel::testing::{RecordingRuntime, fire_route};
use adam::channels::gitlab::{
    GitLabAdapterConfig, GitLabMethod, GitLabWebhookVerification, gitlab_channel,
};
use serde_json::json;
use std::sync::Arc;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{body_json, header, method, path},
};

// Compile the exact offline-registry/setup template through the public facade.
#[path = "../../adam-registry/registry/channels/gitlab.rs"]
mod scaffolded_gitlab;

fn container() -> adam::context::SharedContext {
    use adam::context::keys::{AUTH_KEY, SESSION_ID_KEY, SESSION_KEY, Session};
    let mut context = adam::context::ContextContainer::new();
    context.set(&SESSION_ID_KEY, "gitlab-session".into());
    context.set(&AUTH_KEY, None);
    context.set(
        &SESSION_KEY,
        Session {
            auth: adam_protocol::SessionAuth::default(),
            parent: None,
            session_id: "gitlab-session".into(),
            turn: adam_protocol::SessionTurn {
                id: "turn-1".into(),
                sequence: 1,
            },
        },
    );
    adam::context::share(context)
}
#[tokio::test]
async fn catalog_channel_forwards_mentions_without_granting_a_principal_and_posts_one_completed_reply()
 {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(
            "/api/v4/projects/42/issues/3/discussions/abc123/notes",
        ))
        .and(header("authorization", "Bearer test-token"))
        .and(body_json(json!({"body":"**Review 🚀**\n\nDone ~bug !3"})))
        .respond_with(
            ResponseTemplate::new(201)
                .set_body_json(json!({"id":2,"author":{"id":7,"username":"helper"},"body":"done"})),
        )
        .expect(1)
        .mount(&server)
        .await;
    let channel = gitlab_channel(GitLabAdapterConfig {
        token: "test-token".into(),
        api_url: Some(server.uri() + "/api/v4"),
        user_name: Some("helper".into()),
        bot_user_id: Some(7),
        verification: GitLabWebhookVerification::Secret("hook-secret".into()),
    })
    .unwrap();
    let runtime = Arc::new(RecordingRuntime::unowned());
    let payload = json!({"object_kind":"note","project_id":42,"project":{"id":42},"user":{"id":2,"username":"ada","name":"Ada"},"object_attributes":{"id":1,"note":"@helper please review","noteable_type":"Issue","discussion_id":"abc123","created_at":"2026-10-20T00:00:01Z"},"issue":{"iid":3}});
    let request = ChannelRequest::new(
        GitLabMethod::POST,
        "https://receiver.test/eve/v1/gitlab".parse().unwrap(),
    )
    .with_header("x-gitlab-event", "Note Hook")
    .with_header("x-gitlab-token", "hook-secret")
    .with_json_body(&payload);
    let rejected = fire_route(
        &channel,
        "gitlab",
        request.clone().with_header("x-gitlab-token", "wrong"),
        runtime.clone(),
    )
    .await
    .unwrap();
    assert_eq!(rejected.status.as_u16(), 401);
    assert!(runtime.created.lock().is_empty());
    assert_eq!(
        fire_route(&channel, "gitlab", request, runtime.clone())
            .await
            .unwrap()
            .status
            .as_u16(),
        200
    );
    let state = {
        let created = runtime.created.lock();
        assert_eq!(
            created.len(),
            1,
            "a scaffolded GitLab mention must enter the native channel"
        );
        let run = &created[0];
        assert!(run.auth.is_none());
        assert_eq!(
            run.input.message,
            Some(adam::UserContent::Text("@helper please review".into()))
        );
        run.input.state.clone().unwrap()
    };
    assert_eq!(state["thread"]["id"], "gitlab:42:issue:3:abc123");
    assert_eq!(state["thread"]["currentMessage"]["id"], "1");
    assert!(
        server.received_requests().await.unwrap().is_empty(),
        "buffered GitLab posts no placeholder"
    );
    let adapter = channel.adapter.merge_state(&state);
    let context = adam::channel::build_adapter_context(&adapter, container());
    let body =
        adam_protocol::StreamEventBody::MessageCompleted(adam_protocol::MessageCompletedData {
            finish_reason: adam_protocol::AssistantStepFinishReason::Stop,
            message: Some("**Review {{emoji:rocket}}**\n\nDone ~bug !3".into()),
            sequence: 1,
            step_index: 0,
            turn_id: "turn-1".into(),
        });
    adam::context::scoped(
        context.ctx.clone(),
        adapter.behavior.on_event(&body, &context),
    )
    .await
    .unwrap();
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}
