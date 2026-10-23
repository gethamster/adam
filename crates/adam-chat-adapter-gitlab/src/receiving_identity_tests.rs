//! Real HTTP plus Chat dispatch/serialization qualification for receiving GitLab instances.
use crate::*;
use adam_channel::http::ChannelRequest;
use adam_chat_adapter::{Chat, ChatConfig, Concurrency, MemoryState, SerializedThread};
use http::Method;
use serde_json::json;
use std::sync::Arc;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{header, method, path},
};
fn config(server: &MockServer, token: &str, secret: &str, id: u64) -> GitLabAdapterConfig {
    GitLabAdapterConfig {
        token: token.into(),
        api_url: Some(server.uri() + "/api/v4"),
        user_name: Some("helper".into()),
        bot_user_id: Some(id),
        verification: GitLabWebhookVerification::Secret(secret.into()),
    }
}
fn note(secret: &str, id: u64) -> ChannelRequest {
    ChannelRequest::new(Method::POST,"https://receiver.test/hook".parse().unwrap()).with_header("x-gitlab-event","Note Hook").with_header("x-gitlab-token",secret).with_json_body(&json!({"object_kind":"note","project_id":42,"project":{"id":42},"user":{"id":2,"username":"ada"},"object_attributes":{"id":id,"note":"ordinary","noteable_type":"Issue","discussion_id":"abc123"},"issue":{"iid":3}}))
}
fn emoji(secret: &str) -> ChannelRequest {
    ChannelRequest::new(Method::POST,"https://receiver.test/hook".parse().unwrap()).with_header("x-gitlab-event","Emoji Hook").with_header("x-gitlab-token",secret).with_json_body(&json!({"object_kind":"emoji","event_type":"award","project_id":42,"project":{"id":42},"user":{"id":2,"username":"ada"},"object_attributes":{"awardable_type":"Note","name":"thumbsup"},"note":{"id":1,"noteable_type":"Issue","discussion_id":"abc123"},"issue":{"iid":3}}))
}
async fn mount(server: &MockServer, token: &str) {
    Mock::given(method("POST"))
        .and(path(
            "/api/v4/projects/42/issues/3/discussions/abc123/notes",
        ))
        .and(header("authorization", format!("Bearer {token}")))
        .respond_with(
            ResponseTemplate::new(201)
                .set_body_json(json!({"id":90,"author":{"id":7,"username":"helper"}})),
        )
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v4/projects/42/issues/3"))
        .and(header("authorization", format!("Bearer {token}")))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"iid":3,"project_id":42,"title":token,"confidential":false})),
        )
        .mount(server)
        .await;
}
#[tokio::test]
async fn concurrent_receivers_replies_reactions_and_restored_threads_keep_their_registration_and_credentials()
 {
    let a = MockServer::start().await;
    let b = MockServer::start().await;
    mount(&a, "token-A").await;
    mount(&b, "token-B").await;
    let adapter_a = Arc::new(GitLabAdapter::new(config(&a, "token-A", "hook-A", 7)).unwrap());
    let adapter_b = Arc::new(GitLabAdapter::new(config(&b, "token-B", "hook-B", 8)).unwrap());
    let chat = Chat::new(ChatConfig {
        user_name: "helper".into(),
        adapters: [
            ("gitlabAliasA".into(), adapter_a as Arc<dyn ChatAdapter>),
            (
                "gitlabAliasB".into(),
                adapter_b.clone() as Arc<dyn ChatAdapter>,
            ),
            ("gitlab".into(), adapter_b as Arc<dyn ChatAdapter>),
        ]
        .into(),
        state: Arc::new(MemoryState::new()),
        concurrency: Concurrency::Concurrent,
    });
    let observed = Arc::new(parking_lot::Mutex::new(Vec::<SerializedThread>::new()));
    chat.on_any_new_message({
        let observed = observed.clone();
        move |thread, _| {
            let observed = observed.clone();
            async move {
                observed.lock().push(thread.to_json());
                thread
                    .post(AdapterPostableMessage::markdown("live"))
                    .await?;
                Ok(())
            }
        }
    });
    let reactions = Arc::new(parking_lot::Mutex::new(Vec::<String>::new()));
    chat.on_reaction({
        let reactions = reactions.clone();
        move |event| {
            let reactions = reactions.clone();
            async move {
                reactions.lock().push(event.adapter_name);
                event
                    .thread
                    .post(AdapterPostableMessage::markdown("reaction"))
                    .await?;
                Ok(())
            }
        }
    });
    let (first, second) = tokio::join!(
        chat.webhook("gitlabAliasA", note("hook-A", 1), Default::default()),
        chat.webhook("gitlabAliasB", note("hook-B", 2), Default::default())
    );
    first.unwrap();
    second.unwrap();
    let saved = observed.lock().clone();
    assert_eq!(saved.len(), 2);
    assert_eq!(
        saved
            .iter()
            .find(|t| t.current_message.as_ref().unwrap().id == "1")
            .unwrap()
            .adapter_name,
        "gitlabAliasA"
    );
    assert_eq!(
        saved
            .iter()
            .find(|t| t.current_message.as_ref().unwrap().id == "2")
            .unwrap()
            .adapter_name,
        "gitlabAliasB"
    );
    for thread in saved {
        let reopened: SerializedThread =
            serde_json::from_slice(&serde_json::to_vec(&thread).unwrap()).unwrap();
        chat.restore_thread(&reopened)
            .unwrap()
            .post(AdapterPostableMessage::markdown("restored"))
            .await
            .unwrap();
    }
    let (first, second) = tokio::join!(
        chat.webhook("gitlabAliasA", emoji("hook-A"), Default::default()),
        chat.webhook("gitlabAliasB", emoji("hook-B"), Default::default())
    );
    first.unwrap();
    second.unwrap();
    let mut aliases = reactions.lock().clone();
    aliases.sort();
    assert_eq!(aliases, ["gitlabAliasA", "gitlabAliasB"]);
    for server in [&a, &b] {
        let requests = server.received_requests().await.unwrap();
        assert_eq!(
            requests.iter().filter(|r| r.method == Method::POST).count(),
            3
        );
        assert_eq!(
            requests.iter().filter(|r| r.method == Method::GET).count(),
            1
        );
    }
}

#[tokio::test]
async fn reused_adapter_cannot_send_a_receiving_webhook_into_another_chat_owner() {
    let server = MockServer::start().await;
    let adapter = Arc::new(GitLabAdapter::new(config(&server, "token", "hook", 7)).unwrap());
    let make = || {
        Chat::new(ChatConfig {
            user_name: "helper".into(),
            adapters: [("gitlab".into(), adapter.clone() as Arc<dyn ChatAdapter>)].into(),
            state: Arc::new(MemoryState::new()),
            concurrency: Concurrency::Sequential,
        })
    };
    let first = make();
    let second = make();
    let observed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    second.on_any_new_message({
        let observed = observed.clone();
        move |_, _| {
            let observed = observed.clone();
            async move {
                observed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(())
            }
        }
    });
    assert_eq!(
        first
            .webhook("gitlab", note("wrong", 1), Default::default())
            .await
            .unwrap()
            .status
            .as_u16(),
        401
    );
    assert_eq!(
        second
            .webhook("gitlab", note("wrong", 1), Default::default())
            .await
            .unwrap()
            .status
            .as_u16(),
        401
    );
    assert!(
        first
            .webhook("gitlab", note("hook", 1), Default::default())
            .await
            .is_err()
    );
    assert_eq!(observed.load(std::sync::atomic::Ordering::SeqCst), 0);
}

#[tokio::test]
async fn direct_dispatch_keeps_the_existing_canonical_registration_when_an_alias_also_exists() {
    let server = MockServer::start().await;
    let adapter = Arc::new(GitLabAdapter::new(config(&server, "token", "hook", 7)).unwrap());
    let chat = Chat::new(ChatConfig {
        user_name: "helper".into(),
        adapters: [
            ("alpha".into(), adapter.clone() as Arc<dyn ChatAdapter>),
            ("gitlab".into(), adapter.clone() as Arc<dyn ChatAdapter>),
        ]
        .into(),
        state: Arc::new(MemoryState::new()),
        concurrency: Concurrency::Sequential,
    });
    let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
    chat.on_any_new_message({
        let seen = seen.clone();
        move |thread, _| {
            let seen = seen.clone();
            async move {
                seen.lock().push(thread.to_json().adapter_name);
                Ok(())
            }
        }
    });
    let raw = json!({"projectId":42,"noteableType":"issue","noteableIid":3,"note":{"id":1,"body":"ordinary","author":{"id":2,"username":"ada"}}});
    let message = adapter.parse_message(&raw).unwrap();
    chat.process_message(
        adapter,
        &message.thread_id.clone(),
        message,
        &Default::default(),
    )
    .await
    .unwrap();
    assert_eq!(*seen.lock(), ["gitlab"]);
}
