use crate::*;
use adam_channel::http::ChannelRequest;
use adam_chat_adapter::{Chat, ChatAdapter, ChatConfig, Concurrency, MemoryState};
use http::Method;
use serde_json::json;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[tokio::test]
async fn async_custom_verification_is_awaited_and_errors_panics_reject_before_dispatch() {
    let calls = Arc::new(AtomicUsize::new(0));
    let verifier: GitLabAsyncWebhookVerifier = Arc::new({
        let calls = calls.clone();
        move |request| {
            let calls = calls.clone();
            Box::pin(async move {
                tokio::task::yield_now().await;
                calls.fetch_add(1, Ordering::SeqCst);
                match request.header("decision") {
                    Some("allow") => Ok(true),
                    Some("error") => Err("private verifier diagnostic".into()),
                    Some("panic") => panic!("verifier failed"),
                    _ => Ok(false),
                }
            })
        }
    });
    let adapter = Arc::new(
        GitLabAdapter::new(GitLabAdapterConfig {
            token: "token".into(),
            api_url: None,
            user_name: Some("helper".into()),
            bot_user_id: Some(7),
            verification: GitLabWebhookVerification::AsyncCustom(verifier),
        })
        .unwrap(),
    );
    let chat = Chat::new(ChatConfig {
        user_name: "helper".into(),
        adapters: [("gitlab".into(), adapter.clone() as Arc<dyn ChatAdapter>)].into(),
        state: Arc::new(MemoryState::new()),
        concurrency: Concurrency::Sequential,
    });
    let dispatched = Arc::new(AtomicUsize::new(0));
    chat.on_new_mention({
        let dispatched = dispatched.clone();
        move |_, _| {
            let dispatched = dispatched.clone();
            async move {
                dispatched.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        }
    });
    adapter.initialize(chat).await.unwrap();
    let request=ChannelRequest::new(Method::POST,"https://receiver.test/hook".parse().unwrap()).with_header("x-gitlab-event","Note Hook").with_json_body(&json!({"object_kind":"note","project_id":42,"project":{"id":42},"user":{"id":2,"username":"ada"},"object_attributes":{"id":1,"note":"@helper","noteable_type":"Issue"},"issue":{"iid":3}}));
    for decision in ["deny", "error", "panic", "allow"] {
        let response = adapter
            .handle_webhook(
                request.clone().with_header("decision", decision),
                Default::default(),
            )
            .await
            .unwrap();
        assert_eq!(
            response.status.as_u16(),
            if decision == "allow" { 200 } else { 401 }
        );
    }
    assert_eq!(calls.load(Ordering::SeqCst), 4);
    assert_eq!(dispatched.load(Ordering::SeqCst), 1);
}
