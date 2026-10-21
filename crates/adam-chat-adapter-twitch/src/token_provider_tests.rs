//! The pinned Twitch adapter accepts a fresh user-token provider, including one re-read on 401.

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use adam_chat_adapter::{
    AdapterPostableMessage, Chat, ChatAdapter, ChatConfig, Concurrency, MemoryState, StateAdapter,
};
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{header, method, path},
};

use crate::{TwitchAdapter, TwitchAdapterConfig};

fn adapter(server: &MockServer) -> TwitchAdapter {
    TwitchAdapter::new(TwitchAdapterConfig {
        client_id: "client-test".into(),
        client_secret: "secret-test".into(),
        webhook_secret: "event-secret-test".into(),
        bot_user_id: "7".into(),
        user_name: "helper".into(),
        api_url: Some(server.uri() + "/helix"),
        auth_url: Some(server.uri() + "/oauth2"),
        user_access_token: None,
        refresh_token: None,
        encryption_key: Some([7; 32]),
    })
    .unwrap()
}

#[tokio::test]
async fn user_token_provider_is_fresh_per_request_and_requeried_once_after_rejection() {
    let server = MockServer::start().await;
    for (token, status) in [("dynamic-1", 401), ("dynamic-2", 204), ("dynamic-3", 204)] {
        Mock::given(method("POST"))
            .and(path("/helix/whispers"))
            .and(header("authorization", format!("Bearer {token}")))
            .respond_with(ResponseTemplate::new(status))
            .expect(1)
            .mount(&server)
            .await;
    }
    let calls = Arc::new(AtomicUsize::new(0));
    let adapter = Arc::new(adapter(&server).with_user_access_token_provider({
        let calls = calls.clone();
        move || {
            let call = calls.fetch_add(1, Ordering::SeqCst) + 1;
            async move { Ok(format!("dynamic-{call}")) }
        }
    }));
    let state = Arc::new(MemoryState::new());
    adapter
        .initialize(Chat::new(ChatConfig {
            user_name: "helper".into(),
            adapters: [("twitch".into(), adapter.clone() as Arc<dyn ChatAdapter>)].into(),
            state: state.clone(),
            concurrency: Concurrency::Sequential,
        }))
        .await
        .unwrap();
    for text in ["First whisper", "Second whisper"] {
        adapter
            .post_message("twitch:whisper:9", AdapterPostableMessage::markdown(text))
            .await
            .unwrap();
    }
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 3);
    assert!(
        requests
            .iter()
            .all(|request| request.url.path() == "/helix/whispers")
    );
    assert!(state.get(&adapter.token_key(true)).await.unwrap().is_none());
    assert!(adapter.user_token.lock().await.is_none());
}

#[tokio::test]
async fn rejected_provider_tokens_have_one_retry_and_do_not_start_managed_refresh() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/helix/whispers"))
        .respond_with(ResponseTemplate::new(401))
        .expect(2)
        .mount(&server)
        .await;
    let calls = Arc::new(AtomicUsize::new(0));
    let adapter = adapter(&server).with_user_access_token_provider({
        let calls = calls.clone();
        move || {
            calls.fetch_add(1, Ordering::SeqCst);
            async { Ok("revoked-token".to_string()) }
        }
    });
    assert!(
        adapter
            .post_message(
                "twitch:whisper:9",
                AdapterPostableMessage::markdown("hello")
            )
            .await
            .is_err()
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
}

#[tokio::test]
async fn invalid_provider_tokens_fail_before_http_without_echoing_credentials() {
    let server = MockServer::start().await;
    for token in [
        String::new(),
        "secret\r\nX-Injected: value".into(),
        "secret with space".into(),
        "x".repeat(16_385),
    ] {
        let forbidden = token.clone();
        let adapter = adapter(&server).with_user_access_token_provider(move || {
            let token = token.clone();
            async move { Ok(token) }
        });
        let error = adapter
            .post_message(
                "twitch:whisper:9",
                AdapterPostableMessage::markdown("hello"),
            )
            .await
            .unwrap_err()
            .to_string();
        assert_eq!(error, "Twitch OAuth authentication failed");
        if !forbidden.is_empty() {
            assert!(!error.contains(&forbidden));
        }
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}
