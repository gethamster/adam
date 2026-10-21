//! Chat #1005 resolves a missing bot ID or login through authenticated Helix Get Users.

use adam_chat_adapter::{AdapterPostableMessage, ChatAdapter};
use serde_json::json;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{body_json, header, method, path, query_param},
};

use crate::{TwitchAdapter, TwitchAdapterConfig};

fn config(server: &MockServer, id: &str, login: &str) -> TwitchAdapterConfig {
    TwitchAdapterConfig {
        client_id: "client-test".into(),
        client_secret: "secret-test".into(),
        webhook_secret: "event-secret-test".into(),
        bot_user_id: id.into(),
        user_name: login.into(),
        api_url: Some(server.uri() + "/helix"),
        auth_url: Some(server.uri() + "/oauth2"),
        user_access_token: None,
        refresh_token: None,
        encryption_key: Some([7; 32]),
    }
}

async fn oauth(server: &MockServer) {
    Mock::given(method("POST"))
        .and(path("/oauth2/token"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"access_token":"app-test","expires_in":3600})),
        )
        .expect(1)
        .mount(server)
        .await;
}

#[tokio::test]
async fn discovered_identity_binds_subsequent_chat_sends_and_reuses_the_app_grant() {
    for (id, login, query_key, query_value) in
        [("", "HeLpEr", "login", "helper"), ("7", "", "id", "7")]
    {
        let server = MockServer::start().await;
        oauth(&server).await;
        Mock::given(method("GET"))
            .and(path("/helix/users"))
            .and(header("authorization", "Bearer app-test"))
            .and(query_param(query_key, query_value))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"data":[{"id":"7","login":"helper"}]})),
            )
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/helix/chat/messages"))
            .and(body_json(
                json!({"broadcaster_id":"42","sender_id":"7","message":"hello"}),
            ))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"data":[{"is_sent":true,"message_id":"sent"}]})),
            )
            .expect(1)
            .mount(&server)
            .await;
        let adapter = TwitchAdapter::discover_identity(config(&server, id, login))
            .await
            .unwrap();
        assert_eq!(adapter.bot_user_id(), Some("7"));
        assert_eq!(adapter.user_name(), "helper");
        assert_eq!(
            adapter
                .post_message("twitch:42", AdapterPostableMessage::markdown("hello"))
                .await
                .unwrap()
                .id,
            "sent"
        );
        assert_eq!(server.received_requests().await.unwrap().len(), 3);
    }
}

#[tokio::test]
async fn explicit_identity_needs_no_discovery_and_invalid_partial_config_needs_no_http() {
    let server = MockServer::start().await;
    let adapter = TwitchAdapter::discover_identity(config(&server, "7", "explicit"))
        .await
        .unwrap();
    assert_eq!(adapter.bot_user_id(), Some("7"));
    assert_eq!(adapter.user_name(), "explicit");
    for (id, login) in [("", ""), ("7?admin=true", ""), ("", "../private")] {
        assert!(
            TwitchAdapter::discover_identity(config(&server, id, login))
                .await
                .is_err()
        );
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn absent_or_foreign_discovery_results_never_create_an_usable_adapter() {
    for (id, login, data) in [
        ("7", "", json!([])),
        ("7", "", json!([{"id":"99","login":"private"}])),
        ("", "helper", json!([{"id":"7","login":"private"}])),
        (
            "",
            "helper",
            json!([{"id":"7","login":"helper"},{"id":"99","login":"private"}]),
        ),
    ] {
        let server = MockServer::start().await;
        oauth(&server).await;
        Mock::given(method("GET"))
            .and(path("/helix/users"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data":data})))
            .expect(1)
            .mount(&server)
            .await;
        let error = match TwitchAdapter::discover_identity(config(&server, id, login)).await {
            Ok(_) => panic!("foreign discovery must not produce an adapter"),
            Err(error) => error.to_string(),
        };
        assert!(!error.contains("private") && !error.contains("99"));
        assert_eq!(server.received_requests().await.unwrap().len(), 2);
    }
}
