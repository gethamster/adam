//! Token exchanges must validate bounded provider responses before publishing credentials.
use crate::{TwitchAdapter, TwitchAdapterConfig};
use serde_json::json;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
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
        user_access_token: None,
        refresh_token: None,
        encryption_key: None,
    })
    .unwrap()
}

#[tokio::test]
async fn oversized_token_response_is_rejected_before_a_credential_is_published() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/oauth2/token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "access_token":"private-token", "expires_in":3600, "padding":"x".repeat(65_536)
        })))
        .expect(1)
        .mount(&server)
        .await;
    let adapter = adapter(&server);
    let result = adapter.token(false, None).await;
    assert!(
        result.is_err(),
        "an oversized valid JSON grant must not be accepted"
    );
    let error = result.err().unwrap().to_string();
    assert!(!error.contains("private-token") && !error.contains("padding"));
    assert!(adapter.app_token.lock().await.is_none());
}

#[tokio::test]
async fn invalid_token_values_are_rejected_without_publishing_or_reflecting_them() {
    for token in [
        String::new(),
        "private token".into(),
        "private\ntoken".into(),
        "x".repeat(16_385),
    ] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/oauth2/token"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"access_token":token,"expires_in":3600})),
            )
            .expect(1)
            .mount(&server)
            .await;
        let adapter = adapter(&server);
        let result = adapter.token(false, None).await;
        assert!(
            result.is_err(),
            "invalid bearer material must fail before publication"
        );
        let error = result.err().unwrap().to_string();
        assert!(!error.contains("private"));
        assert!(adapter.app_token.lock().await.is_none());
    }
}

async fn chunked_grant(body: Vec<u8>) -> (String, tokio::task::JoinHandle<()>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let worker = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        while !request.windows(4).any(|window| window == b"\r\n\r\n") {
            let mut chunk = [0; 1024];
            let length = socket.read(&mut chunk).await.unwrap();
            if length == 0 {
                return;
            }
            request.extend_from_slice(&chunk[..length]);
            assert!(request.len() <= 16_384);
        }
        socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n").await.unwrap();
        socket
            .write_all(format!("{:x}\r\n", body.len()).as_bytes())
            .await
            .unwrap();
        socket.write_all(&body).await.unwrap();
        socket.write_all(b"\r\n").await.unwrap();
        // No terminating zero chunk: the body remains open until the client enforces a bound.
        std::future::pending::<()>().await;
    });
    (format!("http://{address}/oauth2"), worker)
}

#[tokio::test]
#[allow(clippy::disallowed_methods)]
async fn chunked_grants_are_capped_before_json_eof_and_without_a_content_length() {
    let server = MockServer::start().await;
    let (endpoint, worker) = chunked_grant(
        serde_json::to_vec(&json!({
            "access_token":"private-token","expires_in":3600,"padding":"x".repeat(65_536)
        }))
        .unwrap(),
    )
    .await;
    let mut adapter = adapter(&server);
    adapter.auth_base = url::Url::parse(&(endpoint + "/")).unwrap();
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        adapter.token(false, None),
    )
    .await;
    worker.abort();
    assert!(matches!(
        result,
        Ok(Err(crate::TwitchError::InvalidResponse))
    ));
    assert!(adapter.app_token.lock().await.is_none());
}

#[tokio::test]
#[allow(clippy::disallowed_methods)]
async fn unterminated_small_grants_have_a_total_body_deadline() {
    let server = MockServer::start().await;
    let (endpoint, worker) = chunked_grant(
        serde_json::to_vec(&json!({"access_token":"private-token","expires_in":3600})).unwrap(),
    )
    .await;
    let mut adapter = adapter(&server);
    adapter.auth_base = url::Url::parse(&(endpoint + "/")).unwrap();
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(7),
        adapter.token(false, None),
    )
    .await;
    worker.abort();
    assert!(matches!(result, Ok(Err(crate::TwitchError::Transport))));
    assert!(adapter.app_token.lock().await.is_none());
}

#[tokio::test]
async fn malformed_rotated_refresh_material_never_replaces_the_usable_credential_lineage() {
    for refresh in [
        json!("private refresh"),
        json!(""),
        json!(123),
        json!("x".repeat(16_385)),
    ] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/oauth2/token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(
                json!({"access_token":"fresh-test","expires_in":3600,"refresh_token":refresh}),
            ))
            .expect(1)
            .mount(&server)
            .await;
        let mut adapter = adapter(&server);
        adapter.config.refresh_token = Some("initial-test".into());
        let result = adapter.token(true, None).await;
        assert!(
            result.is_err(),
            "invalid rotated refresh material must fail before cache publication"
        );
        assert!(!result.err().unwrap().to_string().contains("private"));
        assert!(adapter.user_token.lock().await.is_none());
    }
}
