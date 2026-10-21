//! Pinned AI #21862/#22065: independent brokers sharing a credential generation.
use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn expired_generation(issuer: &str) -> StoredToken {
    StoredToken {
        access_token: "old-access".into(),
        refresh_token: Some("old-refresh".into()),
        expires_at: Some(NOW - 1),
        authorization_server: Some(AuthorizationServerBinding {
            issuer: issuer.into(),
            token_endpoint: format!("{issuer}/token"),
        }),
        ..Default::default()
    }
}

async fn read_grant(socket: &mut tokio::net::TcpStream) -> String {
    let mut bytes = Vec::new();
    let end = loop {
        let mut buf = [0; 1024];
        let n = socket.read(&mut buf).await.unwrap();
        assert!(n > 0 && bytes.len() + n <= 16 * 1024);
        bytes.extend_from_slice(&buf[..n]);
        if let Some(i) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
            break i + 4;
        }
    };
    let header = String::from_utf8_lossy(&bytes[..end]);
    assert!(header.starts_with("POST /token "));
    let length = header
        .lines()
        .find_map(|line| {
            line.split_once(':')
                .filter(|(k, _)| k.eq_ignore_ascii_case("content-length"))
                .map(|(_, v)| v.trim().parse::<usize>().unwrap())
        })
        .unwrap();
    assert!(end + length <= 16 * 1024);
    while bytes.len() < end + length {
        let mut buf = [0; 1024];
        let n = socket.read(&mut buf).await.unwrap();
        assert!(n > 0);
        bytes.extend_from_slice(&buf[..n]);
    }
    String::from_utf8(bytes[end..end + length].to_vec()).unwrap()
}

async fn reply(socket: &mut tokio::net::TcpStream, status: &str, body: &str) {
    socket.write_all(format!("HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
}

#[tokio::test]
async fn concurrent_refresh_loser_reuses_winner_without_erasing_or_retrying_old_tokens() {
    let h = harness().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let issuer = format!("http://{}", listener.local_addr().unwrap());
    let (first_started, first_seen) = tokio::sync::oneshot::channel();
    let (second_started, second_seen) = tokio::sync::oneshot::channel();
    let (winner_ready, release_winner) = tokio::sync::oneshot::channel();
    let (loser_ready, release_loser) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut first, _) = listener.accept().await.unwrap();
        let a = read_grant(&mut first).await;
        first_started.send(()).unwrap();
        let (mut second, _) = listener.accept().await.unwrap();
        let b = read_grant(&mut second).await;
        second_started.send(()).unwrap();
        release_winner.await.unwrap();
        reply(&mut first,"200 OK",r#"{"access_token":"new-access","refresh_token":"new-refresh","token_type":"Bearer","expires_in":3600}"#).await;
        release_loser.await.unwrap();
        reply(
            &mut second,
            "400 Bad Request",
            r#"{"error":"invalid_grant"}"#,
        )
        .await;
        vec![a, b]
    });
    let config = BrokerConfig::new("linear", "https://agent.example")
        .with_client("client", None)
        .with_endpoints(ProviderEndpoints {
            issuer: issuer.clone(),
            authorization_endpoint: format!("{issuer}/authorize"),
            token_endpoint: format!("{issuer}/token"),
            ..Default::default()
        });
    h.vault
        .put(
            "linear",
            &principal().key(),
            &expired_generation(&issuer),
            NOW,
        )
        .await
        .unwrap();
    let first = OAuthBroker::new(config.clone(), h.vault.clone(), h.pending.clone())
        .with_clock(h.clock.clone());
    let second =
        OAuthBroker::new(config, h.vault.clone(), h.pending.clone()).with_clock(h.clock.clone());
    let a = tokio::spawn(async move { first.resolve_token(&principal()).await });
    bounded(first_seen).await.unwrap();
    let b = tokio::spawn(async move { second.resolve_token(&principal()).await });
    bounded(second_seen).await.unwrap();
    winner_ready.send(()).unwrap();
    let winner = bounded(a).await.unwrap().unwrap().unwrap();
    loser_ready.send(()).unwrap();
    let loser = bounded(b).await.unwrap();
    let requests = bounded(server).await.unwrap();
    assert_eq!(winner.access_token, "new-access");
    assert_eq!(
        loser.unwrap(),
        Some(winner.clone()),
        "failed old generation must reread a concurrent winner"
    );
    assert_eq!(
        h.vault.get("linear", &principal().key()).await.unwrap(),
        Some(winner)
    );
    assert_eq!(requests.len(), 2);
    for request in requests {
        assert!(request.contains("refresh_token=old-refresh"));
    }
}

#[tokio::test]
async fn current_invalid_grant_retires_credentials_and_requires_fresh_sign_in() {
    let h = harness().await;
    let original = expired_generation(&h.server.uri());
    h.vault
        .put("linear", &principal().key(), &original, NOW)
        .await
        .unwrap();
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(ResponseTemplate::new(400).set_body_json(json!({"error":"invalid_grant"})))
        .mount(&h.server)
        .await;
    let result = h
        .broker
        .get_token(TokenRequest {
            principal: principal(),
            connection: ConnectionAuthorizationContext::default(),
        })
        .await;
    assert!(
        matches!(result, Err(ConnectionAuthError::Required(_))),
        "rejected stored generation must restart authorization: {result:?}"
    );
    let retired = h
        .vault
        .get("linear", &principal().key())
        .await
        .unwrap()
        .unwrap();
    assert!(retired.access_token.is_empty() && retired.refresh_token.is_none());
    assert_eq!(retired.authorization_server, original.authorization_server);
    let (_, resume) = h.broker.start(&principal(), HOOK_URL).await.unwrap();
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"access_token":"fresh-sign-in","token_type":"Bearer"})),
        )
        .with_priority(1)
        .mount(&h.server)
        .await;
    let token = h
        .broker
        .complete(
            &principal(),
            Some(&serde_json::to_value(resume).unwrap()),
            &callback(&[("code", "synthetic-new-code")]),
        )
        .await
        .unwrap();
    assert_eq!(token.access_token, "fresh-sign-in");
    let requests = h.server.received_requests().await.unwrap();
    let grants: Vec<_> = requests
        .iter()
        .filter(|r| r.url.path() == "/token")
        .map(|r| String::from_utf8_lossy(&r.body).into_owned())
        .collect();
    assert_eq!(grants.len(), 2);
    assert!(grants[0].contains("grant_type=refresh_token"));
    assert!(grants[1].contains("grant_type=authorization_code"));
}

#[path = "broker_refresh_restart_tests.rs"]
mod restart;

#[tokio::test]
async fn other_provider_errors_and_malformed_invalid_grant_preserve_generation() {
    for (status, body) in [
        (500, r#"{"error":"server_error"}"#),
        (400, r#"{"error":"invalid_client"}"#),
        (400, "invalid_grant"),
        (200, "not-json"),
    ] {
        let h = harness().await;
        let original = expired_generation(&h.server.uri());
        h.vault
            .put("linear", &principal().key(), &original, NOW)
            .await
            .unwrap();
        Mock::given(method("POST"))
            .and(path("/token"))
            .respond_with(ResponseTemplate::new(status).set_body_raw(body, "application/json"))
            .mount(&h.server)
            .await;
        assert!(h.broker.resolve_token(&principal()).await.is_err());
        assert_eq!(
            h.vault.get("linear", &principal().key()).await.unwrap(),
            Some(original)
        );
        assert_eq!(
            h.server
                .received_requests()
                .await
                .unwrap()
                .iter()
                .filter(|r| r.url.path() == "/token")
                .count(),
            1
        );
    }
}

#[path = "broker_callback_preservation_tests.rs"]
mod callback_preservation;

async fn bounded<F: std::future::Future>(future: F) -> F::Output {
    tokio::time::timeout(std::time::Duration::from_secs(5), future)
        .await
        .expect("OAuth fixture phase completed")
}

#[path = "broker_refresh_reread_tests.rs"]
mod reread;

#[path = "broker_refresh_success_tests.rs"]
mod success;
