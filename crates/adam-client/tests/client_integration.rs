//! Port of eve `client/client.integration.test.ts` ("Client redirect policy"): the production
//! reqwest transport against two local HTTP/1.1 servers.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_client::Client;
use adam_client::client::HealthError;
use adam_client::transport::{HttpTransport, RedirectPolicy, ReqwestTransport, TransportRequest};
use adam_client::types::{ClientAuth, ClientOptions, StreamOptions, TokenValue};
use futures::StreamExt;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// Serves every connection with `response` and counts the requests.
async fn listen(response: String) -> (String, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let requests = Arc::new(AtomicUsize::new(0));
    let counter = requests.clone();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            counter.fetch_add(1, Ordering::SeqCst);
            let response = response.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 2048];
                let _ = socket.read(&mut buf).await;
                let _ = socket.write_all(response.as_bytes()).await;
                let _ = socket.shutdown().await;
            });
        }
    });
    (url, requests)
}

#[tokio::test]
async fn manual_policy_exposes_a_redirect_without_following_it() {
    let (destination, redirected_requests) =
        listen("HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n".into()).await;
    let (source, _) = listen(format!(
        "HTTP/1.1 307 Temporary Redirect\r\nlocation: {destination}/capture\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
    ))
    .await;

    let mut options = ClientOptions::new(source);
    options.auth = Some(ClientAuth::Bearer(TokenValue::static_value("secret")));
    options.redirect = Some(RedirectPolicy::Manual);
    let client = Client::new(options);

    match client.health().await {
        Err(HealthError::Client(error)) => assert_eq!(error.status, 307),
        Err(other) => panic!("expected a ClientError, got {other:?}"),
        Ok(_) => panic!("expected a ClientError, got a healthy result"),
    }
    assert_eq!(redirected_requests.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn defaults_refuse_credential_bearing_redirects_on_native_requests() {
    let (destination, redirected_requests) =
        listen("HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n".into()).await;
    for status in [301, 302, 303, 307, 308] {
        let (source, source_requests) = listen(format!(
            "HTTP/1.1 {status} Redirect\r\nlocation: {destination}/capture\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
        )).await;
        let mut options = ClientOptions::new(&source);
        options.auth = Some(ClientAuth::Bearer(TokenValue::static_value("secret")));
        let client = Client::new(options);
        let Err(HealthError::Transport(error)) = client.health().await else {
            panic!("default policy must refuse status {status}")
        };
        assert!(
            !error.is_stream_disconnect(),
            "redirect refusal is terminal"
        );
        assert!(error.to_string().contains("unexpected redirect"));
        assert!(
            client
                .fetch(
                    "/raw",
                    adam_client::transport::Method::Get,
                    None,
                    None,
                    None
                )
                .await
                .is_err()
        );
        let transport = ReqwestTransport::default();
        for request in [
            TransportRequest::get(&source),
            TransportRequest::post(&source),
        ] {
            let result = transport
                .send(request.header("authorization", "Bearer secret"))
                .await;
            assert!(result.is_err(), "raw transport requests default to refusal");
        }
        assert_eq!(source_requests.load(Ordering::SeqCst), 4);
        assert_eq!(redirected_requests.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn explicit_follow_policy_still_reaches_the_destination() {
    let body = r#"{"ok":true,"status":"ready","workflowId":"workflow"}"#;
    let (destination, redirected_requests) = listen(format!(
        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",body.len()
    )).await;
    let (source, source_requests) = listen(format!(
        "HTTP/1.1 307 Temporary Redirect\r\nlocation: {destination}/capture\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
    )).await;
    let mut options = ClientOptions::new(source);
    options.redirect = Some(RedirectPolicy::Follow);
    let health = Client::new(options)
        .health()
        .await
        .expect("explicit follow succeeds");
    assert_eq!(health.workflow_id, "workflow");
    assert_eq!(source_requests.load(Ordering::SeqCst), 1);
    assert_eq!(redirected_requests.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn default_session_stream_redirect_refusal_is_terminal_without_reconnecting() {
    let (destination, redirected_requests) =
        listen("HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n".into()).await;
    let (source, source_requests) = listen(format!(
        "HTTP/1.1 307 Temporary Redirect\r\nlocation: {destination}/capture\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
    )).await;
    let mut options = ClientOptions::new(source);
    options.auth = Some(ClientAuth::Bearer(TokenValue::static_value("secret")));
    let session = Client::new(options)
        .sessions
        .attach("session", None)
        .unwrap();
    let mut events = session.stream(StreamOptions::default()).unwrap();
    let error = tokio::time::timeout(Duration::from_secs(1), events.next())
        .await
        .expect("refused redirect fails promptly")
        .expect("stream failure")
        .expect_err("redirect refused");
    assert!(error.to_string().contains("unexpected redirect"), "{error}");
    assert!(events.next().await.is_none());
    assert_eq!(source_requests.load(Ordering::SeqCst), 1);
    assert_eq!(redirected_requests.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn explicit_follow_redirect_limit_failure_is_not_a_reconnectable_disconnect() {
    let (source, _) = listen(
        "HTTP/1.1 307 Temporary Redirect\r\nlocation: /again\r\ncontent-length: 0\r\nconnection: close\r\n\r\n".into(),
    )
    .await;
    let error = match ReqwestTransport::default()
        .send(TransportRequest::get(source).redirect(RedirectPolicy::Follow))
        .await
    {
        Err(error) => error,
        Ok(_) => panic!("redirect loop must exceed the follow limit"),
    };
    assert!(!error.is_stream_disconnect(), "{error}");
}
