//! Port of eve `client/client.integration.test.ts` ("Client redirect policy"): the production
//! reqwest transport against two local HTTP/1.1 servers.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_client::Client;
use adam_client::client::HealthError;
use adam_client::transport::RedirectPolicy;
use adam_client::types::{ClientAuth, ClientOptions, TokenValue};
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
async fn does_not_follow_a_credential_bearing_redirect_to_another_origin() {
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
