//! Callback requests refuse redirects, as eve's `postSessionCallbackRequest` (and task input
//! delivery) do with `redirect: "error"`: a validated callback host must not be able to
//! 3xx-bounce the framework to an internal or metadata address after the URL check passed.
//!
//! Driven through the real reqwest transport against local listeners: the callback host answers
//! with a redirect to a second listener, which must never be contacted.
#![allow(clippy::disallowed_methods)]

use std::net::SocketAddr;
use std::time::Duration;

use adam_subagents::callback_step::post_session_callback_request;
use adam_subagents::http::{HttpRequest, RemoteHttp, ReqwestRemoteHttp, UNEXPECTED_REDIRECT_ERROR};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// Serves `response` to every connection for a short window; returns how many connected.
async fn serve(response: String) -> (SocketAddr, tokio::task::JoinHandle<usize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let mut accepted = 0;
        while let Ok(Ok((mut socket, _))) =
            tokio::time::timeout(Duration::from_millis(500), listener.accept()).await
        {
            accepted += 1;
            let mut buffer = [0u8; 8192];
            let _ = socket.read(&mut buffer).await;
            let _ = socket.write_all(response.as_bytes()).await;
        }
        accepted
    });
    (address, handle)
}

fn ok_response() -> String {
    "HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok".to_string()
}

fn redirect_to(target: SocketAddr, status: u16) -> String {
    format!(
        "HTTP/1.1 {status} Redirect\r\nlocation: http://{target}/internal\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
    )
}

#[tokio::test]
async fn session_callbacks_refuse_every_redirect_status() {
    for status in [301, 302, 303, 307, 308] {
        let (internal, internal_server) = serve(ok_response()).await;
        let (callback, callback_server) = serve(redirect_to(internal, status)).await;
        let http = ReqwestRemoteHttp::default();

        let error = post_session_callback_request(
            &http,
            &format!("http://{callback}/eve/v1/callback/token"),
            &serde_json::json!({ "kind": "session.completed" }),
            "Session",
        )
        .await
        .unwrap_err();

        assert_eq!(error, UNEXPECTED_REDIRECT_ERROR, "status {status}");
        assert_eq!(callback_server.await.unwrap(), 1);
        assert_eq!(
            internal_server.await.unwrap(),
            0,
            "status {status}: the redirect target must never be requested"
        );
    }
}

#[tokio::test]
async fn refusing_requests_still_deliver_a_plain_success() {
    let (callback, callback_server) = serve(ok_response()).await;
    let http = ReqwestRemoteHttp::default();
    post_session_callback_request(
        &http,
        &format!("http://{callback}/eve/v1/callback/token"),
        &serde_json::json!({ "kind": "session.completed" }),
        "Session",
    )
    .await
    .unwrap();
    assert_eq!(callback_server.await.unwrap(), 1);
}

/// Remote agent dispatch is not a callback: eve's `fetch` there follows redirects, and so does
/// adam's default request.
#[tokio::test]
async fn non_callback_requests_keep_following_redirects() {
    let (target, target_server) = serve(ok_response()).await;
    let (origin, origin_server) = serve(redirect_to(target, 307)).await;
    let http = ReqwestRemoteHttp::default();
    let response = http
        .send(HttpRequest::post(format!("http://{origin}/eve/v1/session")))
        .await
        .unwrap();
    assert_eq!(response.status, 200);
    assert_eq!(origin_server.await.unwrap(), 1);
    assert_eq!(target_server.await.unwrap(), 1);
}
