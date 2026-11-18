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

// Run loopback journeys in a real dev process; never mutate the shared test process env.
fn local_dev_child(test: &str) -> bool {
    if std::env::var("ADAM_CALLBACK_TEST_CHILD").as_deref() == Ok(test) {
        return false;
    }
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture"])
        .env("ADAM_CALLBACK_TEST_CHILD", test)
        .env("ADAM_DEV", "1")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    true
}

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
    if local_dev_child("session_callbacks_refuse_every_redirect_status") {
        return;
    }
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
    if local_dev_child("refusing_requests_still_deliver_a_plain_success") {
        return;
    }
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

#[tokio::test]
async fn production_callbacks_refuse_loopback_without_contacting_it() {
    const TEST: &str = "production_callbacks_refuse_loopback_without_contacting_it";
    if std::env::var("ADAM_CALLBACK_TEST_CHILD").as_deref() != Ok(TEST) {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", TEST, "--nocapture"])
            .env("ADAM_CALLBACK_TEST_CHILD", TEST)
            .env_remove("ADAM_DEV")
            .env_remove("EVE_DEV")
            .env_remove("VERCEL")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    let (callback, callback_server) = serve(ok_response()).await;
    let error = ReqwestRemoteHttp::default()
        .send(
            HttpRequest::post(format!("http://{callback}/eve/v1/callback/secret-token"))
                .for_callback(),
        )
        .await
        .unwrap_err();
    assert!(error.is_unsafe_destination());
    assert!(!error.to_string().contains("secret-token"));
    policy_failure_is_recorded_without_retry(format!(
        "http://{callback}/eve/v1/callback/secret-token"
    ))
    .await;
    assert_eq!(callback_server.await.unwrap(), 0);
}

async fn policy_failure_is_recorded_without_retry(url: String) {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use adam_definitions::BoxFuture;
    use adam_protocol::{JsonObject, JsonValue, TokenUsage};
    use adam_session::child_session_runtime::ChildSessionRuntime;
    use adam_session::child_session_steps::StepChildSessionRuntime;
    use adam_session::error::{SessionError, SessionResult};
    use adam_workflow::{Engine, EngineConfig, MemoryStore, WorkflowRegistry};

    struct CallbackRuntime {
        url: String,
        calls: AtomicUsize,
    }
    impl ChildSessionRuntime for CallbackRuntime {
        fn fire_session_callback<'a>(
            &'a self,
            _: &'a JsonObject,
            _: JsonValue,
            _: bool,
            _: Option<TokenUsage>,
        ) -> BoxFuture<'a, SessionResult<()>> {
            Box::pin(async move {
                self.calls.fetch_add(1, Ordering::SeqCst);
                post_session_callback_request(
                    &ReqwestRemoteHttp::default(),
                    &self.url,
                    &serde_json::json!({ "kind": "session.completed" }),
                    "Session",
                )
                .await
                .map_err(SessionError::message)
            })
        }
    }
    let runtime = Arc::new(CallbackRuntime {
        url,
        calls: AtomicUsize::new(0),
    });
    let registry = WorkflowRegistry::new();
    let callbacks = runtime.clone();
    registry.register_fn("callback-policy-test", move |ctx, _| {
        let callbacks = callbacks.clone();
        Box::pin(async move {
            let runtime = StepChildSessionRuntime::new(ctx, callbacks);
            let error = runtime
                .fire_session_callback(&JsonObject::new(), JsonValue::Null, false, None)
                .await
                .unwrap_err();
            Ok(serde_json::json!({"error":error.to_string()}))
        })
    });
    let engine = Engine::new(
        Arc::new(MemoryStore::new()),
        registry,
        EngineConfig::for_deployment("callback-policy-test"),
    );
    let run = engine
        .start("callback-policy-test", JsonValue::Null, Default::default())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), engine.drive(run.run_id()))
        .await
        .unwrap()
        .unwrap();
    let result = run.return_value().await.unwrap();
    assert!(
        result["error"]
            .as_str()
            .unwrap()
            .starts_with("Callback delivery refused:")
    );
    assert!(!result.to_string().contains("secret-token"));
    assert_eq!(
        runtime.calls.load(Ordering::SeqCst),
        1,
        "the durable step must not retry a policy refusal"
    );
}
