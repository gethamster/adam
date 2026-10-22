//! Synthetic-only transport qualification for the additive native Mistral boundary.
#![allow(clippy::result_large_err)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use adam_definitions::{BoxFuture, context::CancelToken};
use adam_model::model_auth::protocol::{CredentialKind, DevelopmentModelCredential};
use adam_model::model_auth::transport::{ModelAuth, ModelCredentialSource};
use adam_model::providers::MistralChatModel;
use adam_model::{LanguageModel, ModelError, ModelRequest, ModelResult, ModelStreamPart};
use futures::StreamExt;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{header, method},
};

fn request() -> ModelRequest {
    ModelRequest::new(vec![])
}

#[tokio::test]
async fn redirects_never_forward_credentials_or_conversation() {
    let origin = MockServer::start().await;
    let foreign = MockServer::start().await;
    for status in [302, 307] {
        origin.reset().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(status).insert_header("location", foreign.uri()))
            .mount(&origin)
            .await;
        let model = MistralChatModel::new("model", "private-fixture")
            .with_base_url(origin.uri())
            .with_header("api-key", "extra-fixture");
        for stream in [false, true] {
            let error = if stream {
                model.stream(request()).await.err().unwrap()
            } else {
                model.generate_nonstream(request()).await.unwrap_err()
            };
            assert_eq!(error.status_code(), Some(status));
        }
        let calls = origin.received_requests().await.unwrap();
        assert_eq!(calls.len(), 2);
        assert_eq!(
            calls[0].headers.get("authorization").unwrap(),
            "Bearer private-fixture"
        );
        assert_eq!(calls[0].headers.get("api-key").unwrap(), "extra-fixture");
    }
    assert!(foreign.received_requests().await.unwrap().is_empty());
}

#[derive(Default)]
struct RotatingSource {
    calls: Mutex<Vec<Option<String>>>,
}

impl ModelCredentialSource for RotatingSource {
    fn resolve<'a>(
        &'a self,
        rejected: Option<&'a str>,
        _: Option<&'a CancelToken>,
    ) -> BoxFuture<'a, ModelResult<DevelopmentModelCredential>> {
        self.calls.lock().unwrap().push(rejected.map(str::to_owned));
        Box::pin(async move {
            Ok(DevelopmentModelCredential::new(
                CredentialKind::ApiKey,
                if rejected.is_some() {
                    "fresh-generation"
                } else {
                    "old-generation"
                },
            ))
        })
    }
    fn retry_unauthorized(&self, _: &DevelopmentModelCredential) -> bool {
        true
    }
}

struct MissingSource(bool);
impl ModelCredentialSource for MissingSource {
    fn resolve<'a>(
        &'a self,
        _: Option<&'a str>,
        _: Option<&'a CancelToken>,
    ) -> BoxFuture<'a, ModelResult<DevelopmentModelCredential>> {
        Box::pin(async move {
            if self.0 {
                Ok(DevelopmentModelCredential::new(CredentialKind::ApiKey, ""))
            } else {
                Err(ModelError::config("Synthetic source has no credential."))
            }
        })
    }
    fn retry_unauthorized(&self, _: &DevelopmentModelCredential) -> bool {
        true
    }
}

struct StalledSource {
    refresh: bool,
    ready: tokio::sync::Notify,
    calls: Mutex<Vec<Option<String>>>,
}
impl ModelCredentialSource for StalledSource {
    fn resolve<'a>(
        &'a self,
        rejected: Option<&'a str>,
        _: Option<&'a CancelToken>,
    ) -> BoxFuture<'a, ModelResult<DevelopmentModelCredential>> {
        self.calls.lock().unwrap().push(rejected.map(str::to_owned));
        Box::pin(async move {
            if !self.refresh || rejected.is_some() {
                self.ready.notify_one();
                // Deliberately ignores the supplied token: caller cancellation must still fence I/O.
                futures::future::pending().await
            } else {
                Ok(DevelopmentModelCredential::new(
                    CredentialKind::ApiKey,
                    "old-generation",
                ))
            }
        })
    }
    fn retry_unauthorized(&self, _: &DevelopmentModelCredential) -> bool {
        true
    }
}

#[allow(clippy::disallowed_methods)] // Local fixture deadline, outside any durable workflow body.
async fn assert_stalled_source_cancels(refresh: bool) {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(401))
        .mount(&server)
        .await;
    let source = Arc::new(StalledSource {
        refresh,
        ready: tokio::sync::Notify::new(),
        calls: Mutex::new(Vec::new()),
    });
    let token = CancelToken::new();
    let mut request = request();
    request.abort = Some(token.clone());
    let model = MistralChatModel::new("model", ModelAuth::Source(source.clone()))
        .with_base_url(server.uri());
    let mut task = tokio::spawn(async move { model.generate_nonstream(request).await });
    source.ready.notified().await;
    token.cancel();
    let result = tokio::time::timeout(Duration::from_secs(5), &mut task).await;
    if result.is_err() {
        task.abort();
        let _ = task.await;
    }
    assert!(
        matches!(result, Ok(Ok(Err(ModelError::Aborted)))),
        "ignoring-token credential source must not hold native cancellation"
    );
    assert_eq!(
        server.received_requests().await.unwrap().len(),
        usize::from(refresh)
    );
    assert_eq!(
        *source.calls.lock().unwrap(),
        if refresh {
            vec![None, Some("old-generation".into())]
        } else {
            vec![None]
        }
    );
}

#[tokio::test]
async fn initial_credential_source_ignoring_abort_cancels_without_sending() {
    assert_stalled_source_cancels(false).await;
}

#[tokio::test]
async fn refresh_credential_source_ignoring_abort_cancels_without_a_second_send() {
    assert_stalled_source_cancels(true).await;
}

#[tokio::test]
async fn missing_native_credentials_never_send_an_anonymous_request() {
    let server = MockServer::start().await;
    for auth in [
        ModelAuth::from(""),
        ModelAuth::from("   "),
        ModelAuth::Source(Arc::new(MissingSource(true))),
        ModelAuth::Source(Arc::new(MissingSource(false))),
    ] {
        let model = MistralChatModel::new("model", auth).with_base_url(server.uri());
        assert_eq!(
            model.generate_nonstream(request()).await.unwrap_err().tag(),
            "config"
        );
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn only_401_refreshes_once_with_rejected_generation_and_no_anonymous_retry() {
    let server = MockServer::start().await;
    for status in [401, 403, 429] {
        server.reset().await;
        let source = Arc::new(RotatingSource::default());
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(status)
                    .set_body_json(json!({"error":{"message":"synthetic"}})),
            )
            .mount(&server)
            .await;
        let model = MistralChatModel::new("model", ModelAuth::Source(source.clone()))
            .with_base_url(server.uri());
        assert_eq!(
            model
                .generate_nonstream(request())
                .await
                .unwrap_err()
                .status_code(),
            Some(status)
        );
        let calls = server.received_requests().await.unwrap();
        assert_eq!(calls.len(), if status == 401 { 2 } else { 1 });
        assert_eq!(
            calls[0].headers.get("authorization").unwrap(),
            "Bearer old-generation"
        );
        if status == 401 {
            assert_eq!(
                calls[1].headers.get("authorization").unwrap(),
                "Bearer fresh-generation"
            );
            assert_eq!(
                *source.calls.lock().unwrap(),
                vec![None, Some("old-generation".into())]
            );
        } else {
            assert_eq!(*source.calls.lock().unwrap(), vec![None]);
        }
    }
    server.reset().await;
    Mock::given(method("POST"))
        .and(header("authorization", "Bearer fixed-key"))
        .respond_with(ResponseTemplate::new(401))
        .mount(&server)
        .await;
    assert_eq!(
        MistralChatModel::new("model", "fixed-key")
            .with_base_url(server.uri())
            .generate_nonstream(request())
            .await
            .unwrap_err()
            .status_code(),
        Some(401)
    );
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
    server.reset().await;
    Mock::given(method("POST"))
        .and(header("authorization", "Bearer old-generation"))
        .respond_with(ResponseTemplate::new(401))
        .mount(&server)
        .await;
    Mock::given(method("POST")).and(header("authorization", "Bearer fresh-generation"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":4,"completion_tokens":2,"total_tokens":6}}))).mount(&server).await;
    let source = Arc::new(RotatingSource::default());
    let model = MistralChatModel::new("model", ModelAuth::Source(source.clone()))
        .with_base_url(server.uri());
    assert_eq!(
        model.generate_nonstream(request()).await.unwrap().text(),
        "ok"
    );
    assert_eq!(
        *source.calls.lock().unwrap(),
        vec![None, Some("old-generation".into())]
    );
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
}

#[tokio::test]
async fn error_projection_is_bounded_private_and_preserves_status_classification() {
    let server = MockServer::start().await;
    for (status, retryable) in [(400, false), (403, false), (429, true), (503, true)] {
        server.reset().await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(status)
                    .set_body_raw("private-fixture\n\u{1b}[31m".repeat(100_000), "text/plain"),
            )
            .mount(&server)
            .await;
        let error = MistralChatModel::new("model", "private-fixture")
            .with_base_url(server.uri())
            .generate_nonstream(request())
            .await
            .unwrap_err();
        assert_eq!(error.status_code(), Some(status));
        assert_eq!(error.is_retryable(), retryable);
        assert!(!format!("{error:?}").contains("private-fixture"));
        assert!(!format!("{error:?}").contains("31m"));
        match error {
            ModelError::ApiCall { body, message, .. } => {
                assert!(body.is_empty());
                assert!(message.len() < 200);
            }
            other => panic!("Unexpected error {other:?}"),
        }
    }
    server.reset().await;
    Mock::given(method("POST")).respond_with(ResponseTemplate::new(429).set_body_json(json!({"type":"error","error":{"code":"insufficient_quota","message":"private-fixture"}}))).mount(&server).await;
    let error = MistralChatModel::new("model", "private-fixture")
        .with_base_url(server.uri())
        .generate_nonstream(request())
        .await
        .unwrap_err();
    assert!(!error.is_retryable());
    assert!(!format!("{error:?}").contains("private-fixture"));
}

#[tokio::test]
async fn sanitized_error_data_preserves_exact_existing_quota_and_conflict_branches() {
    let server = MockServer::start().await;
    for (status, body, retryable) in [
        (
            429,
            json!({"error":{"code":"insufficient_quota","message":"private-fixture"}}),
            true,
        ),
        (
            429,
            json!({"type":"error","code":"insufficient_quota","message":"private-fixture"}),
            false,
        ),
        (
            429,
            json!({"type":"response.failed","response":{"error":{"type":"insufficient_quota","message":"private-fixture"}}}),
            false,
        ),
        (
            409,
            json!({"type":"error","error":{"message":"private-fixture"}}),
            true,
        ),
        (409, json!({"error":{"message":"private-fixture"}}), false),
    ] {
        server.reset().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(status).set_body_json(body))
            .mount(&server)
            .await;
        let error = MistralChatModel::new("model", "private-fixture")
            .with_base_url(server.uri())
            .generate_nonstream(request())
            .await
            .unwrap_err();
        assert_eq!(error.status_code(), Some(status));
        assert_eq!(error.is_retryable(), retryable);
        assert!(!format!("{error:?}").contains("private-fixture"));
    }
}

#[tokio::test]
async fn native_sse_error_events_cannot_echo_credentials_or_prompt_text() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            format!(
                "data: {}\n\n",
                json!({"error":{"message":"private-fixture\u{1b}[31m"}})
            ),
            "text/event-stream",
        ))
        .mount(&server)
        .await;
    let error = MistralChatModel::new("model", "private-fixture")
        .with_base_url(server.uri())
        .generate(request())
        .await
        .unwrap_err();
    assert!(!format!("{error:?}").contains("private-fixture"));
    assert!(matches!(error, ModelError::Parse{provider,..} if provider == "mistral.chat"));
}

/// One synthetic chunked response. Dropping the fixture also closes a deliberately stalled peer.
struct ChunkedFixture {
    url: String,
    flushed: Option<tokio::sync::oneshot::Receiver<()>>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for ChunkedFixture {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn chunked(status: u16, bytes: Vec<u8>, stalled: bool) -> ChunkedFixture {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (flushed, receiver) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        loop {
            let mut chunk = [0; 4096];
            let read = socket.read(&mut chunk).await.unwrap();
            assert!(read > 0);
            request.extend_from_slice(&chunk[..read]);
            if let Some(end) = request.windows(4).position(|bytes| bytes == b"\r\n\r\n") {
                let headers = String::from_utf8_lossy(&request[..end]).to_ascii_lowercase();
                let length: usize = headers
                    .lines()
                    .find_map(|line| line.strip_prefix("content-length: "))
                    .unwrap_or("0")
                    .trim()
                    .parse()
                    .unwrap();
                if request.len() >= end + 4 + length {
                    break;
                }
            }
        }
        socket.write_all(format!("HTTP/1.1 {status} Fixture\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:x}\r\n", bytes.len()).as_bytes()).await.unwrap();
        socket.write_all(&bytes).await.unwrap();
        socket.write_all(b"\r\n").await.unwrap();
        socket.flush().await.unwrap();
        let _ = flushed.send(());
        if stalled {
            futures::future::pending::<()>().await;
        } else {
            socket.write_all(b"0\r\n\r\n").await.unwrap();
        }
    });
    ChunkedFixture {
        url,
        flushed: Some(receiver),
        task,
    }
}

#[tokio::test]
#[allow(clippy::disallowed_methods)] // Real local HTTP deadlines, outside a durable workflow body.
async fn stalled_error_and_incomplete_sse_reads_observe_cancellation() {
    for status in [200, 429] {
        let mut fixture = chunked(status, b"data: {\"unfinished\":".to_vec(), true).await;
        let token = CancelToken::new();
        let mut request = request();
        request.abort = Some(token.clone());
        let model = MistralChatModel::new("model", "fixture").with_base_url(&fixture.url);
        let task = tokio::spawn(async move { model.generate(request).await });
        fixture.flushed.take().unwrap().await.unwrap();
        // Ensure the request has had a chance to reach the stalled body read. Cancelling
        // immediately on the server's flush can instead win the initial send select.
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!task.is_finished());
        token.cancel();
        let result = tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("cancel must interrupt stalled body read")
            .unwrap();
        assert!(matches!(result, Err(ModelError::Aborted)));
    }
}

#[tokio::test]
#[allow(clippy::disallowed_methods)] // Real local HTTP deadlines, outside a durable workflow body.
async fn oversized_incomplete_line_and_multiline_event_fail_before_more_body_bytes() {
    for multiline in [false, true] {
        let bytes = if multiline {
            format!("data: {}\n", "x".repeat(16_384))
                .repeat(80)
                .into_bytes()
        } else {
            format!("data: {}", "x".repeat(1024 * 1024 + 1)).into_bytes()
        };
        let fixture = chunked(200, bytes, true).await;
        let model = MistralChatModel::new("model", "fixture").with_base_url(&fixture.url);
        let result = tokio::time::timeout(Duration::from_secs(5), model.generate(request()))
            .await
            .expect("oversized pending event must fail before EOF");
        assert!(
            matches!(result, Err(ModelError::Parse{provider,message}) if provider == "mistral.chat" && message.contains("SSE event exceeds"))
        );
    }
}

#[tokio::test]
async fn malformed_and_interrupted_sse_never_mint_verified_terminal_usage() {
    for suffix in ["data: {broken}\n\n", "data: {\"unfinished\":", ""] {
        let body = format!(
            "data: {}\n\n{suffix}",
            json!({"choices":[{"index":0,"delta":{"content":"partial"},"finish_reason":"stop"}],"usage":{"prompt_tokens":4,"completion_tokens":2,"total_tokens":6}})
        );
        let fixture = chunked(200, body.into_bytes(), false).await;
        let model = MistralChatModel::new("model", "fixture").with_base_url(&fixture.url);
        let parts: Vec<_> = model.stream(request()).await.unwrap().collect().await;
        assert!(
            !parts
                .iter()
                .filter_map(|part| part.as_ref().ok())
                .any(|part| model.verified_terminal_usage(part).is_some())
        );
        if !suffix.is_empty() {
            assert!(parts.iter().any(Result::is_err));
        } else {
            assert!(
                parts
                    .iter()
                    .any(|part| matches!(part, Ok(ModelStreamPart::Finish { .. })))
            );
        }
    }
}

#[tokio::test]
async fn malformed_native_shapes_after_a_valid_receipt_cannot_certify_prior_usage() {
    let server = MockServer::start().await;
    for malformed in [
        Value::Null,
        json!([]),
        json!({"choices":"malformed"}),
        json!({"choices":[null]}),
        json!({"choices":[{"index":0,"delta":"malformed"}]}),
        json!({"choices":[{"index":0,"delta":{},"finish_reason":42}]}),
        json!({"choices":[],"model":42}),
        json!({"choices":[{"index":0,"delta":{"role":"tool"}}]}),
        json!({"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"unexpected","function":{"name":42,"arguments":"{}"}}]}}]}),
    ] {
        server.reset().await;
        let valid = json!({"choices":[{"index":0,"delta":{"content":"partial"},"finish_reason":"stop"}],"usage":{"prompt_tokens":4,"completion_tokens":2,"total_tokens":6}});
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(
                format!("data: {valid}\n\ndata: {malformed}\n\ndata: [DONE]\n\n"),
                "text/event-stream",
            ))
            .mount(&server)
            .await;
        let model = MistralChatModel::new("model", "fixture").with_base_url(server.uri());
        let parts: Vec<_> = model.stream(request()).await.unwrap().collect().await;
        assert!(
            parts
                .iter()
                .any(|part| matches!(part, Err(ModelError::Parse { .. })))
        );
        assert!(
            !parts
                .iter()
                .filter_map(|part| part.as_ref().ok())
                .any(|part| model.verified_terminal_usage(part).is_some())
        );
    }
}

#[tokio::test]
async fn malformed_native_json_finish_is_an_error_before_terminal_projection() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"partial"},"finish_reason":42}],
            "usage":{"prompt_tokens":4,"completion_tokens":2,"total_tokens":6}
        })))
        .mount(&server)
        .await;
    let result = MistralChatModel::new("model", "fixture")
        .with_base_url(server.uri())
        .generate_nonstream(request())
        .await;
    assert!(matches!(result, Err(ModelError::Parse{provider,..}) if provider == "mistral.chat"));
}

#[tokio::test]
async fn only_valid_terminal_native_receipts_authorize_observed_usage() {
    let server = MockServer::start().await;
    for (usage, done, verified) in [
        (
            json!({"prompt_tokens":4,"completion_tokens":2,"total_tokens":6}),
            true,
            true,
        ),
        (
            json!({"prompt_tokens":4,"completion_tokens":-1,"total_tokens":3}),
            true,
            false,
        ),
        (
            json!({"prompt_tokens":4,"completion_tokens":2,"total_tokens":6}),
            false,
            false,
        ),
        (Value::Null, true, false),
    ] {
        server.reset().await;
        let receipt = json!({"choices":[{"index":0,"delta":{"content":"answer"},"finish_reason":"stop"}],"usage":usage,"adam.verifiedTerminalUsage":true});
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(
                format!(
                    "data: {receipt}\n\n{}",
                    if done { "data: [DONE]\n\n" } else { "" }
                ),
                "text/event-stream",
            ))
            .mount(&server)
            .await;
        let model = MistralChatModel::new("model", "fixture").with_base_url(server.uri());
        let parts: Vec<_> = model
            .stream(request())
            .await
            .unwrap()
            .map(Result::unwrap)
            .collect()
            .await;
        assert_eq!(
            parts
                .iter()
                .filter_map(|p| model.verified_terminal_usage(p))
                .count(),
            usize::from(verified)
        );
        assert!(!model.supports_strict_token_budget());
    }
}
