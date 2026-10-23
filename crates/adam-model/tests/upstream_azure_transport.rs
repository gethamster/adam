//! Auth providers resolve per request at the guarded Azure HTTP boundary.
use adam_definitions::{BoxFuture, context::CancelToken};
use adam_model::model::LanguageModel;
use adam_model::model_auth::protocol::{CredentialKind, DevelopmentModelCredential};
use adam_model::model_auth::transport::{ModelAuth, ModelCredentialSource};
use adam_model::providers::{AzureAuthentication, AzureOpenAiProvider, AzureProviderSettings};
use adam_model::{ModelError, ModelRequest, ModelResult};
use serde_json::json;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{header, method},
};

struct TokenSource {
    calls: AtomicUsize,
    refresh: bool,
    failure: bool,
}
impl ModelCredentialSource for TokenSource {
    fn resolve<'a>(
        &'a self,
        rejected: Option<&'a str>,
        _abort: Option<&'a CancelToken>,
    ) -> BoxFuture<'a, ModelResult<DevelopmentModelCredential>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            if self.failure {
                return Err(ModelError::other("PRIVATE-CREDENTIAL-SOURCE-ECHO"));
            }
            Ok(DevelopmentModelCredential::new(
                CredentialKind::ApiKey,
                if rejected.is_some() {
                    "refreshed-token"
                } else {
                    "initial-token"
                },
            ))
        })
    }
    fn retry_unauthorized(&self, _credential: &DevelopmentModelCredential) -> bool {
        self.refresh
    }
}
fn request() -> ModelRequest {
    let mut request = ModelRequest::new(vec![adam_protocol::ModelMessage::user_text("hello")]);
    request.provider_options = serde_json::from_value(json!({"azure":{"stream":false}})).unwrap();
    request
}
fn response() -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(json!({"id":"response-id","model":"returned-model","created_at":1,"status":"completed","output":[],"usage":{"input_tokens":2,"output_tokens":1}}))
}
fn provider(server: &MockServer, source: Arc<TokenSource>) -> AzureOpenAiProvider {
    AzureOpenAiProvider::new(
        AzureProviderSettings {
            base_url: Some(server.uri()),
            ..Default::default()
        },
        AzureAuthentication::EntraToken(ModelAuth::Source(source)),
    )
    .unwrap()
}

#[tokio::test]
async fn entra_source_resolves_per_request_and_explicit_authorization_skips_it() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(response())
        .mount(&server)
        .await;
    let source = Arc::new(TokenSource {
        calls: AtomicUsize::new(0),
        refresh: false,
        failure: false,
    });
    let model = provider(&server, source.clone())
        .responses("deployment", None)
        .unwrap();
    model.generate(request()).await.unwrap();
    model.generate(request()).await.unwrap();
    assert_eq!(source.calls.load(Ordering::SeqCst), 2);
    let mut explicit = request();
    explicit
        .headers
        .insert("authorization".into(), "Bearer supplied-token".into());
    model.generate(explicit).await.unwrap();
    assert_eq!(source.calls.load(Ordering::SeqCst), 2);
    let calls = server.received_requests().await.unwrap();
    assert_eq!(calls[0].headers["authorization"], "Bearer initial-token");
    assert_eq!(calls[2].headers["authorization"], "Bearer supplied-token");
    assert!(!calls[2].headers.contains_key("api-key"));
}

#[tokio::test]
async fn entra_unauthorized_refresh_is_one_bounded_replay() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(header("authorization", "Bearer initial-token"))
        .respond_with(ResponseTemplate::new(401))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(header("authorization", "Bearer refreshed-token"))
        .respond_with(response())
        .mount(&server)
        .await;
    let source = Arc::new(TokenSource {
        calls: AtomicUsize::new(0),
        refresh: true,
        failure: false,
    });
    provider(&server, source.clone())
        .responses("deployment", None)
        .unwrap()
        .generate(request())
        .await
        .unwrap();
    assert_eq!(source.calls.load(Ordering::SeqCst), 2);
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
}

#[tokio::test]
async fn credential_source_failures_and_pre_cancelled_calls_never_leak_or_send() {
    let server = MockServer::start().await;
    let source = Arc::new(TokenSource {
        calls: AtomicUsize::new(0),
        refresh: false,
        failure: true,
    });
    let model = provider(&server, source.clone())
        .responses("deployment", None)
        .unwrap();
    let error = model.generate(request()).await.unwrap_err();
    assert!(!format!("{error:?} {error}").contains("PRIVATE-CREDENTIAL-SOURCE-ECHO"));
    let abort = CancelToken::new();
    abort.cancel();
    let mut cancelled = request();
    cancelled.abort = Some(abort);
    assert!(matches!(
        model.generate(cancelled).await,
        Err(ModelError::Aborted)
    ));
    assert_eq!(source.calls.load(Ordering::SeqCst), 1);
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
#[allow(clippy::disallowed_methods)] // Local HTTP fixture deadline; never a durable workflow body.
async fn cancellation_interrupts_a_stalled_body_after_headers_for_every_api() {
    use futures::StreamExt;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    for api in [
        adam_model::providers::AzureApi::Responses,
        adam_model::providers::AzureApi::Chat,
        adam_model::providers::AzureApi::Completion,
    ] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut byte = [0; 1];
            while !request.ends_with(b"\r\n\r\n") {
                socket.read_exact(&mut byte).await.unwrap();
                request.push(byte[0]);
            }
            socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n").await.unwrap();
            socket.flush().await.unwrap();
            let _ = release_rx.await;
        });
        let provider = AzureOpenAiProvider::new(
            AzureProviderSettings {
                base_url: Some(format!("http://{address}")),
                ..Default::default()
            },
            AzureAuthentication::ApiKey(ModelAuth::from("key")),
        )
        .unwrap();
        let model = provider.create("deployment", None, api).unwrap();
        let abort = CancelToken::new();
        let mut req = request();
        req.provider_options = None;
        req.abort = Some(abort.clone());
        let mut stream = model.stream(req).await.unwrap();
        assert!(matches!(
            stream.next().await,
            Some(Ok(adam_model::ModelStreamPart::StreamStart { .. }))
        ));
        let pending = stream.next();
        futures::pin_mut!(pending);
        assert!(futures::poll!(&mut pending).is_pending());
        abort.cancel();
        let outcome = tokio::time::timeout(std::time::Duration::from_millis(200), pending).await;
        let _ = release_tx.send(());
        server.await.unwrap();
        assert!(
            matches!(outcome, Ok(Some(Err(ModelError::Aborted)))),
            "{api:?}: {outcome:?}"
        );
    }
}
