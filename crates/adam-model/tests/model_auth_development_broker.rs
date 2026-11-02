//! Port of `internal/model-auth/development-broker.integration.test.ts` (and the header cases of
//! `internal/model-auth/transport.test.ts`): a real loopback control plane serving
//! `handle_development_model_credential_request`, workers reading through it, and provider
//! requests captured by a mock upstream.
//!
//! Also covers `internal/model-auth/providers.integration.test.ts` and
//! `internal/model-auth/development-broker-session.integration.test.ts`, hand-checked against
//! adam's architecture (a dev-broker-backed `DirectKeySource`/`LocalGatewaySource` rather than
//! eve's stored-secret/global-`fetch`-mock path, but behaviorally equivalent):
//! - "routes the public %s helper to its direct endpoint without exposing keys in the body" ~
//!   `uses_host_owned_keys_only_in_provider_headers`;
//! - "sends account credentials and the project team to Gateway, then refreshes once on
//!   rejection" ~
//!   `sends_account_credentials_and_the_project_team_to_gateway_then_refreshes_once_on_rejection`;
//! - "streams the first response with a newly saved connection" (an OpenAI Responses SSE parse) ~
//!   `openai_responses.rs`'s `parses_stream` for the event parsing, plus
//!   `uses_host_owned_keys_only_in_provider_headers` for the broker-resolved-connection half;
//! - "shares the access token returned by OAuth without refreshing it in the runtime" ~
//!   `reads_current_host_credentials_and_teams_without_restarting_workers` (workers read a live
//!   host session without restarting) plus `store.rs`'s
//!   `stores_only_refresh_credentials_keeping_large_access_tokens_in_memory` (the persisted secret
//!   never carries the access token, only the refresh token/team).

#![allow(clippy::result_large_err)]

use std::convert::Infallible;
use std::sync::Arc;

use adam_definitions::BoxFuture;
use adam_definitions::context::CancelToken;
use adam_model::evaluate::{EvaluateInput, EvaluationQuestion};
use adam_model::model_auth::broker_client::read_development_model_credential;
use adam_model::model_auth::broker_server::{
    BrokerRequest, DevelopmentCredentialSources, handle_development_model_credential_request,
};
use adam_model::model_auth::chatgpt::{ChatGptToken, CodexModel, TokenReason};
use adam_model::model_auth::gateway_credential::ModelAuthContext;
use adam_model::model_auth::store::{MemoryModelSecretStore, ModelKeyProvider, ModelSecrets};
use adam_model::model_auth::transport::{
    ChatGptSource, DirectKeySource, LocalGatewaySource, ModelAuth,
};
use adam_model::model_auth::{
    CredentialKind, DEVELOPMENT_MODEL_CREDENTIAL_ROUTE, DEVELOPMENT_MODEL_REJECTED_HEADER,
    DEVELOPMENT_WORKFLOW_TRANSPORT_HEADER, DevelopmentModelCredential, DevelopmentModelProvider,
    ModelAuthEnv, ModelAuthError, ModelAuthResult, token_sha256_hex,
};
use adam_model::providers::{
    AnthropicModel, GatewayEvaluationModel, GatewayModel, OpenAiResponsesModel,
};
use adam_model::{LanguageModel, ModelError, ModelRequest};
use adam_protocol::ModelMessage;
use bytes::Bytes;
use futures::StreamExt;
use http_body_util::Full;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use indexmap::IndexMap;
use parking_lot::Mutex;
use serde_json::json;
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, ResponseTemplate};

const SECRET: &str = "fixture-transport-secret-that-is-not-a-model-token";

#[derive(Default)]
struct Mocks {
    environment: Mutex<usize>,
    gateway: Mutex<Vec<ModelAuthResult<DevelopmentModelCredential>>>,
    gateway_default: Mutex<Option<ModelAuthResult<DevelopmentModelCredential>>>,
    gateway_calls: Mutex<Vec<Option<String>>>,
    key_calls: Mutex<usize>,
    key_providers: Mutex<Vec<ModelKeyProvider>>,
    chatgpt: Mutex<Vec<ChatGptToken>>,
    chatgpt_calls: Mutex<Vec<TokenReason>>,
    requests: Mutex<Vec<(String, Option<String>)>>,
}

impl Mocks {
    fn set_gateway(&self, credential: DevelopmentModelCredential) {
        *self.gateway_default.lock() = Some(Ok(credential));
    }
}

fn oauth(token: &str, team: Option<(&str, &str)>) -> DevelopmentModelCredential {
    DevelopmentModelCredential {
        kind: CredentialKind::Oauth,
        token: token.into(),
        team_id: team.map(|(id, _)| id.into()),
        team_name: team.map(|(_, name)| name.into()),
        account_id: None,
        account_label: None,
    }
}

struct Sources(Arc<Mocks>);

impl DevelopmentCredentialSources for Sources {
    fn load_environment(&self) -> ModelAuthContext {
        *self.0.environment.lock() += 1;
        ModelAuthContext::new(
            ModelAuthEnv::from_map::<&str, &str>([]),
            Arc::new(ModelSecrets::new(Arc::new(MemoryModelSecretStore::new()))),
        )
    }
    fn gateway<'a>(
        &'a self,
        _ctx: &'a ModelAuthContext,
        rejected_token: Option<&'a str>,
    ) -> BoxFuture<'a, ModelAuthResult<DevelopmentModelCredential>> {
        self.0
            .gateway_calls
            .lock()
            .push(rejected_token.map(str::to_string));
        let next = {
            let mut queue = self.0.gateway.lock();
            if queue.is_empty() {
                self.0
                    .gateway_default
                    .lock()
                    .clone()
                    .expect("a gateway credential")
            } else {
                queue.remove(0)
            }
        };
        Box::pin(async move { next })
    }
    fn api_key<'a>(
        &'a self,
        _ctx: &'a ModelAuthContext,
        provider: ModelKeyProvider,
    ) -> BoxFuture<'a, ModelAuthResult<String>> {
        *self.0.key_calls.lock() += 1;
        self.0.key_providers.lock().push(provider);
        Box::pin(async { Ok("key-token".to_string()) })
    }
    fn chatgpt(&self, reason: TokenReason) -> BoxFuture<'_, ModelAuthResult<ChatGptToken>> {
        self.0.chatgpt_calls.lock().push(reason);
        let next = {
            let mut queue = self.0.chatgpt.lock();
            if queue.len() > 1 {
                queue.remove(0)
            } else {
                queue[0].clone()
            }
        };
        Box::pin(async move { Ok(next) })
    }
}

/// Starts the host control plane; returns its origin.
async fn host(mocks: Arc<Mocks>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let sources: Arc<dyn DevelopmentCredentialSources> = Arc::new(Sources(mocks.clone()));
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                continue;
            };
            let sources = sources.clone();
            let mocks = mocks.clone();
            tokio::spawn(async move {
                let service = service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
                    let sources = sources.clone();
                    let mocks = mocks.clone();
                    async move {
                        let path = request.uri().path().to_string();
                        let query = request.uri().query().map(str::to_string);
                        let rejected = request
                            .headers()
                            .get(DEVELOPMENT_MODEL_REJECTED_HEADER)
                            .and_then(|value| value.to_str().ok())
                            .map(str::to_string);
                        mocks
                            .requests
                            .lock()
                            .push((request.uri().to_string(), rejected));
                        let headers = request.headers().clone();
                        let header = move |name: &str| {
                            headers
                                .get(name)
                                .and_then(|value| value.to_str().ok())
                                .map(str::to_string)
                        };
                        let broker_request = BrokerRequest {
                            method: request.method().as_str(),
                            path: &path,
                            query: query.as_deref(),
                            header: &header,
                        };
                        let response = handle_development_model_credential_request(
                            &broker_request,
                            SECRET,
                            &sources,
                        )
                        .await;
                        let (status, body) = match response {
                            Some(response) => (response.status, response.body.to_string()),
                            None => (404, String::new()),
                        };
                        Ok::<_, Infallible>(
                            hyper::Response::builder()
                                .status(status)
                                .header("cache-control", "no-store")
                                .body(Full::new(Bytes::from(body)))
                                .unwrap(),
                        )
                    }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    origin
}

fn worker_env(origin: &str) -> ModelAuthEnv {
    ModelAuthEnv::from_map([
        ("EVE_DEV", "1"),
        ("EVE_DEV_CONTROL_URL", origin),
        ("EVE_DEV_WORKFLOW_TRANSPORT_SECRET", SECRET),
    ])
}

fn worker_ctx(origin: &str) -> ModelAuthContext {
    ModelAuthContext::new(
        worker_env(origin),
        Arc::new(ModelSecrets::new(Arc::new(MemoryModelSecretStore::new()))),
    )
}

async fn setup() -> (Arc<Mocks>, String) {
    let mocks = Arc::new(Mocks::default());
    mocks.set_gateway(oauth("account-token", Some(("team_a", "alice"))));
    *mocks.chatgpt.lock() = vec![ChatGptToken {
        account_id: Some("account-a".into()),
        ..ChatGptToken::new("chatgpt-token")
    }];
    let origin = host(mocks.clone()).await;
    (mocks, origin)
}

async fn direct(origin: &str, secret_header: Option<&str>, query: &str) -> (u16, String) {
    let mut request = reqwest::Client::new().get(format!(
        "{origin}{DEVELOPMENT_MODEL_CREDENTIAL_ROUTE}?{query}"
    ));
    if let Some(secret) = secret_header {
        request = request.header(DEVELOPMENT_WORKFLOW_TRANSPORT_HEADER, secret);
    }
    let response = request.send().await.unwrap();
    let status = response.status().as_u16();
    assert_eq!(response.headers().get("cache-control").unwrap(), "no-store");
    (status, response.text().await.unwrap())
}

/// "rejects unauthenticated and invalid requests before reading any credentials"
#[tokio::test]
async fn rejects_unauthenticated_and_invalid_requests_before_reading_any_credentials() {
    let (mocks, origin) = setup().await;
    for secret in [None, Some("wrong")] {
        let (status, body) = direct(&origin, secret, "provider=gateway").await;
        assert_eq!(status, 401);
        assert!(!body.contains("account-token"));
    }
    for provider in ["", "arbitrary-secret"] {
        let (status, _) = direct(&origin, Some(SECRET), &format!("provider={provider}")).await;
        assert_eq!(status, 400);
    }
    assert_eq!(*mocks.environment.lock(), 0);
    assert!(mocks.gateway_calls.lock().is_empty());
    assert_eq!(*mocks.key_calls.lock(), 0);
}

#[tokio::test]
async fn router_broker_requests_select_separate_provider_credentials() {
    let (mocks, origin) = setup().await;
    let env = worker_env(&origin);
    for provider in [
        DevelopmentModelProvider::OpenRouter,
        DevelopmentModelProvider::Tuara,
    ] {
        let credential = read_development_model_credential(&env, provider, None, None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(credential.kind, CredentialKind::ApiKey);
    }
    assert_eq!(
        *mocks.key_providers.lock(),
        vec![ModelKeyProvider::OpenRouter, ModelKeyProvider::Tuara]
    );
    assert!(mocks.gateway_calls.lock().is_empty());
}

/// "reads current host credentials and teams without restarting workers"
#[tokio::test]
async fn reads_current_host_credentials_and_teams_without_restarting_workers() {
    let (mocks, origin) = setup().await;
    let env = worker_env(&origin);
    let first =
        read_development_model_credential(&env, DevelopmentModelProvider::Gateway, None, None)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(first.token, "account-token");
    assert_eq!(first.team_name.as_deref(), Some("alice"));
    mocks.set_gateway(oauth("account-token", Some(("team_b", "bob"))));
    let second =
        read_development_model_credential(&env, DevelopmentModelProvider::Gateway, None, None)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(second.team_id.as_deref(), Some("team_b"));
    assert_eq!(second.team_name.as_deref(), Some("bob"));
    assert_eq!(mocks.gateway_calls.lock().clone(), [None, None]);
    assert_eq!(*mocks.environment.lock(), 2);
}

/// "refreshes only the rejected token and never puts tokens in URLs"
#[tokio::test]
async fn refreshes_only_the_rejected_token_and_never_puts_tokens_in_urls() {
    let (mocks, origin) = setup().await;
    *mocks.gateway.lock() = vec![Ok(oauth("old-token", None))];
    mocks.set_gateway(oauth("new-token", None));
    let env = worker_env(&origin);
    let credential = read_development_model_credential(
        &env,
        DevelopmentModelProvider::Gateway,
        Some("old-token"),
        None,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(credential.token, "new-token");
    assert_eq!(
        mocks.gateway_calls.lock().clone(),
        [None, Some("old-token".to_string())]
    );
    let requests = mocks.requests.lock().clone();
    assert_eq!(
        requests[0].1.as_deref(),
        Some(token_sha256_hex("old-token").as_str())
    );
    assert!(!requests[0].0.contains("old-token"));
    read_development_model_credential(
        &env,
        DevelopmentModelProvider::Gateway,
        Some("old-token"),
        None,
    )
    .await
    .unwrap();
    assert_eq!(mocks.gateway_calls.lock().len(), 3);
}

fn hello() -> ModelRequest {
    ModelRequest {
        messages: vec![ModelMessage::user_text("Hello")],
        ..ModelRequest::default()
    }
}

async fn drain(model: &dyn LanguageModel) -> Result<String, ModelError> {
    let mut stream = model.stream(hello()).await?;
    let mut text = String::new();
    while let Some(part) = stream.next().await {
        if let Ok(adam_model::ModelStreamPart::TextDelta { delta, .. }) = part {
            text.push_str(&delta);
        }
    }
    Ok(text)
}

fn anthropic_sse() -> ResponseTemplate {
    ResponseTemplate::new(200)
        .insert_header("content-type", "text/event-stream")
        .set_body_string(
            "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"m\",\"model\":\"fixture\",\"usage\":{\"input_tokens\":1,\"output_tokens\":0}}}\n\nevent: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
        )
}

fn responses_sse() -> ResponseTemplate {
    ResponseTemplate::new(200)
        .insert_header("content-type", "text/event-stream")
        .set_body_string(
            "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}}\n\n",
        )
}

fn chat_sse(text: &str) -> ResponseTemplate {
    ResponseTemplate::new(200)
        .insert_header("content-type", "text/event-stream")
        .set_body_string(format!(
            "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
            json!({ "id": "c", "choices": [{ "index": 0, "delta": { "content": text } }] }),
            json!({ "id": "c", "choices": [{ "index": 0, "delta": {}, "finish_reason": "stop" }] }),
        ))
}

/// "uses host-owned %s keys only in provider headers"
#[tokio::test]
async fn uses_host_owned_keys_only_in_provider_headers() {
    let (_, origin) = setup().await;
    for provider in [ModelKeyProvider::OpenAi, ModelKeyProvider::Anthropic] {
        let upstream = MockServer::start().await;
        let template = if provider == ModelKeyProvider::OpenAi {
            responses_sse()
        } else {
            anthropic_sse()
        };
        Mock::given(method("POST"))
            .respond_with(template)
            .mount(&upstream)
            .await;
        let auth = ModelAuth::Source(Arc::new(DirectKeySource {
            provider,
            ctx: Some(worker_ctx(&origin)),
        }));
        let model: Box<dyn LanguageModel> = if provider == ModelKeyProvider::OpenAi {
            Box::new(OpenAiResponsesModel::new("fixture", auth).with_base_url(upstream.uri()))
        } else {
            Box::new(AnthropicModel::new("fixture", auth).with_base_url(upstream.uri()))
        };
        drain(model.as_ref()).await.unwrap();
        let received = upstream.received_requests().await.unwrap();
        let request = &received[0];
        let (name, expected) = if provider == ModelKeyProvider::OpenAi {
            ("authorization", "Bearer key-token")
        } else {
            ("x-api-key", "key-token")
        };
        assert_eq!(request.headers.get(name).unwrap(), expected);
        assert!(
            !request
                .headers
                .contains_key(DEVELOPMENT_WORKFLOW_TRANSPORT_HEADER)
        );
        assert!(!String::from_utf8_lossy(&request.body).contains("key-token"));
    }
}

/// "shares the host ChatGPT broker for requests and rejected-token refresh"
#[tokio::test]
async fn shares_the_host_chatgpt_broker_for_requests_and_rejected_token_refresh() {
    let (mocks, origin) = setup().await;
    *mocks.chatgpt.lock() = vec![
        ChatGptToken {
            account_id: Some("alice".into()),
            ..ChatGptToken::new("old-token")
        },
        ChatGptToken {
            account_id: Some("alice".into()),
            ..ChatGptToken::new("old-token")
        },
        ChatGptToken {
            account_id: Some("bob".into()),
            ..ChatGptToken::new("new-token")
        },
    ];
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(401))
        .up_to_n_times(1)
        .mount(&upstream)
        .await;
    Mock::given(method("POST"))
        .respond_with(responses_sse())
        .mount(&upstream)
        .await;
    let model = CodexModel::new("gpt-5.6-sol")
        .unwrap()
        .with_endpoint(format!("{}/backend-api/codex/responses", upstream.uri()))
        .with_auth(ModelAuth::Source(Arc::new(ChatGptSource {
            broker: None,
            ctx: Some(worker_ctx(&origin)),
        })));
    drain(&model).await.unwrap();
    assert_eq!(
        mocks.chatgpt_calls.lock().clone(),
        [
            TokenReason::Request,
            TokenReason::Request,
            TokenReason::Rejected
        ]
    );
    let received = upstream.received_requests().await.unwrap();
    assert_eq!(
        received[1].headers.get("authorization").unwrap(),
        "Bearer new-token"
    );
    assert_eq!(
        received[1].headers.get("ChatGPT-Account-Id").unwrap(),
        "bob"
    );
}

/// "keeps broker failures actionable without exposing resolver errors"
#[tokio::test]
async fn keeps_broker_failures_actionable_without_exposing_resolver_errors() {
    let (mocks, origin) = setup().await;
    *mocks.gateway_default.lock() = Some(Err(ModelAuthError::message("secret-provider-response")));
    let error = read_development_model_credential(
        &worker_env(&origin),
        DevelopmentModelProvider::Gateway,
        None,
        None,
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("Run /login"), "{error}");
    let (status, body) = direct(&origin, Some(SECRET), "provider=gateway").await;
    assert_eq!(status, 503);
    assert!(!body.contains("secret-provider-response"));
}

/// "never contacts the broker in deployment or sends its secret to a remote URL"
#[tokio::test]
async fn never_contacts_the_broker_in_deployment_or_sends_its_secret_to_a_remote_url() {
    let (mocks, origin) = setup().await;
    let deployed = ModelAuthEnv::from_map([
        ("EVE_DEV", ""),
        ("EVE_DEV_CONTROL_URL", origin.as_str()),
        ("EVE_DEV_WORKFLOW_TRANSPORT_SECRET", SECRET),
    ]);
    assert!(
        read_development_model_credential(&deployed, DevelopmentModelProvider::Gateway, None, None)
            .await
            .unwrap()
            .is_none()
    );
    let remote = ModelAuthEnv::from_map([
        ("EVE_DEV", "1"),
        ("EVE_DEV_CONTROL_URL", "https://example.com"),
        ("EVE_DEV_WORKFLOW_TRANSPORT_SECRET", SECRET),
    ]);
    let error =
        read_development_model_credential(&remote, DevelopmentModelProvider::Gateway, None, None)
            .await
            .unwrap_err();
    assert!(error.to_string().contains("Restart adam dev"), "{error}");
    assert!(mocks.requests.lock().is_empty());
}

/// "streams through the same Gateway model after switching teams and then to a key"
#[tokio::test]
async fn streams_through_the_same_gateway_model_after_switching_teams_and_then_to_a_key() {
    let (mocks, origin) = setup().await;
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(chat_sse("Hello Alice."))
        .mount(&upstream)
        .await;
    let model = GatewayModel::new(
        "openai/gpt-5.6-luna-fast",
        ModelAuth::Source(Arc::new(LocalGatewaySource {
            ctx: Some(worker_ctx(&origin)),
        })),
        format!("{}/v1", upstream.uri()),
    );
    assert!(!format!("{model:?}").contains("account-token"));
    assert!(mocks.gateway_calls.lock().is_empty());
    let connections = [
        oauth("account-token", Some(("team_a", "alice"))),
        oauth("account-token", Some(("team_b", "bob"))),
        DevelopmentModelCredential::new(CredentialKind::ApiKey, "gateway-key"),
    ];
    for (index, connection) in connections.iter().enumerate() {
        mocks.set_gateway(connection.clone());
        assert_eq!(drain(&model).await.unwrap(), "Hello Alice.");
        let received = upstream.received_requests().await.unwrap();
        let request = &received[index];
        assert_eq!(
            request.headers.get("authorization").unwrap(),
            format!("Bearer {}", connection.token).as_str()
        );
        assert_eq!(
            request
                .headers
                .get("x-vercel-ai-gateway-team")
                .map(|value| value.to_str().unwrap().to_string()),
            connection.team_id
        );
        assert!(
            !request
                .headers
                .contains_key(DEVELOPMENT_WORKFLOW_TRANSPORT_HEADER)
        );
        assert!(!String::from_utf8_lossy(&request.body).contains(&connection.token));
    }
}

/// Port of `internal/model-auth/providers.integration.test.ts`'s "sends account credentials and
/// the project team to Gateway, then refreshes once on rejection". eve's mock upstream rejects
/// both attempts with a 401 and asserts the call is made exactly twice, with the second bearer
/// token refreshed and the team header held constant across both; this exercises the same
/// generic once-only 401 retry (`transport::send_authenticated`) that
/// `shares_the_host_chatgpt_broker_for_requests_and_rejected_token_refresh` proves for ChatGPT,
/// through `LocalGatewaySource` instead.
#[tokio::test]
async fn sends_account_credentials_and_the_project_team_to_gateway_then_refreshes_once_on_rejection()
 {
    let (mocks, origin) = setup().await;
    *mocks.gateway.lock() = vec![Ok(oauth("old-token", Some(("team_project", "proj"))))];
    mocks.set_gateway(oauth("new-token", Some(("team_project", "proj"))));
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(401))
        .mount(&upstream)
        .await;
    let model = GatewayModel::new(
        "openai/gpt-5.6-luna-fast",
        ModelAuth::Source(Arc::new(LocalGatewaySource {
            ctx: Some(worker_ctx(&origin)),
        })),
        format!("{}/v1", upstream.uri()),
    );

    assert!(drain(&model).await.is_err());

    let received = upstream.received_requests().await.unwrap();
    assert_eq!(received.len(), 2, "exactly one retry after the rejection");
    assert_eq!(
        received[0].headers.get("authorization").unwrap(),
        "Bearer old-token"
    );
    assert_eq!(
        received[1].headers.get("authorization").unwrap(),
        "Bearer new-token"
    );
    for request in &received {
        assert_eq!(
            request.headers.get("x-vercel-ai-gateway-team").unwrap(),
            "team_project"
        );
        let body = String::from_utf8_lossy(&request.body);
        assert!(!body.contains("old-token") && !body.contains("new-token"));
    }
}

/// "evaluates through the Gateway connection selected by /login"
#[tokio::test]
async fn evaluates_through_the_gateway_connection_selected_by_login() {
    let (mocks, origin) = setup().await;
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "answers": { "route": { "type": "choice", "choice": "fast" } },
            "usage": { "inputTokens": 4, "outputTokens": 1 },
        })))
        .mount(&upstream)
        .await;
    let model = GatewayEvaluationModel::new(
        "typesafe-ai/jev",
        ModelAuth::Source(Arc::new(LocalGatewaySource {
            ctx: Some(worker_ctx(&origin)),
        })),
    );
    assert_eq!(
        model.url(),
        "https://ai-gateway.vercel.sh/v4/ai/evaluation-model"
    );
    let model = model.with_origin(upstream.uri());
    assert!(!format!("{model:?}").contains("account-token"));
    assert!(mocks.gateway_calls.lock().is_empty());

    let mut questions = IndexMap::new();
    questions.insert(
        "route".to_string(),
        EvaluationQuestion::Choice {
            instructions: "Choose a model.".into(),
            criteria: IndexMap::from([
                ("fast".to_string(), "Routine work".to_string()),
                ("thorough".to_string(), "Difficult work".to_string()),
            ]),
        },
    );
    let result = model
        .evaluate(&EvaluateInput::new(
            json!("Alice requests a routine summary."),
            questions,
        ))
        .await
        .unwrap();

    assert_eq!(result.answers["route"].choice(), Some("fast"));
    assert_eq!(result.usage.input_tokens, 4);
    assert_eq!(result.usage.output_tokens, 1);
    let received = upstream.received_requests().await.unwrap();
    let request = &received[0];
    assert_eq!(request.url.path(), "/v4/ai/evaluation-model");
    assert_eq!(
        request.headers.get("authorization").unwrap(),
        "Bearer account-token"
    );
    assert_eq!(
        request.headers.get("x-vercel-ai-gateway-team").unwrap(),
        "team_a"
    );
    assert_eq!(
        request.headers.get("ai-model-id").unwrap(),
        "typesafe-ai/jev"
    );
    assert!(
        !request
            .headers
            .contains_key(DEVELOPMENT_WORKFLOW_TRANSPORT_HEADER)
    );
    let body = String::from_utf8_lossy(&request.body);
    assert!(!body.contains("account-token"));
    let body: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(body["state"], "Alice requests a routine summary.");
    assert_eq!(body["questions"]["route"]["type"], "choice");
    assert_eq!(
        body["questions"]["route"]["criteria"]["fast"],
        "Routine work"
    );
}

/// "cancels credential lookup with the model request"
#[tokio::test]
async fn cancels_credential_lookup_with_the_model_request() {
    let (mocks, origin) = setup().await;
    let upstream = MockServer::start().await;
    let model = OpenAiResponsesModel::new(
        "fixture",
        ModelAuth::Source(Arc::new(DirectKeySource {
            provider: ModelKeyProvider::OpenAi,
            ctx: Some(worker_ctx(&origin)),
        })),
    )
    .with_base_url(upstream.uri());
    let abort = CancelToken::new();
    abort.cancel();
    let request = ModelRequest {
        abort: Some(abort),
        ..hello()
    };
    assert!(matches!(
        model.stream(request).await,
        Err(ModelError::Aborted)
    ));
    assert_eq!(*mocks.key_calls.lock(), 0);
    assert!(upstream.received_requests().await.unwrap().is_empty());
}

/// "does not place a credential in a model's serializable identity"
#[tokio::test]
async fn does_not_place_a_credential_in_a_models_serializable_identity() {
    let model = GatewayModel::new(
        "openai/gpt-5.6-luna-fast",
        ModelAuth::ApiKey("stored-secret".into()),
        "https://ai-gateway.vercel.sh/v1",
    );
    assert!(!format!("{model:?}").contains("stored-secret"));
}
