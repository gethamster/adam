//! 1:1 ports of eve's `ai/evaluate.integration.test.ts`.
//!
//! eve replaces `#internal/model-auth/transport.js`'s `localGatewayEvaluationModel` with a
//! `vi.fn()` so the first two cases never leave the process; adam has no module-mocking
//! equivalent, so those two cases exercise the same [`GatewayEvaluationModel`] code
//! `EvaluationModel::Default`/`Id` reach (`adam_model::evaluate::evaluate`'s dispatch, already
//! covered by `evaluate.rs`'s `defaults_to_jev_through_the_gateway_when_a_gateway_connection_exists`
//! and `gateway_evaluation.rs`'s `is_only_local_under_adam_dev_with_a_gateway_connection`) through
//! an environment-credential gateway connection and a wiremock server instead of the dev-broker
//! `LocalGatewaySource`, to assert the case's real point: the right model id is requested and the
//! result's usage totals and `providerMetadata` pass through unchanged.
//!
//! Adapted: "preserves the configured default provider for defaults and aliases" depends on
//! stubbing the AI SDK's global `AI_SDK_DEFAULT_PROVIDER` registry, which has no adam/runtime
//! equivalent (adam has no such global provider-override hook).
//!
//! eve's `AbortSignal.abort(error)` and thrown provider `Error` are rejected as the same object
//! (`toBe(error)`); adam's [`CancelToken`] carries no abort reason and `ModelError` is not an
//! arbitrary passthrough value, so the abort half is ported as "rejects without calling the model"
//! and the provider-error half as "rejects with the model's error" rather than object identity.
//! eve's `maxRetries: 0` (disabling AI SDK retries so the failure is observed once) has no adam
//! counterpart because `evaluate_with` never retries.

// `CapturingModel::respond` returns `adam_model::ModelResult<GenerateResult>` directly, same as
// `adam-model`'s own `LanguageModel::generate` (which carries the same crate-level allow).
#![allow(clippy::result_large_err)]

use std::sync::{Arc, Mutex};

use adam_definitions::BoxFuture;
use adam_definitions::context::CancelToken;
use adam_model::evaluate::{
    DEFAULT_EVALUATION_MODEL, EvaluateInput, EvaluationModel, EvaluationQuestion, evaluate,
};
use adam_model::model::ModelStream;
use adam_model::model_auth::ModelAuthEnv;
use adam_model::providers::gateway_evaluation::GatewayEvaluationModel;
use adam_model::{GenerateResult, GeneratedPart, LanguageModel, ModelError, ModelRequest};
use adam_protocol::JsonObject;
use indexmap::IndexMap;
use serde_json::json;
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn questions() -> IndexMap<String, EvaluationQuestion> {
    IndexMap::from([
        (
            "category".to_string(),
            EvaluationQuestion::Choice {
                instructions: "Select the team that can help with the request.".to_string(),
                criteria: IndexMap::from([
                    ("billing".to_string(), "Invoices and payments".to_string()),
                    ("support".to_string(), "Product questions".to_string()),
                ]),
            },
        ),
        (
            "urgent".to_string(),
            EvaluationQuestion::Boolean {
                instructions: "Does the request require immediate attention?".to_string(),
            },
        ),
        (
            "priority".to_string(),
            EvaluationQuestion::Score {
                instructions: "Rate urgency.".to_string(),
                min: 0.0,
                max: 1.0,
            },
        ),
    ])
}

fn state() -> serde_json::Value {
    json!({ "request": "Alice needs a copy of her invoice." })
}

/// The gateway response eve's `evaluationModel()` fixture returns from `doEvaluate`.
fn gateway_response_body() -> serde_json::Value {
    json!({
        "answers": {
            "category": { "type": "choice", "choice": "billing" },
            "urgent": { "type": "boolean", "value": false },
            "priority": { "type": "score", "score": 0.1 },
        },
        "usage": { "inputTokens": 42, "outputTokens": 3 },
        "providerMetadata": { "fixture": { "requestId": "request-1" } },
    })
}

async fn mount_gateway(model_id: &str) -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v4/ai/evaluation-model"))
        .and(header("ai-model-id", model_id))
        .respond_with(ResponseTemplate::new(200).set_body_json(gateway_response_body()))
        .expect(1)
        .mount(&server)
        .await;
    server
}

/// "defaults to Jev using the local Gateway connection without a session context"
#[tokio::test]
async fn defaults_to_jev_using_the_local_gateway_connection_without_a_session_context() {
    let server = mount_gateway(DEFAULT_EVALUATION_MODEL).await;
    let env = ModelAuthEnv::from_map([("AI_GATEWAY_API_KEY", "gateway-key")]);
    let model = GatewayEvaluationModel::from_env_in(&env, DEFAULT_EVALUATION_MODEL)
        .expect("an environment gateway credential")
        .with_origin(server.uri());

    let input = EvaluateInput::new(state(), questions());
    let result = model.evaluate(&input).await.expect("evaluate");

    assert_eq!(result.answers["category"].choice(), Some("billing"));
    assert_eq!(result.usage.total_input_tokens(), 42);
    assert_eq!(result.usage.output_tokens, 3);
    assert_eq!(
        result.usage.total_input_tokens() + result.usage.output_tokens,
        45
    );
    let mut expected_metadata = JsonObject::new();
    expected_metadata.insert("fixture".to_string(), json!({ "requestId": "request-1" }));
    assert_eq!(result.provider_metadata, Some(expected_metadata));
}

/// "resolves an explicit model ID through the local connection"
#[tokio::test]
async fn resolves_an_explicit_model_id_through_the_local_connection() {
    let server = mount_gateway("typesafe-ai/custom").await;
    let env = ModelAuthEnv::from_map([("AI_GATEWAY_API_KEY", "gateway-key")]);
    let model = GatewayEvaluationModel::from_env_in(&env, "typesafe-ai/custom")
        .expect("an environment gateway credential")
        .with_origin(server.uri());

    let input = EvaluateInput::new(state(), questions());
    let result = model.evaluate(&input).await.expect("evaluate");

    assert_eq!(model.model_id(), "typesafe-ai/custom");
    assert_eq!(result.answers["category"].choice(), Some("billing"));
}

/// A [`LanguageModel`] double that records every [`ModelRequest`] it receives and answers with a
/// canned [`GenerateResult`], for cases that need to inspect the request `evaluate_with` builds
/// (eve's `doEvaluate` mock, which receives `state`/`questions`/`headers`/`providerOptions`
/// directly; adam's `evaluate_with` instead renders them into one prompt for a generic language
/// model, so this double inspects the built [`ModelRequest`] itself).
struct CapturingModel {
    calls: Arc<Mutex<Vec<ModelRequest>>>,
    respond: Arc<dyn Fn() -> adam_model::ModelResult<GenerateResult> + Send + Sync>,
}

impl CapturingModel {
    fn ok(text: impl Into<String>) -> (Self, Arc<Mutex<Vec<ModelRequest>>>) {
        let text = text.into();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let model = Self {
            calls: Arc::clone(&calls),
            respond: Arc::new(move || {
                Ok(GenerateResult {
                    content: vec![GeneratedPart::Text {
                        text: text.clone(),
                        provider_metadata: None,
                    }],
                    ..GenerateResult::default()
                })
            }),
        };
        (model, calls)
    }

    fn err(
        error: impl Fn() -> ModelError + Send + Sync + 'static,
    ) -> (Self, Arc<Mutex<Vec<ModelRequest>>>) {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let model = Self {
            calls: Arc::clone(&calls),
            respond: Arc::new(move || Err(error())),
        };
        (model, calls)
    }
}

impl LanguageModel for CapturingModel {
    fn provider(&self) -> &str {
        "capturing-test-model"
    }
    fn model_id(&self) -> &str {
        "capturing-test-model"
    }
    fn stream(
        &self,
        _request: ModelRequest,
    ) -> BoxFuture<'_, adam_model::ModelResult<ModelStream>> {
        Box::pin(async { Err(ModelError::other("stream() is unused by this test double")) })
    }
    fn generate(
        &self,
        request: ModelRequest,
    ) -> BoxFuture<'_, adam_model::ModelResult<GenerateResult>> {
        self.calls.lock().unwrap().push(request);
        let result = (self.respond)();
        Box::pin(async move { result })
    }
}

/// "passes explicit model instances and request options through unchanged"
#[tokio::test]
async fn passes_explicit_model_instances_and_request_options_through_unchanged() {
    let answers = json!({
        "category": { "choice": "billing" },
        "urgent": { "value": false },
        "priority": { "score": 0.1 },
    })
    .to_string();
    let (model, calls) = CapturingModel::ok(answers);

    let mut input = EvaluateInput::new(state(), questions());
    input.model = EvaluationModel::Model(Arc::new(model));
    input.abort = Some(CancelToken::new());
    input
        .headers
        .insert("x-request-id".to_string(), "request-1".to_string());
    input.provider_options = Some(
        json!({ "fixture": { "mode": "fast" } })
            .as_object()
            .unwrap()
            .clone(),
    );

    evaluate(input).await.expect("evaluate");

    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    let request = &calls[0];
    assert_eq!(
        request.headers.get("x-request-id").map(String::as_str),
        Some("request-1")
    );
    assert_eq!(
        request.provider_options,
        Some(
            json!({ "fixture": { "mode": "fast" } })
                .as_object()
                .unwrap()
                .clone()
        )
    );
    assert!(request.abort.is_some());
}

/// "preserves input and answer validation"
#[tokio::test]
async fn preserves_input_and_answer_validation() {
    let (model, calls) = CapturingModel::ok("{}");
    let mut input = EvaluateInput::new(state(), IndexMap::<String, EvaluationQuestion>::new());
    input.model = EvaluationModel::Model(Arc::new(model));
    assert!(evaluate(input).await.is_err());
    assert!(calls.lock().unwrap().is_empty());

    let (invalid, _) = CapturingModel::ok("{}");
    let mut input = EvaluateInput::new(state(), questions());
    input.model = EvaluationModel::Model(Arc::new(invalid));
    let error = evaluate(input).await.expect_err("missing answers reject");
    assert!(error.to_string().contains("missing"));
}

/// "propagates provider errors and aborts before provider I/O"
#[tokio::test]
async fn propagates_provider_errors_and_aborts_before_provider_io() {
    let (failed, calls) = CapturingModel::err(|| ModelError::other("Evaluation unavailable."));
    let mut input = EvaluateInput::new(state(), questions());
    input.model = EvaluationModel::Model(Arc::new(failed));
    let error = evaluate(input)
        .await
        .expect_err("the provider error propagates");
    assert!(error.to_string().contains("Evaluation unavailable."));
    assert_eq!(calls.lock().unwrap().len(), 1);

    let (model, calls) = CapturingModel::ok(
        json!({
            "category": { "choice": "billing" },
            "urgent": { "value": false },
            "priority": { "score": 0.1 },
        })
        .to_string(),
    );
    let abort = CancelToken::new();
    abort.cancel();
    let mut input = EvaluateInput::new(state(), questions());
    input.model = EvaluationModel::Model(Arc::new(model));
    input.abort = Some(abort);
    let error = evaluate(input)
        .await
        .expect_err("an already-aborted turn never reaches the model");
    assert!(matches!(error, ModelError::Aborted));
    assert!(calls.lock().unwrap().is_empty());
}
