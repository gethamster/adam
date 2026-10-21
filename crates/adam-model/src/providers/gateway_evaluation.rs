//! The AI Gateway evaluation model (`@ai-sdk/gateway`'s `evaluationModel`, which eve reaches
//! through `localGatewayEvaluationModel` in `internal/model-auth/transport.ts`).
//!
//! The gateway answers typed questions about a state with a hosted evaluation model (TypeSafe Jev
//! by default): one `POST /v4/ai/evaluation-model` names the model in the `ai-model-id` header and
//! carries `{ state, questions }`; the response is `{ answers, usage }`. The credential is resolved
//! per request through a [`ModelAuth`] — under `adam dev` the local gateway connection `/login`
//! selected — and lands only in the `Authorization` (and team) headers, never in the model's
//! `Debug` form, its URL or the request body.
//!
//! Every request carries the headers `@ai-sdk/gateway` 4.x sends for an evaluation model
//! (`createGateway`'s auth headers plus `GatewayEvaluationModel.getModelConfigHeaders` and the
//! observability headers): `ai-gateway-protocol-version`, `ai-gateway-auth-method`,
//! `ai-evaluation-model-specification-version`, `ai-model-id`, and `ai-o11y-*` for whichever of
//! `VERCEL_DEPLOYMENT_ID` / `VERCEL_ENV` / `VERCEL_REGION` / `VERCEL_PROJECT_ID` are set. The SDK's
//! per-request `ai-o11y-request-id` comes from Vercel's request context, which adam does not have.

use adam_definitions::context::CancelToken;
use adam_protocol::JsonValue;
use serde_json::json;

use crate::error::{ModelError, ModelResult};
use crate::evaluate::{EvaluateInput, EvaluateResult, parse_answers};
use crate::http::{self, USER_AGENT};
use crate::model_auth::ModelAuthEnv;
use crate::model_auth::transport::{
    LocalGatewaySource, ModelAuth, apply_bearer, local_gateway_enabled, send_authenticated,
};
use crate::types::ModelUsage;

/// The gateway's evaluation-model endpoint.
pub const AI_GATEWAY_EVALUATION_MODEL_URL: &str =
    "https://ai-gateway.vercel.sh/v4/ai/evaluation-model";

/// Names the evaluation model on each request.
pub const AI_MODEL_ID_HEADER: &str = "ai-model-id";

/// `AI_GATEWAY_PROTOCOL_VERSION` in `@ai-sdk/gateway`.
pub const AI_GATEWAY_PROTOCOL_VERSION: &str = "0.0.1";
/// `GATEWAY_AUTH_METHOD_HEADER`: `api-key` or `oidc`.
pub const AI_GATEWAY_AUTH_METHOD_HEADER: &str = "ai-gateway-auth-method";
/// The evaluation-model specification version the SDK declares.
pub const AI_EVALUATION_MODEL_SPECIFICATION_VERSION: &str = "4";

/// `createO11yHeaders`: environment variable → header.
const O11Y_HEADERS: [(&str, &str); 4] = [
    ("VERCEL_DEPLOYMENT_ID", "ai-o11y-deployment-id"),
    ("VERCEL_ENV", "ai-o11y-environment"),
    ("VERCEL_REGION", "ai-o11y-region"),
    ("VERCEL_PROJECT_ID", "ai-o11y-project-id"),
];

/// How the gateway credential was obtained (`ai-gateway-auth-method`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GatewayAuthMethod {
    ApiKey,
    Oidc,
}

impl GatewayAuthMethod {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ApiKey => "api-key",
            Self::Oidc => "oidc",
        }
    }
}

const PROVIDER: &str = "gateway";

/// An evaluation model reached through the AI Gateway.
#[derive(Clone)]
pub struct GatewayEvaluationModel {
    model_id: String,
    auth: ModelAuth,
    url: String,
    auth_method: GatewayAuthMethod,
    o11y: Vec<(&'static str, String)>,
}

impl std::fmt::Debug for GatewayEvaluationModel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GatewayEvaluationModel")
            .field("model_id", &self.model_id)
            .field("url", &self.url)
            .field("auth_method", &self.auth_method)
            .finish_non_exhaustive()
    }
}

impl GatewayEvaluationModel {
    pub fn new(model_id: impl Into<String>, auth: impl Into<ModelAuth>) -> Self {
        Self {
            model_id: model_id.into(),
            auth: auth.into(),
            url: AI_GATEWAY_EVALUATION_MODEL_URL.to_string(),
            // eve's local gateway passes a placeholder `apiKey`, so the SDK always reports
            // `api-key` there; an OIDC credential from the environment says so instead.
            auth_method: GatewayAuthMethod::ApiKey,
            o11y: o11y_headers(&ModelAuthEnv::process()),
        }
    }

    /// Sets the `ai-gateway-auth-method` this model reports.
    pub fn with_auth_method(mut self, method: GatewayAuthMethod) -> Self {
        self.auth_method = method;
        self
    }

    /// Replaces the observability headers with those `env` implies.
    pub fn with_o11y_env(mut self, env: &ModelAuthEnv) -> Self {
        self.o11y = o11y_headers(env);
        self
    }

    /// The AI SDK's default gateway provider (`getGatewayAuthToken`): `AI_GATEWAY_API_KEY`, else
    /// `VERCEL_OIDC_TOKEN`. `None` when neither is set.
    pub fn from_env(model_id: impl Into<String>) -> Option<Self> {
        Self::from_env_in(&ModelAuthEnv::process(), model_id)
    }

    /// [`Self::from_env`] against an explicit environment.
    pub fn from_env_in(env: &ModelAuthEnv, model_id: impl Into<String>) -> Option<Self> {
        let (token, method) = match env.non_blank(crate::resolve::AI_GATEWAY_API_KEY_ENV) {
            Some(key) => (key, GatewayAuthMethod::ApiKey),
            None => (
                env.non_blank(crate::model_auth::env::VERCEL_OIDC_TOKEN_ENV)?,
                GatewayAuthMethod::Oidc,
            ),
        };
        Some(
            Self::new(model_id, token)
                .with_auth_method(method)
                .with_o11y_env(env),
        )
    }

    /// Points the model at another gateway origin (tests, self-hosted gateways).
    pub fn with_origin(mut self, origin: impl AsRef<str>) -> Self {
        let origin = origin.as_ref().trim_end_matches('/');
        self.url = format!("{origin}/v4/ai/evaluation-model");
        self
    }

    /// `localGatewayEvaluationModel`: under `adam dev`, with the broker or a gateway connection
    /// selected, an evaluation model that reads the current connection on every request (so one
    /// built before `/login` still uses it). `None` everywhere else.
    pub fn local(model_id: impl Into<String>) -> Option<Self> {
        Self::local_in(&ModelAuthEnv::process(), model_id)
    }

    /// [`Self::local`] against an explicit environment; the source still reads the live process.
    pub fn local_in(env: &ModelAuthEnv, model_id: impl Into<String>) -> Option<Self> {
        local_gateway_enabled(env).then(|| {
            Self::new(
                model_id,
                ModelAuth::Source(std::sync::Arc::new(LocalGatewaySource::default())),
            )
            .with_o11y_env(env)
        })
    }

    pub fn provider(&self) -> &str {
        PROVIDER
    }

    pub fn model_id(&self) -> &str {
        &self.model_id
    }

    /// The endpoint this model posts to.
    pub fn url(&self) -> &str {
        &self.url
    }

    /// `doEvaluate`: answers `input.questions` about `input.state`.
    pub async fn evaluate(&self, input: &EvaluateInput) -> ModelResult<EvaluateResult> {
        if input.questions.is_empty() {
            return Err(ModelError::config(
                "evaluate requires at least one question.",
            ));
        }
        // eve's `evaluate` always races provider I/O against the abort signal through the same
        // `evaluateWithAiSdk` call regardless of which model answers; an already-aborted signal
        // never reaches `doEvaluate`. `evaluate_with` checks this for an explicit model, but
        // `evaluate()`'s `Default`/`Id` branches reach this method directly without going through
        // `evaluate_with`, so it must check eagerly too rather than rely solely on `send_raw`'s
        // best-effort `tokio::select!` race.
        if input.abort.as_ref().is_some_and(CancelToken::is_cancelled) {
            return Err(ModelError::Aborted);
        }
        let body = json!({ "state": input.state, "questions": input.questions });
        let response =
            send_authenticated(PROVIDER, &self.auth, input.abort.as_ref(), |credential| {
                let mut builder = http::credential_client()
                    .post(&self.url)
                    .header("user-agent", USER_AGENT)
                    .header("ai-gateway-protocol-version", AI_GATEWAY_PROTOCOL_VERSION)
                    .header(AI_GATEWAY_AUTH_METHOD_HEADER, self.auth_method.as_str())
                    .header(
                        "ai-evaluation-model-specification-version",
                        AI_EVALUATION_MODEL_SPECIFICATION_VERSION,
                    )
                    .header(AI_MODEL_ID_HEADER, &self.model_id);
                for (name, value) in &self.o11y {
                    builder = builder.header(*name, value);
                }
                apply_bearer(builder.json(&body), credential)
            })
            .await?;
        let value: JsonValue = response.json().await.map_err(|_| ModelError::Parse {
            provider: PROVIDER.into(),
            message: "the gateway evaluation model returned an invalid response".into(),
        })?;
        let answers = value.get("answers").ok_or_else(|| ModelError::Parse {
            provider: PROVIDER.into(),
            message: "the gateway evaluation model returned no answers".into(),
        })?;
        let usage = value.get("usage");
        let tokens = |name: &str| {
            usage
                .and_then(|usage| usage.get(name))
                .and_then(JsonValue::as_u64)
                .unwrap_or(0)
        };
        Ok(EvaluateResult {
            answers: parse_answers(&input.questions, answers)?,
            usage: ModelUsage {
                input_tokens: tokens("inputTokens"),
                output_tokens: tokens("outputTokens"),
                ..ModelUsage::default()
            },
            provider_metadata: value
                .get("providerMetadata")
                .and_then(JsonValue::as_object)
                .cloned(),
        })
    }
}

fn o11y_headers(env: &ModelAuthEnv) -> Vec<(&'static str, String)> {
    O11Y_HEADERS
        .iter()
        .filter_map(|(var, header)| env.non_blank(var).map(|value| (*header, value)))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::evaluate::EvaluationQuestion;
    use crate::providers::gateway::AI_GATEWAY_BASE_URL;
    use indexmap::IndexMap;

    #[test]
    fn keeps_the_credential_out_of_its_debug_form_and_url() {
        let model = GatewayEvaluationModel::new("typesafe-ai/jev", "secret-gateway-key");
        let debug = format!("{model:?}");
        assert!(!debug.contains("secret-gateway-key"));
        assert!(!model.url().contains("secret-gateway-key"));
        assert_eq!(model.url(), AI_GATEWAY_EVALUATION_MODEL_URL);
        assert!(model.url().starts_with(AI_GATEWAY_BASE_URL));
    }

    #[test]
    fn is_only_local_under_adam_dev_with_a_gateway_connection() {
        let env = |pairs: &[(&str, &str)]| ModelAuthEnv::from_map(pairs.iter().copied());
        assert!(GatewayEvaluationModel::local_in(&env(&[]), "typesafe-ai/jev").is_none());
        assert!(
            GatewayEvaluationModel::local_in(
                &env(&[("EVE_MODEL_CONNECTION", "ai-gateway-key")]),
                "typesafe-ai/jev"
            )
            .is_none()
        );
        assert!(
            GatewayEvaluationModel::local_in(
                &env(&[("EVE_DEV", "1"), ("EVE_MODEL_CONNECTION", "chatgpt")]),
                "typesafe-ai/jev"
            )
            .is_none()
        );
        let model = GatewayEvaluationModel::local_in(
            &env(&[("EVE_DEV", "1"), ("EVE_MODEL_CONNECTION", "vercel")]),
            "typesafe-ai/jev",
        )
        .expect("a local gateway evaluation model");
        assert_eq!(model.model_id(), "typesafe-ai/jev");
        assert_eq!(model.provider(), "gateway");
    }

    /// The headers `@ai-sdk/gateway`'s evaluation model sends, and the environment credential
    /// the SDK's default gateway provider reads (`AI_GATEWAY_API_KEY`, then `VERCEL_OIDC_TOKEN`).
    #[tokio::test]
    async fn sends_the_ai_sdk_gateway_headers_with_an_environment_credential() {
        use wiremock::matchers::{header, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let env = |pairs: &[(&str, &str)]| ModelAuthEnv::from_map(pairs.iter().copied());
        assert!(GatewayEvaluationModel::from_env_in(&env(&[]), "typesafe-ai/jev").is_none());
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v4/ai/evaluation-model"))
            .and(header("authorization", "Bearer oidc-secret"))
            .and(header("ai-gateway-protocol-version", "0.0.1"))
            .and(header("ai-gateway-auth-method", "oidc"))
            .and(header("ai-evaluation-model-specification-version", "4"))
            .and(header("ai-model-id", "typesafe-ai/jev"))
            .and(header("ai-o11y-environment", "preview"))
            .and(header("ai-o11y-project-id", "prj_1"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "answers": { "route": { "type": "choice", "choice": "fast" } }
            })))
            .expect(1)
            .mount(&server)
            .await;
        let model = GatewayEvaluationModel::from_env_in(
            &env(&[
                ("VERCEL_OIDC_TOKEN", "oidc-secret"),
                ("VERCEL_ENV", "preview"),
                ("VERCEL_PROJECT_ID", "prj_1"),
            ]),
            "typesafe-ai/jev",
        )
        .expect("an OIDC gateway evaluation model")
        .with_origin(server.uri());
        assert!(!format!("{model:?}").contains("oidc-secret"));
        let mut questions = IndexMap::new();
        questions.insert(
            "route".to_string(),
            EvaluationQuestion::Choice {
                instructions: "Choose.".into(),
                criteria: IndexMap::from([("fast".to_string(), "Routine".to_string())]),
            },
        );
        let result = model
            .evaluate(&EvaluateInput::new(json!("state"), questions))
            .await
            .expect("evaluate");
        assert_eq!(result.answers["route"].choice(), Some("fast"));
        let received = server.received_requests().await.unwrap_or_default();
        assert!(!received[0].headers.contains_key("ai-o11y-region"));
        assert!(!received[0].url.as_str().contains("oidc-secret"));

        let key = GatewayEvaluationModel::from_env_in(
            &env(&[
                ("AI_GATEWAY_API_KEY", "gateway-key"),
                ("VERCEL_OIDC_TOKEN", "oidc-secret"),
            ]),
            "typesafe-ai/jev",
        )
        .expect("an API-key gateway evaluation model");
        assert!(format!("{key:?}").contains("ApiKey"));
    }

    #[tokio::test]
    async fn requires_a_question() {
        let model = GatewayEvaluationModel::new("typesafe-ai/jev", "key");
        let input = EvaluateInput::new(
            json!("state"),
            IndexMap::<String, EvaluationQuestion>::new(),
        );
        assert!(model.evaluate(&input).await.is_err());
    }

    /// An already-cancelled abort never reaches the gateway, matching eve's `evaluate`: every
    /// model path (`Default`/`Id`/explicit) goes through the same `evaluateWithAiSdk` race, so a
    /// pre-aborted signal never issues provider I/O regardless of which model answers. The mock
    /// server's `expect(0)` fails the test if this eager check regresses to the racy
    /// `tokio::select!` in `send_raw` alone.
    #[tokio::test]
    async fn aborts_before_provider_io() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v4/ai/evaluation-model"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "answers": {} })))
            .expect(0)
            .mount(&server)
            .await;
        let model = GatewayEvaluationModel::new("typesafe-ai/jev", "key").with_origin(server.uri());
        let mut questions = IndexMap::new();
        questions.insert(
            "route".to_string(),
            EvaluationQuestion::Boolean {
                instructions: "Choose.".into(),
            },
        );
        let abort = CancelToken::new();
        abort.cancel();
        let mut input = EvaluateInput::new(json!("state"), questions);
        input.abort = Some(abort);
        let error = model
            .evaluate(&input)
            .await
            .expect_err("an already-aborted turn never reaches the gateway");
        assert!(matches!(error, ModelError::Aborted));
    }
}
