//! The ChatGPT subscription model over the Codex backend (`public/models/openai/chatgpt/model.ts`
//! and `transport.ts`).
//!
//! The Codex endpoint rejects `temperature` and `top_p` regardless of whether the request
//! configures reasoning. Normalize after the Responses body merges provider options so neither
//! explicit sampling fields nor provider overrides can reach the wire. This also applies to
//! implicit compaction requests, which set temperature without configuring reasoning.

use std::sync::Arc;

use adam_definitions::BoxFuture;
use adam_protocol::{JsonObject, JsonValue};
use serde_json::json;

use crate::error::{ModelError, ModelResult};
use crate::http;
use crate::model::{LanguageModel, ModelStream};
use crate::model_auth::transport::{ChatGptSource, ModelAuth, send_authenticated};
use crate::providers::openai_responses::{OpenAiResponsesModel, parse_responses_stream_with_tools};
use crate::sse::sse_events;
use crate::types::ModelRequest;

/// The Codex Responses endpoint.
pub const CODEX_API_ENDPOINT: &str = "https://chatgpt.com/backend-api/codex/responses";
const PROVIDER: &str = "codex.responses";

/// `rewriteCodexEndpoint`: Responses and Chat Completions requests go to the Codex backend;
/// anything else passes through.
pub fn rewrite_codex_endpoint(input: &str, codex_api_endpoint: &str) -> String {
    let path = reqwest::Url::parse(input)
        .map(|url| url.path().to_string())
        .unwrap_or_default();
    if path.contains("/v1/responses") || path.contains("/chat/completions") {
        codex_api_endpoint.to_string()
    } else {
        input.to_string()
    }
}

/// Normalizes a Responses body for the Codex backend (`normalizeCodexCallOptions` plus the
/// transport's `stripInputItemIds`). Hoists system/developer input messages into `instructions`,
/// drops `max_output_tokens`, `temperature`, and `top_p`, sets `store` to `false`, and removes
/// top-level input item ids (ids inside tool inputs/outputs belong to the conversation and stay).
pub fn normalize_codex_body(body: &mut JsonObject) {
    let mut hoisted = Vec::new();
    if let Some(JsonValue::Array(input)) = body.get_mut("input") {
        input.retain(|item| {
            let role = item.get("role").and_then(JsonValue::as_str);
            if matches!(role, Some("system" | "developer")) {
                if let Some(text) = item.get("content").and_then(JsonValue::as_str) {
                    hoisted.push(text.to_string());
                }
                false
            } else {
                true
            }
        });
        for item in input.iter_mut() {
            if let Some(object) = item.as_object_mut() {
                object.remove("id");
            }
        }
    }
    if !hoisted.is_empty() {
        let mut instructions: Vec<String> = body
            .get("instructions")
            .and_then(JsonValue::as_str)
            .map(|existing| vec![existing.to_string()])
            .unwrap_or_default();
        instructions.extend(hoisted);
        body.insert("instructions".into(), json!(instructions.join("\n\n")));
    }
    body.remove("max_output_tokens");
    body.remove("temperature");
    body.remove("top_p");
    body.insert("store".into(), json!(false));
}

/// A model served by the local ChatGPT login (`createCodexSubscriptionModel`).
#[derive(Clone, Debug)]
pub struct CodexModel {
    inner: OpenAiResponsesModel,
    model_id: String,
    endpoint: String,
    auth: ModelAuth,
}

impl CodexModel {
    /// A Codex model resolving its credential through [`ChatGptSource`].
    pub fn new(model_id: impl Into<String>) -> ModelResult<Self> {
        let model_id = model_id.into().trim().to_string();
        if model_id.is_empty() {
            return Err(ModelError::config(
                "Expected \"model\" to name a Codex model.",
            ));
        }
        Ok(Self {
            inner: OpenAiResponsesModel::new(&model_id, "codex-local-auth"),
            model_id,
            endpoint: CODEX_API_ENDPOINT.to_string(),
            auth: ModelAuth::Source(Arc::new(ChatGptSource::default())),
        })
    }

    /// Uses another credential (tests, an explicit broker).
    pub fn with_auth(mut self, auth: ModelAuth) -> Self {
        self.auth = auth;
        self
    }

    /// Points at another Codex endpoint (tests).
    pub fn with_endpoint(mut self, endpoint: impl Into<String>) -> Self {
        self.endpoint = endpoint.into();
        self
    }

    /// The request body sent to the Codex backend.
    pub fn build_body(&self, request: &ModelRequest) -> ModelResult<JsonObject> {
        let mut body = self.inner.build_body(request)?;
        normalize_codex_body(&mut body);
        Ok(body)
    }
}

impl LanguageModel for CodexModel {
    fn verified_terminal_usage(
        &self,
        part: &crate::types::ModelStreamPart,
    ) -> Option<crate::types::ModelUsage> {
        crate::model::verified_terminal_usage(part)
    }
    fn provider(&self) -> &str {
        PROVIDER
    }
    fn model_id(&self) -> &str {
        &self.model_id
    }
    fn stream(&self, request: ModelRequest) -> BoxFuture<'_, ModelResult<ModelStream>> {
        Box::pin(async move {
            if request.is_aborted() {
                return Err(ModelError::Aborted);
            }
            let (mut prepared_body, warnings) = self.inner.prepare_body(&request)?;
            normalize_codex_body(&mut prepared_body);
            let body = serde_json::to_vec(&prepared_body)
                .map_err(|error| ModelError::other(error.to_string()))?;
            let response =
                send_authenticated(PROVIDER, &self.auth, request.abort.as_ref(), |credential| {
                    let mut builder = http::credential_client()
                        .post(&self.endpoint)
                        .bearer_auth(&credential.token)
                        .header("originator", "eve")
                        .header("accept", "text/event-stream")
                        .header("content-type", "application/json")
                        .body(body.clone());
                    if let Some(account) = &credential.account_id {
                        builder = builder.header("ChatGPT-Account-Id", account);
                    }
                    for (name, value) in &request.headers {
                        builder = builder.header(name, value);
                    }
                    builder
                })
                .await?;
            let events = sse_events(http::body_stream(PROVIDER, response));
            Ok(crate::providers::convert::stream_warnings(
                parse_responses_stream_with_tools(
                    events,
                    request.abort.clone(),
                    request.tools.clone(),
                ),
                warnings,
            ))
        })
    }
}

#[cfg(test)]
mod tests {
    //! Port of `public/models/openai/chatgpt/transport.test.ts` against the Codex model.
    //!
    //! Not ported: "does not replay a Request body after 401" (adam always builds requests from
    //! owned JSON bytes and resends them on 401; it has no fetch-API `Request`-object input mode
    //! whose body is a once-readable stream, which is what eve's `isReplayable` check guards
    //! against).

    use std::sync::atomic::{AtomicUsize, Ordering};

    use adam_protocol::ModelMessage;
    use futures::StreamExt;
    use wiremock::matchers::{body_json, header, method, path};
    use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

    use super::*;
    use crate::model_auth::chatgpt::token::ChatGptToken;
    use crate::model_auth::protocol::{CredentialKind, DevelopmentModelCredential};
    use crate::model_auth::transport::ModelCredentialSource;

    const CODEX_ENDPOINT_PATH: &str = "/backend-api/codex/responses";

    struct FakeSource {
        tokens: parking_lot::Mutex<Vec<ChatGptToken>>,
        reasons: parking_lot::Mutex<Vec<bool>>,
    }

    impl ModelCredentialSource for FakeSource {
        fn resolve<'a>(
            &'a self,
            rejected: Option<&'a str>,
            _abort: Option<&'a adam_definitions::context::CancelToken>,
        ) -> BoxFuture<'a, ModelResult<DevelopmentModelCredential>> {
            self.reasons.lock().push(rejected.is_some());
            let token = {
                let mut tokens = self.tokens.lock();
                (!tokens.is_empty()).then(|| tokens.remove(0))
            };
            Box::pin(async move {
                let token = token.ok_or_else(|| ModelError::config("No token configured."))?;
                Ok(DevelopmentModelCredential {
                    kind: CredentialKind::Oauth,
                    token: token.token,
                    team_id: None,
                    team_name: None,
                    account_id: token.account_id,
                    account_label: None,
                })
            })
        }
        fn retry_unauthorized(&self, _credential: &DevelopmentModelCredential) -> bool {
            true
        }
    }

    fn source(tokens: Vec<ChatGptToken>) -> Arc<FakeSource> {
        Arc::new(FakeSource {
            tokens: parking_lot::Mutex::new(tokens),
            reasons: parking_lot::Mutex::new(Vec::new()),
        })
    }

    fn sse() -> ResponseTemplate {
        ResponseTemplate::new(200)
            .insert_header("content-type", "text/event-stream")
            .set_body_string(
                "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}}\n\n",
            )
    }

    fn request() -> ModelRequest {
        ModelRequest {
            messages: vec![ModelMessage::user_text("Hello")],
            ..ModelRequest::default()
        }
    }

    async fn drain(model: &CodexModel) -> ModelResult<()> {
        let mut stream = model.stream(request()).await?;
        while stream.next().await.is_some() {}
        Ok(())
    }

    #[tokio::test]
    async fn compaction_sampling_is_removed_from_the_codex_wire_request() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(CODEX_ENDPOINT_PATH))
            .and(body_json(json!({
                "model": "gpt-6.1-sol",
                "instructions": "Summarize the older context.",
                "input": [{ "role": "user", "content": [{ "type": "input_text", "text": "Older context." }] }],
                "store": false,
                "stream": true,
            })))
            .respond_with(sse())
            .expect(2)
            .mount(&server)
            .await;
        let model = CodexModel::new("gpt-6.1-sol")
            .unwrap()
            .with_endpoint(format!("{}{CODEX_ENDPOINT_PATH}", server.uri()))
            .with_auth(ModelAuth::ApiKey("fixture-token".into()));
        for options in [
            None,
            Some(
                json!({ "temperature": 0.9, "top_p": 0.8, "store": true, "max_output_tokens": 8 }),
            ),
        ] {
            let mut request = ModelRequest::new(vec![ModelMessage::user_text("Older context.")]);
            request.system = vec![crate::types::SystemMessage::new(
                "Summarize the older context.",
            )];
            request.temperature = Some(0.0);
            request.max_output_tokens = Some(1024);
            request.provider_options =
                options.map(|options| json!({ "openai": options }).as_object().cloned().unwrap());
            assert!(request.reasoning.is_none());
            let result = model.generate(request).await.unwrap();
            assert_eq!(result.usage.input_tokens, 1);
            assert_eq!(result.usage.output_tokens, 1);
        }
    }

    /// "routes Responses requests through the Codex backend with brokered ChatGPT auth"
    #[tokio::test]
    async fn routes_responses_requests_through_the_codex_backend_with_brokered_chatgpt_auth() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(CODEX_ENDPOINT_PATH))
            .and(header("authorization", "Bearer access-token"))
            .and(header("ChatGPT-Account-Id", "acct-1"))
            .and(header("originator", "eve"))
            .respond_with(sse())
            .expect(1)
            .mount(&server)
            .await;
        let fake = source(vec![ChatGptToken {
            account_id: Some("acct-1".into()),
            ..ChatGptToken::new("access-token")
        }]);
        let model = CodexModel::new("gpt-5.6-sol")
            .unwrap()
            .with_endpoint(format!("{}{CODEX_ENDPOINT_PATH}", server.uri()))
            .with_auth(ModelAuth::Source(fake.clone()));
        drain(&model).await.unwrap();
        assert_eq!(fake.reasons.lock().clone(), [false]);
    }

    struct StaleThenOk(AtomicUsize);

    impl Respond for StaleThenOk {
        fn respond(&self, request: &Request) -> ResponseTemplate {
            self.0.fetch_add(1, Ordering::SeqCst);
            let authorization = request
                .headers
                .get("authorization")
                .and_then(|value| value.to_str().ok())
                .unwrap_or_default();
            if authorization == "Bearer stale-token" {
                ResponseTemplate::new(401)
            } else {
                sse()
            }
        }
    }

    /// "refreshes through the broker and replays one string-body request after 401"
    #[tokio::test]
    async fn refreshes_through_the_broker_and_replays_one_string_body_request_after_401() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(CODEX_ENDPOINT_PATH))
            .respond_with(StaleThenOk(AtomicUsize::new(0)))
            .mount(&server)
            .await;
        let fake = source(vec![
            ChatGptToken::new("stale-token"),
            ChatGptToken::new("fresh-token"),
        ]);
        let model = CodexModel::new("gpt-5.6-sol")
            .unwrap()
            .with_endpoint(format!("{}{CODEX_ENDPOINT_PATH}", server.uri()))
            .with_auth(ModelAuth::Source(fake.clone()));
        drain(&model).await.unwrap();
        assert_eq!(fake.reasons.lock().clone(), [false, true]);
        let received = server.received_requests().await.unwrap();
        assert_eq!(received.len(), 2);
        assert_eq!(received[0].body, received[1].body);
    }

    #[test]
    fn strips_top_level_item_ids_and_hoists_system_instructions() {
        let mut body = json!({
            "instructions": "Base.",
            "max_output_tokens": 10,
            "store": true,
            "input": [
                { "role": "system", "content": "Be brief." },
                { "type": "reasoning", "id": "rs_1", "encrypted_content": "e" },
                { "type": "function_call", "id": "fc_1", "call_id": "call_1", "arguments": "{\"id\":\"invoice-1\"}" },
                { "type": "function_call_output", "call_id": "call_1", "output": [{ "type": "input_image", "id": "nested-id" }] },
            ],
        })
        .as_object()
        .cloned()
        .unwrap();
        normalize_codex_body(&mut body);
        assert_eq!(
            JsonValue::Object(body),
            json!({
                "instructions": "Base.\n\nBe brief.",
                "store": false,
                "input": [
                    { "type": "reasoning", "encrypted_content": "e" },
                    { "type": "function_call", "call_id": "call_1", "arguments": "{\"id\":\"invoice-1\"}" },
                    { "type": "function_call_output", "call_id": "call_1", "output": [{ "type": "input_image", "id": "nested-id" }] },
                ],
            })
        );
    }

    /// "matches the Codex endpoint rewrite boundary"
    #[test]
    fn matches_the_codex_endpoint_rewrite_boundary() {
        let endpoint = "https://chatgpt.test/backend-api/codex/responses";
        assert_eq!(
            rewrite_codex_endpoint("https://api.openai.com/v1/responses", endpoint),
            endpoint
        );
        assert_eq!(
            rewrite_codex_endpoint("https://api.openai.com/chat/completions", endpoint),
            endpoint
        );
        assert_eq!(
            rewrite_codex_endpoint("https://api.openai.com/v1/models", endpoint),
            "https://api.openai.com/v1/models"
        );
    }
}

#[cfg(test)]
mod model_test_ports {
    //! Port of `public/models/openai/chatgpt/model.test.ts`'s `describe("Codex model")`. Request
    //! shaping is exercised directly through [`CodexModel::build_body`], a pure function, rather
    //! than through a mocked HTTP round trip (the shape reaching the wire is what eve's
    //! `createRecordingFetch` inspects too).

    use adam_protocol::{AssistantContentPart, AssistantMessageContent, ModelMessage};
    use serde_json::json;

    use super::*;

    fn openai_options(value: serde_json::Value) -> JsonObject {
        json!({ "openai": value }).as_object().cloned().unwrap()
    }

    #[test]
    fn creates_an_openai_responses_model_under_the_codex_provider_namespace() {
        let model = CodexModel::new(" gpt-5.4 ").unwrap();
        assert_eq!(model.model_id(), "gpt-5.4");
        assert_eq!(model.provider(), "codex.responses");
    }

    #[test]
    fn rejects_an_empty_codex_model_id() {
        let error = CodexModel::new(" ").unwrap_err();
        assert_eq!(
            error.to_string(),
            "Expected \"model\" to name a Codex model."
        );
    }

    #[test]
    fn disables_response_storage_before_openai_responses_prompt_conversion() {
        let mut request = ModelRequest::new(vec![
            ModelMessage::user_text("hello"),
            ModelMessage::Assistant {
                content: AssistantMessageContent::Parts(vec![AssistantContentPart::Text {
                    text: "previous answer".into(),
                    provider_options: Some(openai_options(json!({
                        "itemId": "msg_070f78d118bbc2a4016a4565689d4c8190b455e3c0b74eaf90",
                        "phase": "final_answer",
                    }))),
                }]),
                provider_options: None,
            },
        ]);
        request.provider_options = Some(openai_options(json!({ "store": true })));

        let body = CodexModel::new("gpt-5.2-codex")
            .unwrap()
            .build_body(&request)
            .unwrap();

        assert_eq!(body["store"], json!(false));
        assert_eq!(
            body["input"],
            json!([
                { "role": "user", "content": [{ "type": "input_text", "text": "hello" }] },
                {
                    "role": "assistant",
                    "content": [{ "type": "output_text", "text": "previous answer" }],
                    "phase": "final_answer",
                },
            ])
        );
        let serialized = serde_json::to_string(&body).unwrap();
        assert!(!serialized.contains("item_reference"));
        assert!(!serialized.contains("msg_070f78d118bbc2a4016a4565689d4c8190b455e3c0b74eaf90"));
    }

    #[test]
    fn shapes_the_request_the_way_the_codex_backend_accepts() {
        let mut request = ModelRequest::new(vec![
            ModelMessage::system("You are a helpful assistant."),
            ModelMessage::user_text("hello"),
        ]);
        request.max_output_tokens = Some(1024);
        request.temperature = Some(0.7);
        request.reasoning = Some(adam_definitions::agent::Reasoning::Medium);

        let body = CodexModel::new("gpt-5.2-codex")
            .unwrap()
            .build_body(&request)
            .unwrap();

        // The Codex backend requires instructions at the top level and rejects a
        // developer/system role in the input array.
        assert_eq!(body["instructions"], json!("You are a helpful assistant."));
        assert_eq!(
            body["input"],
            json!([{ "role": "user", "content": [{ "type": "input_text", "text": "hello" }] }])
        );
        // The Codex backend rejects response storage, max_output_tokens and sampling parameters.
        assert_eq!(body["store"], json!(false));
        assert!(body.get("max_output_tokens").is_none());
        assert!(body.get("temperature").is_none());
        // Stateless reasoning requires the encrypted reasoning payload to be echoed back.
        assert_eq!(body["include"], json!(["reasoning.encrypted_content"]));
    }

    #[test]
    fn codex_sampling_normalization_is_independent_of_reasoning_and_provider_options() {
        let options = openai_options(json!({
            "temperature": 0.9,
            "top_p": 0.8,
            "store": true,
            "max_output_tokens": 8,
        }));
        for (reasoning, options) in [
            (None, None),
            (None, Some(options.clone())),
            (
                Some(adam_definitions::agent::Reasoning::Medium),
                Some(options),
            ),
        ] {
            let request = ModelRequest {
                messages: vec![
                    ModelMessage::system("Summarize."),
                    ModelMessage::user_text("Older context."),
                ],
                temperature: Some(0.0),
                reasoning,
                max_output_tokens: Some(1024),
                provider_options: options,
                ..ModelRequest::default()
            };
            let openai = OpenAiResponsesModel::new("gpt-6.1-sol", "fixture")
                .build_body(&request)
                .unwrap();
            // vercel/ai#22304 retains sampling only for the supported non-reasoning
            // Sol/Luna families; GPT-6.1 has its own provider-level rejection.
            assert!(!openai.contains_key("temperature"));
            assert!(!openai.contains_key("top_p"));
            let mut expected = json!({
                "model": "gpt-6.1-sol",
                "instructions": "Summarize.",
                "input": [{ "role": "user", "content": [{ "type": "input_text", "text": "Older context." }] }],
                "store": false,
                "stream": true,
            });
            if reasoning.is_some() {
                expected["reasoning"] = json!({ "effort": "medium", "summary": "auto" });
                expected["include"] = json!(["reasoning.encrypted_content"]);
            }
            let body = CodexModel::new("gpt-6.1-sol")
                .unwrap()
                .build_body(&request)
                .unwrap();
            assert_eq!(JsonValue::Object(body), expected);
        }
    }

    #[test]
    fn groups_summaries_by_reasoning_item_and_preserves_encrypted_only_items() {
        let request = ModelRequest::new(vec![ModelMessage::Assistant {
            content: AssistantMessageContent::Parts(vec![
                AssistantContentPart::Reasoning {
                    text: "First summary.".into(),
                    provider_options: Some(openai_options(json!({ "itemId": "rs_1" }))),
                },
                AssistantContentPart::Reasoning {
                    text: "Second summary.".into(),
                    provider_options: Some(openai_options(json!({
                        "itemId": "rs_1",
                        "reasoningEncryptedContent": "encrypted-1",
                    }))),
                },
                AssistantContentPart::Reasoning {
                    text: String::new(),
                    provider_options: Some(openai_options(json!({
                        "itemId": "rs_2",
                        "reasoningEncryptedContent": "encrypted-2",
                    }))),
                },
            ]),
            provider_options: None,
        }]);

        let body = CodexModel::new("gpt-5.6-luna")
            .unwrap()
            .build_body(&request)
            .unwrap();

        assert_eq!(
            body["input"],
            json!([
                {
                    "type": "reasoning",
                    "encrypted_content": "encrypted-1",
                    "summary": [
                        { "type": "summary_text", "text": "First summary." },
                        { "type": "summary_text", "text": "Second summary." },
                    ],
                },
                { "type": "reasoning", "encrypted_content": "encrypted-2", "summary": [] },
            ])
        );
    }
}
