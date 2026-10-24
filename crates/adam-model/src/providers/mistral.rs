//! Native Mistral Chat. Conversations uses a separate API and is deliberately not selected here.
use std::collections::BTreeMap;

use adam_definitions::BoxFuture;
use adam_protocol::{JsonObject, JsonValue};
use serde_json::json;

use super::OpenAiChatModel;
use crate::model_auth::transport::{ModelAuth, apply_bearer, send_authenticated_raw};
use crate::{
    FinishReason, GenerateResult, LanguageModel, ModelError, ModelRequest, ModelResult,
    ModelStream, ModelStreamPart, ModelUsage, ResponseFormat,
};

pub const MISTRAL_DEFAULT_BASE_URL: &str = "https://api.mistral.ai/v1";

#[path = "mistral_media.rs"]
pub(super) mod media;
#[path = "mistral_request.rs"]
mod request;
#[path = "mistral_response.rs"]
mod response;

/// Native Chat client. Existing explicit-base compatible descriptors retain their adapter.
#[derive(Clone)]
pub struct MistralChatModel {
    inner: OpenAiChatModel,
    auth: ModelAuth,
    headers: BTreeMap<String, String>,
}
impl std::fmt::Debug for MistralChatModel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MistralChatModel")
            .field("model_id", &self.model_id())
            .field("base_url", &self.base_url())
            .finish()
    }
}
impl MistralChatModel {
    pub fn new(model_id: impl Into<String>, auth: impl Into<ModelAuth>) -> Self {
        let auth = auth.into();
        Self {
            inner: OpenAiChatModel::new(model_id, auth.clone())
                .with_provider("mistral.chat", "mistral")
                .with_base_url(MISTRAL_DEFAULT_BASE_URL),
            auth,
            headers: BTreeMap::new(),
        }
    }
    /// Explicit native endpoint override, distinct from an existing compatible model descriptor.
    pub fn with_base_url(self, url: impl Into<String>) -> Self {
        Self {
            inner: self.inner.with_base_url(url),
            ..self
        }
    }
    pub fn with_header(self, name: impl Into<String>, value: impl Into<String>) -> Self {
        let mut headers = self.headers.clone();
        headers.insert(name.into(), value.into());
        Self { headers, ..self }
    }
    pub fn base_url(&self) -> &str {
        self.inner.base_url()
    }
    pub fn build_body(&self, request: &ModelRequest) -> ModelResult<JsonObject> {
        self.prepare_body(request).map(|(body, _)| body)
    }
    fn prepare_body(&self, request: &ModelRequest) -> ModelResult<(JsonObject, Vec<String>)> {
        let (structured, strict) = schema_options(request)?;
        let mut body = JsonObject::from_iter([("model".into(), json!(self.model_id()))]);
        if let Some(max) = request.max_output_tokens {
            body.insert("max_tokens".into(), json!(max));
        }
        let warnings = request::prepare(request, &mut body, self.model_id())?;
        if let Some(ResponseFormat::Json {
            schema,
            name,
            description,
        }) = &request.response_format
        {
            if structured && let Some(schema) = schema {
                let mut format = json!({"schema":schema,"strict":strict,"name":name.as_deref().unwrap_or("response")});
                if let Some(description) = description {
                    format["description"] = json!(description);
                }
                body.insert(
                    "response_format".into(),
                    json!({"type":"json_schema","json_schema":format}),
                );
            } else {
                body.insert("response_format".into(), json!({"type":"json_object"}));
                inject_guidance(&mut body, schema.as_ref());
            }
        }
        Ok((body, warnings))
    }
    async fn send(
        &self,
        request: &ModelRequest,
        body: &JsonObject,
        accept: &str,
    ) -> ModelResult<reqwest::Response> {
        let response = send_authenticated_raw(
            self.provider(),
            &self.auth,
            request.abort.as_ref(),
            |credential| {
                let mut builder = apply_bearer(
                    crate::http::credential_client()
                        .post(format!("{}/chat/completions", self.base_url()))
                        .header("accept", accept)
                        .json(body),
                    credential,
                );
                let mut headers = self.headers.clone();
                headers.extend(request.headers.clone());
                for (name, value) in headers {
                    builder = builder.header(&name, &value);
                }
                builder
            },
        )
        .await?;
        super::mistral_transport::project_response(response, request.abort.as_ref()).await
    }
    pub fn generate_nonstream(
        &self,
        request: ModelRequest,
    ) -> BoxFuture<'_, ModelResult<GenerateResult>> {
        Box::pin(async move {
            if request.is_aborted() {
                return Err(ModelError::Aborted);
            }
            let (mut body, warnings) = self.prepare_body(&request)?;
            body.insert("stream".into(), json!(false));
            let response = self.send(&request, &body, "application/json").await?;
            let value =
                super::json_completion::read(self.provider(), response, request.abort.as_ref())
                    .await?;
            let chunk = response::completion(value)?;
            let events = futures::stream::iter([
                Ok(crate::sse::SseEvent {
                    data: chunk.to_string(),
                    ..Default::default()
                }),
                Ok(crate::sse::SseEvent {
                    data: "[DONE]".into(),
                    ..Default::default()
                }),
            ]);
            crate::model::collect_stream(response::parse(events, request.abort, warnings)).await
        })
    }
}
impl LanguageModel for MistralChatModel {
    fn provider(&self) -> &str {
        "mistral.chat"
    }
    fn model_id(&self) -> &str {
        self.inner.model_id()
    }
    fn verified_terminal_usage(&self, part: &ModelStreamPart) -> Option<ModelUsage> {
        crate::model::verified_terminal_usage(part)
    }
    fn generate(&self, request: ModelRequest) -> BoxFuture<'_, ModelResult<GenerateResult>> {
        if request
            .provider_namespace("mistral")
            .and_then(|o| o.get("stream"))
            == Some(&json!(false))
        {
            self.generate_nonstream(request)
        } else {
            Box::pin(async move { crate::model::collect_stream(self.stream(request).await?).await })
        }
    }
    fn stream(&self, request: ModelRequest) -> BoxFuture<'_, ModelResult<ModelStream>> {
        Box::pin(async move {
            if request.is_aborted() {
                return Err(ModelError::Aborted);
            }
            let (mut body, warnings) = self.prepare_body(&request)?;
            body.insert("stream".into(), json!(true));
            let response = self.send(&request, &body, "text/event-stream").await?;
            let events = super::mistral_sse::events(
                crate::http::body_stream(self.provider(), response),
                request.abort.clone(),
            );
            Ok(response::parse(events, request.abort, warnings))
        })
    }
}
fn inject_guidance(body: &mut JsonObject, schema: Option<&JsonObject>) {
    let guidance = match schema {
        Some(schema) => format!(
            "JSON schema:\n{}\nYou MUST answer with a JSON object that matches the JSON schema above.",
            serde_json::to_string(schema).expect("JSON schema serializes")
        ),
        None => "You MUST answer with JSON.".into(),
    };
    let messages = body
        .get_mut("messages")
        .and_then(JsonValue::as_array_mut)
        .expect("common builder supplies messages");
    if messages.first().is_some_and(|m| m["role"] == "system") {
        let original = messages[0]["content"].as_str().unwrap_or_default();
        messages[0]["content"] = json!(if original.is_empty() {
            guidance
        } else {
            format!("{original}\n\n{guidance}")
        });
    } else {
        messages.insert(0, json!({"role":"system","content":guidance}));
    }
}
pub(super) fn finish_reason(raw: &str) -> FinishReason {
    match raw {
        "stop" => FinishReason::Stop,
        "length" | "model_length" => FinishReason::Length,
        "tool_calls" => FinishReason::ToolCalls,
        "error" => FinishReason::Error,
        _ => FinishReason::Other,
    }
}

fn schema_options(request: &ModelRequest) -> ModelResult<(bool, bool)> {
    let options = match request
        .provider_options
        .as_ref()
        .and_then(|v| v.get("mistral"))
    {
        None => None,
        Some(JsonValue::Object(options)) => Some(options),
        Some(_) => return Err(ModelError::config("Mistral options must be an object.")),
    };
    let boolean = |key: &str, default| match options.and_then(|o| o.get(key)) {
        None => Ok(default),
        Some(JsonValue::Bool(value)) => Ok(*value),
        Some(_) => Err(ModelError::config(format!(
            "Mistral {key} must be a boolean."
        ))),
    };
    let structured = boolean("structuredOutputs", true)?;
    let strict = boolean("strictJsonSchema", false)?;
    boolean("stream", true)?;
    Ok((structured, strict))
}
