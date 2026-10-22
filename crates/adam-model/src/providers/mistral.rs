//! Native Mistral Chat text boundary. Conversations and richer content remain separate work.
use std::collections::BTreeMap;

use adam_definitions::{BoxFuture, agent::Reasoning};
use adam_protocol::{
    AssistantContentPart, AssistantMessageContent, JsonObject, JsonValue, ModelMessage,
    UserContentPart, UserMessageContent,
};
use serde_json::json;

use super::OpenAiChatModel;
use crate::model_auth::transport::{ModelAuth, apply_bearer, send_authenticated_raw};
use crate::{
    FinishReason, GenerateResult, LanguageModel, ModelError, ModelRequest, ModelResult,
    ModelStream, ModelStreamPart, ModelUsage, ResponseFormat,
};

pub const MISTRAL_DEFAULT_BASE_URL: &str = "https://api.mistral.ai/v1";

/// Additive native Chat text client. Explicit-base compatible descriptors retain their old adapter.
/// Native array output, tools, media and reasoning configuration are not yet implemented.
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
        validate_text_request(request)?;
        let (structured, strict) = schema_options(request)?;
        let mut prepared = request.clone();
        // Match the provider schema's stripping of unknown keys; options never replace authority.
        prepared.provider_options = None;
        prepared.reasoning = None;
        let mut body = self.inner.build_body(&prepared)?;
        body.remove("stream_options");
        body.remove("max_completion_tokens");
        body.remove("tool_choice");
        if let Some(max) = request.max_output_tokens {
            body.insert("max_tokens".into(), json!(max));
        }
        if let Some(ResponseFormat::Json { schema, .. }) = &request.response_format {
            if structured && schema.is_some() {
                body["response_format"]["json_schema"]["strict"] = json!(strict);
            } else {
                body.insert("response_format".into(), json!({"type":"json_object"}));
                inject_guidance(&mut body, schema.as_ref());
            }
        }
        normalize_text_messages(&mut body);
        Ok(body)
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
            let mut body = self.build_body(&request)?;
            body.insert("stream".into(), json!(false));
            let response = self.send(&request, &body, "application/json").await?;
            let value =
                super::json_completion::read(self.provider(), response, request.abort.as_ref())
                    .await?;
            let chunk = super::chat_completion::completion_chunk(self.provider(), value)?;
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
            crate::model::collect_stream(super::openai_chat::parse_mistral_chat_stream(
                events,
                request.abort,
            ))
            .await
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
            let mut body = self.build_body(&request)?;
            body.insert("stream".into(), json!(true));
            let response = self.send(&request, &body, "text/event-stream").await?;
            let events = super::mistral_sse::events(
                crate::http::body_stream(self.provider(), response),
                request.abort.clone(),
            );
            Ok(super::openai_chat::parse_mistral_chat_stream(
                events,
                request.abort,
            ))
        })
    }
}
fn validate_text_request(request: &ModelRequest) -> ModelResult<()> {
    let unsupported = || {
        ModelError::config(
            "Native Mistral currently supports text history without tools, media or reasoning configuration.",
        )
    };
    if !request.tools.is_empty()
        || request
            .reasoning
            .is_some_and(|r| r != Reasoning::ProviderDefault)
    {
        return Err(unsupported());
    }
    for message in &request.messages {
        let supported = match message {
            ModelMessage::System { .. } => true,
            ModelMessage::User {
                content: UserMessageContent::Text(_),
                ..
            } => true,
            ModelMessage::User {
                content: UserMessageContent::Parts(parts),
                ..
            } => parts
                .iter()
                .all(|p| matches!(p, UserContentPart::Text { .. })),
            ModelMessage::Assistant {
                content: AssistantMessageContent::Text(_),
                ..
            } => true,
            ModelMessage::Assistant {
                content: AssistantMessageContent::Parts(parts),
                ..
            } => parts
                .iter()
                .all(|p| matches!(p, AssistantContentPart::Text { .. })),
            ModelMessage::Tool { .. } => false,
        };
        if !supported {
            return Err(unsupported());
        }
    }
    Ok(())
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

/// Validate consumed native shapes before usage/finish state changes. This is a limited native
/// text contract, not the full upstream schema or a validation change for compatible adapters.
pub(super) fn validate_chunk(chunk: &JsonValue) -> ModelResult<()> {
    let invalid = || ModelError::Parse {
        provider: "mistral.chat".into(),
        message: "Invalid or unsupported native Mistral stream response.".into(),
    };
    if !chunk.is_object() || chunk.get("error").is_some() {
        return Err(invalid());
    }
    for key in ["id", "model"] {
        if chunk
            .get(key)
            .is_some_and(|v| !v.is_null() && !v.is_string())
        {
            return Err(invalid());
        }
    }
    if chunk
        .get("created")
        .is_some_and(|v| !v.is_null() && !v.is_number())
        || chunk
            .get("usage")
            .is_some_and(|v| !v.is_null() && !v.is_object())
    {
        return Err(invalid());
    }
    for choice in chunk["choices"].as_array().ok_or_else(invalid)? {
        let delta = choice
            .get("delta")
            .filter(|v| v.is_object())
            .ok_or_else(invalid)?;
        if !choice.is_object()
            || choice
                .get("finish_reason")
                .is_some_and(|v| !v.is_null() && !v.is_string())
            || choice.get("index").is_some_and(|v| !v.is_number())
            || delta.get("role").is_some_and(|v| v != "assistant")
            || delta
                .get("content")
                .is_some_and(|v| !v.is_null() && !v.is_string())
            || delta
                .get("tool_calls")
                .is_some_and(|v| !v.is_null() && v.as_array().is_none_or(|v| !v.is_empty()))
        {
            return Err(invalid());
        }
    }
    Ok(())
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
    for key in [
        "safePrompt",
        "documentImageLimit",
        "documentPageLimit",
        "parallelToolCalls",
        "promptCacheKey",
        "reasoningEffort",
    ] {
        if options.is_some_and(|o| o.contains_key(key)) {
            return Err(ModelError::config(format!(
                "Native Mistral {key} is not implemented."
            )));
        }
    }
    Ok((structured, strict))
}

fn normalize_text_messages(body: &mut JsonObject) {
    let messages = body
        .get_mut("messages")
        .and_then(JsonValue::as_array_mut)
        .expect("common builder supplies messages");
    let last = messages.len().checked_sub(1);
    for (index, message) in messages.iter_mut().enumerate() {
        if message["role"] == "user"
            && let Some(text) = message["content"].as_str()
        {
            message["content"] = json!([{"type":"text","text":text}]);
        }
        if message["role"] == "assistant" {
            if message["content"].is_null() {
                message["content"] = json!("");
            }
            if Some(index) == last {
                message["prefix"] = json!(true);
            }
        }
    }
}
