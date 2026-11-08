//! OpenAI Chat Completions client (streaming); also used for OpenAI-compatible gateways.

use std::collections::BTreeMap;

use adam_definitions::BoxFuture;
use adam_protocol::{
    AssistantContentPart, AssistantMessageContent, JsonObject, JsonValue, ModelMessage,
    ToolContentPart, UserContentPart, UserMessageContent,
};
use serde_json::json;

use crate::error::{ModelError, ModelResult};
use crate::http;
use crate::model::{LanguageModel, ModelStream};
use crate::model_auth::transport::{ModelAuth, apply_bearer, send_authenticated};
use crate::providers::convert::{file_data_url, openai_reasoning_effort};
use crate::sse::sse_events;
use crate::types::{
    ModelRequest, ModelStreamPart, ModelUsage, ResponseFormat, ToolChoice, ToolSpec,
};

pub use super::openai_chat_stream::{parse_chat_stream, read_usage};

pub const OPENAI_DEFAULT_BASE_URL: &str = "https://api.openai.com/v1";

/// A Chat Completions model against OpenAI or any compatible endpoint.
#[derive(Clone)]
pub struct OpenAiChatModel {
    provider: String,
    model_id: String,
    auth: ModelAuth,
    base_url: String,
    http_client: Option<reqwest::Client>,
    headers: BTreeMap<String, String>,
    /// Provider-options namespace to read (`openai` or `gateway`).
    options_namespace: String,
    compatible_tool_content: bool,
}

impl std::fmt::Debug for OpenAiChatModel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OpenAiChatModel")
            .field("provider", &self.provider)
            .field("model_id", &self.model_id)
            .field("base_url", &self.base_url)
            .finish()
    }
}

impl OpenAiChatModel {
    pub fn new(model_id: impl Into<String>, api_key: impl Into<ModelAuth>) -> Self {
        Self {
            provider: "openai.chat".to_string(),
            model_id: model_id.into(),
            auth: api_key.into(),
            base_url: OPENAI_DEFAULT_BASE_URL.to_string(),
            http_client: None,
            headers: BTreeMap::new(),
            options_namespace: "openai".to_string(),
            compatible_tool_content: false,
        }
    }
    pub fn with_base_url(mut self, base_url: impl Into<String>) -> Self {
        self.base_url = base_url.into().trim_end_matches('/').to_string();
        self
    }
    /// Use a host-built transport with its own trust roots and redirect policy.
    /// Endpoint and credential ownership remain with the constructing host.
    pub fn with_http_client(mut self, client: reqwest::Client) -> Self {
        self.http_client = Some(client);
        self
    }
    pub fn with_provider(
        mut self,
        provider: impl Into<String>,
        namespace: impl Into<String>,
    ) -> Self {
        self.provider = provider.into();
        self.options_namespace = namespace.into();
        self
    }
    /// Factory-level compatible Chat capability; request provider options cannot activate it.
    pub fn with_compatible_tool_content(mut self, enabled: bool) -> Self {
        self.compatible_tool_content = enabled;
        self
    }
    fn content_mode(&self) -> super::chat_tool_content::Mode {
        use super::chat_tool_content::Mode;
        if super::deepseek::is_provider(&self.provider) {
            Mode::DeepSeek
        } else if matches!(
            self.provider.as_str(),
            "openai.chat" | "groq.chat" | "mistral.chat" | "gateway"
        ) {
            Mode::Native
        } else {
            Mode::Compatible(self.compatible_tool_content)
        }
    }
    pub fn with_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.insert(name.into(), value.into());
        self
    }
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// Executes the JSON Chat completion endpoint (`doGenerate`), retaining audio transcripts.
    /// Ordinary `LanguageModel::generate` retains stream collection unless `stream:false` is
    /// explicitly selected in this adapter's provider options.
    pub fn generate_nonstream(
        &self,
        request: ModelRequest,
    ) -> BoxFuture<'_, ModelResult<crate::GenerateResult>> {
        Box::pin(async move {
            if request.is_aborted() {
                return Err(ModelError::Aborted);
            }
            let (mut body, warnings) = self.prepare_body(&request)?;
            body.insert("stream".into(), json!(false));
            body.remove("stream_options");
            let response = self.send_body(&request, &body, "application/json").await?;
            super::chat_completion::collect_response(
                &self.provider,
                response,
                request.abort.as_ref(),
                warnings,
            )
            .await
        })
    }

    pub(super) async fn send_body(
        &self,
        request: &ModelRequest,
        body: &JsonObject,
        accept: &str,
    ) -> ModelResult<reqwest::Response> {
        send_authenticated(
            &self.provider,
            &self.auth,
            request.abort.as_ref(),
            |credential| {
                let builder = self
                    .http_client
                    .clone()
                    .unwrap_or_else(http::credential_client)
                    .post(format!("{}/chat/completions", self.base_url));
                let mut builder = if self.provider == "azure.deepseek" {
                    builder.header("api-key", &credential.token)
                } else {
                    apply_bearer(builder, credential)
                }
                .header("accept", accept)
                .json(body);
                for (name, value) in self.headers.iter().chain(request.headers.iter()) {
                    builder = builder.header(name, value);
                }
                builder
            },
        )
        .await
    }

    /// Builds the Chat Completions request body.
    pub fn build_body(&self, request: &ModelRequest) -> ModelResult<JsonObject> {
        self.prepare_body(request).map(|(body, _)| body)
    }

    pub(super) fn prepare_body(
        &self,
        request: &ModelRequest,
    ) -> ModelResult<(JsonObject, Vec<String>)> {
        let mode = self.content_mode();
        if matches!(mode, super::chat_tool_content::Mode::Native) {
            super::convert::reject_tagged_tool_files(&request.messages)?;
        }
        let mut content_warnings = Vec::new();
        let mut body = JsonObject::new();
        body.insert("model".into(), json!(self.model_id));
        body.insert(
            "messages".into(),
            JsonValue::Array(convert_messages(
                request,
                &self.provider,
                &self.model_id,
                mode,
                &self.options_namespace,
                &mut content_warnings,
            )?),
        );
        if !request.tools.is_empty() {
            let tools: Vec<JsonValue> = request
                .tools
                .iter()
                .filter_map(|tool| match tool {
                    ToolSpec::Function {
                        name,
                        description,
                        input_schema,
                        ..
                    } => {
                        let mut function = json!({ "name": name, "parameters": input_schema });
                        if let Some(description) = description {
                            function["description"] = json!(description);
                        }
                        Some(json!({ "type": "function", "function": function }))
                    }
                    ToolSpec::Provider { id, args, .. } => {
                        // Chat Completions only knows OpenAI's own hosted tools.
                        id.strip_prefix("openai.").map(|tool_type| {
                            let mut tool = json!({ "type": tool_type });
                            for (key, value) in args {
                                tool[key] = value.clone();
                            }
                            tool
                        })
                    }
                })
                .collect();
            if !tools.is_empty() {
                body.insert("tools".into(), JsonValue::Array(tools));
            }
            if let Some(choice) = &request.tool_choice {
                let value = match choice {
                    ToolChoice::Auto => json!("auto"),
                    ToolChoice::None => json!("none"),
                    ToolChoice::Required => json!("required"),
                    ToolChoice::Tool { tool_name } => {
                        json!({ "type": "function", "function": { "name": tool_name } })
                    }
                };
                body.insert("tool_choice".into(), value);
            }
        }
        if let Some(max) = request.max_output_tokens {
            body.insert("max_completion_tokens".into(), json!(max));
        }
        if let Some(temperature) = request.temperature {
            body.insert("temperature".into(), json!(temperature));
        }
        if let Some(effort) = openai_reasoning_effort(request.reasoning) {
            body.insert("reasoning_effort".into(), json!(effort));
        }
        match &request.response_format {
            Some(ResponseFormat::Json {
                schema: Some(schema),
                name,
                description,
            }) => {
                let mut json_schema = json!({
                    "name": name.clone().unwrap_or_else(|| "response".to_string()),
                    "schema": schema,
                    "strict": false,
                });
                if let Some(description) = description {
                    json_schema["description"] = json!(description);
                }
                body.insert(
                    "response_format".into(),
                    json!({ "type": "json_schema", "json_schema": json_schema }),
                );
            }
            Some(ResponseFormat::Json { schema: None, .. }) => {
                body.insert("response_format".into(), json!({ "type": "json_object" }));
            }
            _ => {}
        }
        body.insert("stream".into(), json!(true));
        body.insert("stream_options".into(), json!({ "include_usage": true }));
        if let Some(options) = request.provider_namespace(&self.options_namespace) {
            for (key, value) in options {
                if key != "supportsMultiPartToolContent" {
                    body.insert(key.clone(), value.clone());
                }
            }
        }
        if self.provider == "moonshotai.chat" {
            super::moonshot_schema::normalize_body(&mut body)?;
        }
        let warnings = if super::deepseek::is_provider(&self.provider) {
            super::deepseek::normalize_body(&mut body, &self.provider, &self.model_id, request)?
        } else if self.provider == "openai.chat" {
            let mut warnings = super::openai_capabilities::chat(&self.model_id, &mut body)?;
            warnings.extend(super::openai_schema::normalize_body(&mut body)?);
            if body
                .remove("reasoningSummary")
                .is_some_and(|value| !value.is_null())
            {
                warnings.push("reasoningSummary is supported only by the Responses API; omitting it from Chat Completions.".into());
            }
            warnings
        } else {
            Vec::new()
        };
        content_warnings.extend(warnings);
        Ok((body, content_warnings))
    }
}

fn convert_messages(
    request: &ModelRequest,
    provider: &str,
    model_id: &str,
    mode: super::chat_tool_content::Mode,
    namespace: &str,
    warnings: &mut Vec<String>,
) -> ModelResult<Vec<JsonValue>> {
    let reference_provider = provider.split('.').next().unwrap_or(provider).trim();
    let deepseek = super::deepseek::is_provider(provider);
    let current_deepseek = deepseek && super::deepseek::current_reasoning_protocol(model_id);
    let last_user = request
        .messages
        .iter()
        .rposition(|message| matches!(message, ModelMessage::User { .. }));
    let mut out = Vec::new();
    for system in &request.system {
        out.push(json!({ "role": "system", "content": system.content }));
    }
    for (index, message) in request.messages.iter().enumerate() {
        match message {
            ModelMessage::System { content, .. } => {
                out.push(json!({ "role": "system", "content": content }));
            }
            ModelMessage::User { content, .. } => {
                let content = match content {
                    UserMessageContent::Text(text) => json!(text),
                    UserMessageContent::Parts(parts) => JsonValue::Array(
                        parts
                            .iter()
                            .map(|part| {
                                if matches!(mode, super::chat_tool_content::Mode::Compatible(_)) {
                                    super::chat_tool_content::user(part, reference_provider)
                                } else {
                                    convert_user_part(part)
                                }
                            })
                            .collect::<ModelResult<Vec<_>>>()?,
                    ),
                };
                out.push(json!({ "role": "user", "content": content }));
            }
            ModelMessage::Assistant { content, .. } => {
                let mut text = String::new();
                let mut reasoning: Option<String> = None;
                let mut tool_calls = Vec::new();
                match content {
                    AssistantMessageContent::Text(value) => text.push_str(value),
                    AssistantMessageContent::Parts(parts) => {
                        for part in parts {
                            match part {
                                AssistantContentPart::Text { text: value, .. } => {
                                    text.push_str(value);
                                }
                                AssistantContentPart::Reasoning { text, .. }
                                    if deepseek
                                        && (current_deepseek
                                            || last_user.is_none_or(|last| index > last)) =>
                                {
                                    reasoning.get_or_insert_with(String::new).push_str(text);
                                }
                                AssistantContentPart::ToolCall {
                                    tool_call_id,
                                    tool_name,
                                    input,
                                    provider_executed,
                                    provider_options,
                                    ..
                                } if !provider_executed.unwrap_or(false) => {
                                    let mut call = json!({
                                        "id": tool_call_id,
                                        "type": "function",
                                        "function": {
                                            "name": tool_name,
                                            "arguments": serde_json::to_string(input).unwrap_or_default(),
                                        }
                                    });
                                    if let Some(extra) = provider_options
                                        .as_ref()
                                        .and_then(|options| options.get("openaiChat"))
                                        .and_then(|options| options.get("extraContent"))
                                    {
                                        call["extra_content"] = extra.clone();
                                    }
                                    tool_calls.push(call);
                                }
                                _ => {}
                            }
                        }
                    }
                }
                let mut message = json!({ "role": "assistant" });
                message["content"] = if text.is_empty() && !deepseek {
                    JsonValue::Null
                } else {
                    json!(text)
                };
                if current_deepseek || reasoning.is_some() {
                    message["reasoning_content"] = json!(reasoning.unwrap_or_default());
                }
                if !tool_calls.is_empty() {
                    message["tool_calls"] = JsonValue::Array(tool_calls);
                }
                out.push(message);
            }
            ModelMessage::Tool { content, .. } => {
                for part in content {
                    if let ToolContentPart::ToolResult {
                        tool_call_id,
                        output,
                        provider_options,
                        ..
                    } = part
                    {
                        let message = json!({
                            "role": "tool",
                            "tool_call_id": tool_call_id,
                            "content": super::chat_tool_content::output(mode, output, namespace, reference_provider, warnings)?,
                        });
                        out.push(
                            if matches!(mode, super::chat_tool_content::Mode::Compatible(_)) {
                                super::chat_tool_content::metadata(
                                    message,
                                    provider_options.as_ref(),
                                )
                            } else {
                                message
                            },
                        );
                    }
                }
            }
        }
    }
    Ok(out)
}

fn convert_user_part(part: &UserContentPart) -> ModelResult<JsonValue> {
    Ok(match part {
        UserContentPart::Text { text, .. } => json!({ "type": "text", "text": text }),
        UserContentPart::Image {
            image, media_type, ..
        } => {
            let media_type = media_type.as_deref().unwrap_or("image/png");
            let url = file_data_url(image, media_type).ok_or_else(unsupported_file)?;
            json!({ "type": "image_url", "image_url": { "url": url } })
        }
        UserContentPart::File {
            data,
            media_type,
            filename,
            ..
        } => {
            let url = file_data_url(data, media_type).ok_or_else(unsupported_file)?;
            json!({
                "type": "file",
                "file": {
                    "filename": filename.clone().unwrap_or_else(|| "file".to_string()),
                    "file_data": url,
                }
            })
        }
    })
}

fn unsupported_file() -> ModelError {
    ModelError::Config("file references must be materialized before the model call".into())
}

impl LanguageModel for OpenAiChatModel {
    fn verified_terminal_usage(&self, part: &ModelStreamPart) -> Option<ModelUsage> {
        crate::model::verified_terminal_usage(part)
    }
    fn provider(&self) -> &str {
        &self.provider
    }
    fn model_id(&self) -> &str {
        &self.model_id
    }
    fn generate(&self, request: ModelRequest) -> BoxFuture<'_, ModelResult<crate::GenerateResult>> {
        if request
            .provider_namespace(&self.options_namespace)
            .and_then(|options| options.get("stream"))
            == Some(&json!(false))
        {
            return self.generate_nonstream(request);
        }
        Box::pin(async move { crate::model::collect_stream(self.stream(request).await?).await })
    }
    fn stream(&self, request: ModelRequest) -> BoxFuture<'_, ModelResult<ModelStream>> {
        Box::pin(async move {
            if request.is_aborted() {
                return Err(ModelError::Aborted);
            }
            let (mut body, warnings) = self.prepare_body(&request)?;
            body.insert("stream".into(), json!(true));
            let response = self.send_body(&request, &body, "text/event-stream").await?;
            let events = sse_events(http::body_stream(&self.provider, response));
            let stream = if self.provider == "openai.chat" {
                super::openai_chat_stream::parse_native_chat_stream(
                    &self.provider,
                    events,
                    request.abort.clone(),
                )
            } else {
                parse_chat_stream(&self.provider, events, request.abort.clone())
            };
            Ok(super::convert::stream_warnings(stream, warnings))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::collect_stream;
    use crate::sse::SseParser;
    use crate::types::{FinishReason, GeneratedPart};

    #[test]
    fn builds_body() {
        let model = OpenAiChatModel::new("gpt-5.6", "k");
        let mut request = ModelRequest::new(vec![ModelMessage::user_text("hi")]);
        request.system = vec![crate::types::SystemMessage::new("sys")];
        request.reasoning = Some(adam_definitions::agent::Reasoning::High);
        request.tools = vec![ToolSpec::function(
            "bash",
            None,
            json!({"type": "object"}).as_object().cloned().unwrap(),
        )];
        let body = model.build_body(&request).unwrap();
        assert_eq!(body["messages"][0]["role"], "developer");
        assert_eq!(body["reasoning_effort"], "high");
        assert_eq!(body["tools"][0]["function"]["name"], "bash");
        assert_eq!(body["stream_options"]["include_usage"], json!(true));
    }

    #[tokio::test]
    async fn parses_chat_stream() {
        let raw = concat!(
            "data: {\"id\":\"c1\",\"model\":\"gpt\",\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"Hi\"}}]}\n\n",
            "data: {\"id\":\"c1\",\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"function\":{\"name\":\"bash\",\"arguments\":\"\"}}]}}]}\n\n",
            "data: {\"id\":\"c1\",\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"{\\\"command\\\":\\\"ls\\\"}\"}}]}}]}\n\n",
            "data: {\"id\":\"c1\",\"choices\":[{\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\n",
            "data: {\"id\":\"c1\",\"choices\":[],\"usage\":{\"prompt_tokens\":12,\"completion_tokens\":5,\"prompt_tokens_details\":{\"cached_tokens\":4}}}\n\n",
            "data: [DONE]\n\n",
        );
        let mut parser = SseParser::new();
        let events = parser.feed(raw.as_bytes());
        let stream = parse_chat_stream(
            "openai.chat",
            futures::stream::iter(events.into_iter().map(Ok)),
            None,
        );
        let result = collect_stream(stream).await.unwrap();
        assert_eq!(result.text(), "Hi");
        assert_eq!(result.finish_reason, Some(FinishReason::ToolCalls));
        assert_eq!(result.usage.input_tokens, 8);
        assert_eq!(result.usage.cache_read_tokens, 4);
        match result.tool_calls().next().unwrap() {
            GeneratedPart::ToolCall {
                tool_call_id,
                input,
                ..
            } => {
                assert_eq!(tool_call_id, "call_1");
                assert_eq!(input, &json!({"command": "ls"}));
            }
            _ => panic!(),
        }
    }
}
