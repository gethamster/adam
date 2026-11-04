//! Anthropic Messages API client (streaming).

use std::collections::BTreeMap;

use adam_definitions::BoxFuture;
use adam_protocol::{
    AssistantContentPart, AssistantMessageContent, JsonObject, JsonValue, ModelMessage,
    ToolContentPart, ToolResultContentPart, ToolResultOutput, UserContentPart, UserMessageContent,
};
use serde_json::json;

use crate::error::{ModelError, ModelResult};
use crate::http;
use crate::model::{LanguageModel, ModelStream};
use crate::model_auth::transport::{ModelAuth, send_authenticated};
use crate::providers::convert::{
    FileSource, anthropic_thinking_budget, file_source, provider_option, tool_result_is_error,
    tool_result_text,
};
use crate::sse::sse_events;
use crate::types::{
    ModelRequest, ModelStreamPart, ModelUsage, ResponseFormat, ToolChoice, ToolSpec,
};

pub const ANTHROPIC_DEFAULT_BASE_URL: &str = "https://api.anthropic.com/v1";
pub const ANTHROPIC_VERSION: &str = "2023-06-01";
const DEFAULT_MAX_TOKENS: u64 = 8_192;
const PROVIDER: &str = "anthropic.messages";
pub use super::anthropic_stream::parse_stream;

/// A direct Anthropic model.
#[derive(Clone)]
pub struct AnthropicModel {
    model_id: String,
    auth: ModelAuth,
    base_url: String,
    http_client: Option<reqwest::Client>,
    headers: BTreeMap<String, String>,
}

impl std::fmt::Debug for AnthropicModel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AnthropicModel")
            .field("model_id", &self.model_id)
            .field("base_url", &self.base_url)
            .finish()
    }
}

impl AnthropicModel {
    pub fn new(model_id: impl Into<String>, api_key: impl Into<ModelAuth>) -> Self {
        Self {
            model_id: model_id.into(),
            auth: api_key.into(),
            base_url: ANTHROPIC_DEFAULT_BASE_URL.to_string(),
            http_client: None,
            headers: BTreeMap::new(),
        }
    }
    /// Use a host-built transport with its own trust roots and redirect policy.
    /// Endpoint and credential ownership remain with the constructing host.
    pub fn with_http_client(mut self, client: reqwest::Client) -> Self {
        self.http_client = Some(client);
        self
    }
    pub fn with_base_url(mut self, base_url: impl Into<String>) -> Self {
        self.base_url = base_url.into().trim_end_matches('/').to_string();
        self
    }
    pub fn with_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.insert(name.into(), value.into());
        self
    }

    /// Builds the Messages API request body.
    pub fn build_body(&self, request: &ModelRequest) -> ModelResult<JsonObject> {
        self.prepare_body(request).map(|(body, _)| body)
    }

    fn prepare_body(&self, request: &ModelRequest) -> ModelResult<(JsonObject, Vec<String>)> {
        let mut body = JsonObject::new();
        body.insert("model".into(), json!(self.model_id));
        // Adaptive families reject a manual budget; older families keep their budget shape.
        let capabilities = super::anthropic_reasoning::capabilities(&self.model_id);
        let adaptive_thinking = capabilities.adaptive;
        let thinking_budget = if adaptive_thinking {
            None
        } else if request.reasoning == Some(adam_definitions::agent::Reasoning::Max) {
            Some(capabilities.max_output.unwrap_or(64_000) * 95 / 100)
        } else {
            anthropic_thinking_budget(request.reasoning)
        };
        let mut max_tokens = request
            .max_output_tokens
            .unwrap_or(DEFAULT_MAX_TOKENS + thinking_budget.unwrap_or(0));
        if request.reasoning == Some(adam_definitions::agent::Reasoning::Max)
            && let Some(budget) = thinking_budget
        {
            max_tokens = request
                .max_output_tokens
                .unwrap_or(DEFAULT_MAX_TOKENS)
                .saturating_add(budget)
                .min(capabilities.max_output.unwrap_or(64_000));
        }
        body.insert("max_tokens".into(), json!(max_tokens));
        let system: Vec<JsonValue> = request
            .system
            .iter()
            .map(|message| {
                let mut block = json!({ "type": "text", "text": message.content });
                attach_cache_control(&mut block, message.provider_options.as_ref());
                block
            })
            .collect();
        let mut system_messages = super::anthropic_system::SystemMessages::new(
            (!request.system.is_empty()).then_some(system),
        );
        body.insert(
            "messages".into(),
            JsonValue::Array(convert_messages(
                &request.messages,
                &mut system_messages,
                &request.tools,
            )?),
        );
        if let Some(system) = system_messages.system {
            body.insert("system".into(), JsonValue::Array(system));
        }
        if !request.tools.is_empty() {
            let tools: Vec<JsonValue> = request
                .tools
                .iter()
                .map(convert_tool)
                .collect::<ModelResult<_>>()?;
            body.insert("tools".into(), JsonValue::Array(tools));
            if let Some(choice) = &request.tool_choice {
                let value = match choice {
                    ToolChoice::Auto => json!({ "type": "auto" }),
                    ToolChoice::Required => json!({ "type": "any" }),
                    ToolChoice::None => json!({ "type": "none" }),
                    ToolChoice::Tool { tool_name } => json!({ "type": "tool", "name": tool_name }),
                };
                body.insert("tool_choice".into(), value);
            }
        }
        if let Some(temperature) = request.temperature {
            body.insert("temperature".into(), json!(temperature));
        }
        if adaptive_thinking {
            use adam_definitions::agent::Reasoning;
            let effort = match request.reasoning {
                None | Some(Reasoning::ProviderDefault) => None,
                Some(Reasoning::None) => {
                    body.insert("thinking".into(), json!({ "type": "disabled" }));
                    None
                }
                Some(Reasoning::Minimal | Reasoning::Low) => Some("low"),
                Some(Reasoning::Medium) => Some("medium"),
                Some(Reasoning::High) => Some("high"),
                Some(Reasoning::Xhigh) => Some("xhigh"),
                Some(Reasoning::Max) => Some("max"),
            };
            if let Some(effort) = effort {
                body.insert("thinking".into(), json!({ "type": "adaptive" }));
                body.insert("output_config".into(), json!({ "effort": effort }));
            }
        } else if let Some(budget) = thinking_budget {
            body.insert(
                "thinking".into(),
                json!({ "type": "enabled", "budget_tokens": budget }),
            );
        }
        let structured_mode = request
            .provider_namespace("anthropic")
            .and_then(|options| options.get("structuredOutputMode"));
        let structured_mode = match structured_mode {
            None => "auto",
            Some(JsonValue::String(mode))
                if matches!(mode.as_str(), "auto" | "jsonTool" | "outputFormat") =>
            {
                mode
            }
            Some(_) => {
                return Err(ModelError::config(
                    "Anthropic structuredOutputMode must be auto, jsonTool, or outputFormat.",
                ));
            }
        };
        if let Some(ResponseFormat::Json { schema, .. }) = &request.response_format {
            // Native structured output retains ordinary text blocks; the internal JSON
            // response tool is projected to text by the request-aware stream parser.
            let schema = schema.clone().unwrap_or_else(|| {
                json!({ "type": "object" })
                    .as_object()
                    .cloned()
                    .unwrap_or_default()
            });
            if capabilities.rejects_forced || structured_mode == "outputFormat" {
                body.entry("output_config").or_insert_with(|| json!({}))["format"] =
                    json!({"type":"json_schema", "schema":schema});
            } else {
                body.insert(
                "tools".into(),
                json!([{ "name": "json", "description": "Respond with the structured answer.", "input_schema": schema }]),
            );
                body.insert(
                    "tool_choice".into(),
                    json!({ "type": "tool", "name": "json", "disable_parallel_tool_use": true }),
                );
            }
        }
        body.insert("stream".into(), json!(true));
        if let Some(options) = request.provider_namespace("anthropic") {
            for (key, value) in options {
                if matches!(key.as_str(), "cacheControl" | "structuredOutputMode") {
                    continue;
                }
                let value = if key == "metadata" {
                    convert_request_metadata(value)?
                } else {
                    value.clone()
                };
                body.insert(key.clone(), value);
            }
        }
        let mut warnings = system_messages.warnings;
        warnings.extend(super::anthropic_reasoning::normalize(
            &mut body,
            capabilities,
        )?);
        super::anthropic_compaction::validate(&body)?;
        super::anthropic_safeguards::normalize(&mut body)?;
        Ok((body, warnings))
    }
}

/// The harness uses camelCase options; the Messages API only accepts `metadata.user_id`.
fn convert_request_metadata(value: &JsonValue) -> ModelResult<JsonValue> {
    let metadata = value
        .as_object()
        .ok_or_else(|| ModelError::config("Anthropic request metadata must be an object."))?;
    if metadata
        .keys()
        .any(|key| key != "userId" && key != "user_id")
    {
        return Err(ModelError::config(
            "Anthropic request metadata only supports userId or user_id.",
        ));
    }
    // A native authored override wins over the harness's default camelCase safety identifier.
    let user_id = metadata.get("user_id").or_else(|| metadata.get("userId"));
    match user_id {
        None => Ok(json!({})),
        Some(JsonValue::Null) => Ok(json!({ "user_id": null })),
        Some(JsonValue::String(user_id)) if user_id.chars().count() <= 512 => {
            Ok(json!({ "user_id": user_id }))
        }
        Some(_) => Err(ModelError::config(
            "Anthropic metadata user identifier must be a string of at most 512 characters or null.",
        )),
    }
}

pub(super) fn attach_cache_control(block: &mut JsonValue, options: Option<&JsonObject>) {
    if block["type"] == "fallback" {
        return;
    }
    if let Some(cache_control) = provider_option(options, "anthropic", "cacheControl")
        && let Some(object) = block.as_object_mut()
    {
        object.insert("cache_control".into(), cache_control.clone());
    }
}

fn convert_tool(tool: &ToolSpec) -> ModelResult<JsonValue> {
    let mut value = match tool {
        ToolSpec::Function {
            name,
            description,
            input_schema,
            ..
        } => {
            let mut object = json!({ "name": name, "input_schema": input_schema });
            if let Some(description) = description {
                object["description"] = json!(description);
            }
            object
        }
        ToolSpec::Provider { name, id, args, .. } => {
            let tool_type = match id.as_str() {
                "anthropic.tool_search_regex_20251119" => "tool_search_tool_regex_20251119",
                "anthropic.tool_search_bm25_20251119" => "tool_search_tool_bm25_20251119",
                _ => id.strip_prefix("anthropic.").unwrap_or(id),
            };
            if tool_type == "computer_toolset_20260801" {
                let mut object = json!({"type":tool_type});
                if let Some(configs) = args.get("configs") {
                    object["configs"] = super::anthropic_history::computer_configs(configs)?;
                }
                object
            } else {
                let wire_name = super::anthropic_history::provider_name(id, name);
                let mut object = json!({ "type": tool_type, "name": wire_name });
                for (key, value) in args {
                    object[key] = value.clone();
                }
                object
            }
        }
    };
    if value["type"] != "computer_toolset_20260801" {
        attach_cache_control(&mut value, tool.provider_options());
    }
    Ok(value)
}

fn convert_messages(
    messages: &[ModelMessage],
    system: &mut super::anthropic_system::SystemMessages,
    tools: &[ToolSpec],
) -> ModelResult<Vec<JsonValue>> {
    let mut out: Vec<JsonValue> = Vec::new();
    let mut last_user = None;
    for (index, message) in messages.iter().enumerate() {
        if !matches!(message, ModelMessage::System { .. }) {
            system.end_group();
        }
        match message {
            ModelMessage::System {
                content,
                provider_options,
            } => {
                if let Some(message) =
                    system.convert(messages, index, content, provider_options.as_ref())?
                {
                    out.push(message);
                }
            }
            ModelMessage::User {
                content,
                provider_options,
                ..
            } => {
                let mut blocks = match content {
                    UserMessageContent::Text(text) => vec![json!({ "type": "text", "text": text })],
                    UserMessageContent::Parts(parts) => parts
                        .iter()
                        .map(convert_user_part)
                        .collect::<ModelResult<Vec<_>>>()?,
                };
                if let Some(last) = blocks.last_mut() {
                    attach_cache_control(last, provider_options.as_ref());
                }
                let nonempty = !blocks.is_empty();
                push_message(&mut out, "user", blocks);
                if nonempty {
                    last_user = Some(out.len() - 1);
                }
            }
            ModelMessage::Assistant {
                content,
                provider_options,
            } => {
                let mut blocks = match content {
                    AssistantMessageContent::Text(text) => {
                        vec![json!({ "type": "text", "text": text })]
                    }
                    AssistantMessageContent::Parts(parts) => {
                        let mut blocks = Vec::new();
                        for part in parts {
                            if let AssistantContentPart::ToolResult {
                                output: ToolResultOutput::Content { value },
                                ..
                            } = part
                                && value
                                    .iter()
                                    .any(|part| matches!(part, ToolResultContentPart::File { .. }))
                            {
                                return Err(ModelError::config(
                                    "Anthropic provider-executed tagged file results are not supported yet.",
                                ));
                            }
                            let block = if matches!(part, AssistantContentPart::Custom { .. }) {
                                super::anthropic_custom::project(part)?
                            } else {
                                super::anthropic_history::assistant(
                                    part,
                                    tools,
                                    &mut system.warnings,
                                )
                            };
                            blocks.extend(block);
                        }
                        blocks
                    }
                };
                if let Some(last) = blocks.last_mut() {
                    attach_cache_control(last, provider_options.as_ref());
                }
                if !blocks.is_empty() {
                    push_message(&mut out, "assistant", blocks);
                }
            }
            ModelMessage::Tool {
                content,
                provider_options,
            } => {
                let mut blocks = Vec::new();
                for part in content {
                    if let ToolContentPart::ToolResult {
                        tool_call_id,
                        tool_name,
                        output,
                        provider_options,
                    } = part
                    {
                        let mut block = convert_tool_result(tool_call_id, output)?;
                        super::anthropic_history::decorate_client_result(
                            &mut block,
                            tool_name,
                            provider_options.as_ref(),
                            tools,
                        );
                        blocks.push(block);
                    }
                }
                if let Some(last) = blocks.last_mut() {
                    attach_cache_control(last, provider_options.as_ref());
                }
                if !blocks.is_empty() {
                    push_message(&mut out, "user", blocks);
                }
            }
        }
    }
    super::anthropic_history::normalize_callers(&mut out, last_user, &mut system.warnings);
    Ok(out)
}

/// Anthropic requires alternating roles; consecutive same-role messages are merged.
fn push_message(out: &mut Vec<JsonValue>, role: &str, blocks: Vec<JsonValue>) {
    if let Some(last) = out.last_mut()
        && last["role"] == role
        && let Some(content) = last["content"].as_array_mut()
    {
        content.extend(blocks);
        return;
    }
    out.push(json!({ "role": role, "content": blocks }));
}

fn convert_user_part(part: &UserContentPart) -> ModelResult<JsonValue> {
    Ok(match part {
        UserContentPart::Text {
            text,
            provider_options,
        } => {
            let mut block = json!({ "type": "text", "text": text });
            attach_cache_control(&mut block, provider_options.as_ref());
            block
        }
        UserContentPart::Image {
            image, media_type, ..
        } => {
            let media_type = media_type
                .clone()
                .unwrap_or_else(|| "image/png".to_string());
            let source = match file_source(image) {
                Some(FileSource::Url(url)) => json!({ "type": "url", "url": url }),
                Some(FileSource::Base64(data)) => {
                    json!({ "type": "base64", "media_type": media_type, "data": data })
                }
                None => return Err(unsupported_file()),
            };
            json!({ "type": "image", "source": source })
        }
        UserContentPart::File {
            data, media_type, ..
        } => {
            let source = match file_source(data) {
                Some(FileSource::Url(url)) => json!({ "type": "url", "url": url }),
                Some(FileSource::Base64(payload)) => {
                    if media_type == "text/plain" {
                        json!({ "type": "text", "media_type": "text/plain", "data": payload })
                    } else {
                        json!({ "type": "base64", "media_type": media_type, "data": payload })
                    }
                }
                None => return Err(unsupported_file()),
            };
            json!({ "type": "document", "source": source })
        }
    })
}

fn unsupported_file() -> ModelError {
    ModelError::Config("file references must be materialized before the model call".into())
}

fn convert_tool_result(tool_call_id: &str, output: &ToolResultOutput) -> ModelResult<JsonValue> {
    let content = match output {
        ToolResultOutput::Content { value } => JsonValue::Array(
            value
                .iter()
                .map(|part| {
                    Ok(match part {
                        ToolResultContentPart::File {
                            data, media_type, ..
                        } => super::anthropic_files::tool_file(data, media_type)?,
                        ToolResultContentPart::Text { text, .. } => {
                            json!({ "type": "text", "text": text })
                        }
                        ToolResultContentPart::Media {
                            data, media_type, ..
                        }
                        | ToolResultContentPart::FileData {
                            data, media_type, ..
                        } => json!({
                            "type": "image",
                            "source": { "type": "base64", "media_type": media_type, "data": data }
                        }),
                    })
                })
                .collect::<ModelResult<Vec<_>>>()?,
        ),
        other => json!(tool_result_text(other)),
    };
    let mut block =
        json!({ "type": "tool_result", "tool_use_id": tool_call_id, "content": content });
    if tool_result_is_error(output) {
        block["is_error"] = json!(true);
    }
    Ok(block)
}

impl LanguageModel for AnthropicModel {
    fn verified_terminal_usage(&self, part: &ModelStreamPart) -> Option<ModelUsage> {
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
            let (body, warnings) = self.prepare_body(&request)?;
            let json_response_tool =
                matches!(request.response_format, Some(ResponseFormat::Json { .. }))
                    && body
                        .get("tools")
                        .and_then(JsonValue::as_array)
                        .is_some_and(|tools| tools.len() == 1 && tools[0]["name"] == "json")
                    && body
                        .get("output_config")
                        .and_then(|config| config.get("format"))
                        .is_none_or(JsonValue::is_null);
            let betas = super::anthropic_compaction::beta_header(
                &body,
                self.headers.iter().chain(request.headers.iter()),
                request
                    .provider_namespace("anthropic")
                    .and_then(|options| options.get("anthropicBeta")),
            );
            let response =
                send_authenticated(PROVIDER, &self.auth, request.abort.as_ref(), |credential| {
                    let mut builder = self
                        .http_client
                        .clone()
                        .unwrap_or_else(http::credential_client)
                        .post(format!("{}/messages", self.base_url))
                        .header("anthropic-version", ANTHROPIC_VERSION)
                        .header("accept", "text/event-stream")
                        .json(&body);
                    builder = match credential.kind {
                        crate::model_auth::protocol::CredentialKind::ApiKey => {
                            builder.header("x-api-key", &credential.token)
                        }
                        crate::model_auth::protocol::CredentialKind::Oauth
                        | crate::model_auth::protocol::CredentialKind::Oidc => {
                            builder.bearer_auth(&credential.token)
                        }
                    };
                    for (name, value) in self.headers.iter().chain(request.headers.iter()) {
                        if !name.eq_ignore_ascii_case("anthropic-beta") {
                            builder = builder.header(name, value);
                        }
                    }
                    if let Some(betas) = &betas {
                        builder = builder.header("anthropic-beta", betas);
                    }
                    builder
                })
                .await?;
            let events = sse_events(http::body_stream(PROVIDER, response));
            Ok(super::convert::stream_warnings(
                super::anthropic_stream::parse_with_response_tool(
                    events,
                    request.abort.clone(),
                    request.tools.clone(),
                    json_response_tool,
                ),
                warnings,
            ))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::FinishReason;
    use crate::model::collect_stream;
    use crate::sse::SseParser;
    use crate::types::{GeneratedPart, SystemMessage};
    use adam_protocol::AssistantContentPart;

    fn events(raw: &str) -> Vec<crate::sse::SseEvent> {
        let mut parser = SseParser::new();
        let mut events = parser.feed(raw.as_bytes());
        events.extend(parser.finish());
        events
    }

    #[test]
    fn serializes_anthropic_safety_metadata_with_native_field_names() {
        let model = AnthropicModel::new("claude-sonnet-5", "k");
        for (metadata, expected) in [
            (
                json!({"userId": "opaque-owner"}),
                json!({"user_id": "opaque-owner"}),
            ),
            (
                json!({"user_id": "native-owner"}),
                json!({"user_id": "native-owner"}),
            ),
            (
                json!({"userId": "default-owner", "user_id": "authored-owner"}),
                json!({"user_id": "authored-owner"}),
            ),
            (json!({"userId": null}), json!({"user_id": null})),
            (json!({}), json!({})),
            (
                json!({"user_id": "é".repeat(512)}),
                json!({"user_id": "é".repeat(512)}),
            ),
        ] {
            let mut request = ModelRequest::new(vec![ModelMessage::user_text("hi")]);
            request.provider_options = json!({"anthropic": {"metadata": metadata}})
                .as_object()
                .cloned();
            let body = model.build_body(&request).unwrap();
            assert_eq!(body["metadata"], expected);
        }
    }

    #[test]
    fn rejects_invalid_anthropic_metadata_without_echoing_values() {
        let model = AnthropicModel::new("claude-sonnet-5", "k");
        for metadata in [
            json!({"email": "private@example.com"}),
            json!({"userId": 123}),
            json!({"user_id": false}),
            json!({"user_id": "secret".repeat(100)}),
            json!("private@example.com"),
            json!(null),
        ] {
            let mut request = ModelRequest::new(vec![ModelMessage::user_text("hi")]);
            request.provider_options = json!({"anthropic": {"metadata": metadata}})
                .as_object()
                .cloned();
            let error = model.build_body(&request).unwrap_err();
            assert!(matches!(error, ModelError::Config(_)));
            assert!(!error.to_string().contains("private"));
            assert!(!error.to_string().contains("secret"));
        }
    }

    #[test]
    fn sonnet_five_uses_adaptive_thinking_and_effort() {
        use adam_definitions::agent::Reasoning;
        for model_id in ["claude-sonnet-5", "claude-sonnet-5-20260901"] {
            let model = AnthropicModel::new(model_id, "k");
            for (reasoning, effort) in [
                (Reasoning::Minimal, "low"),
                (Reasoning::Low, "low"),
                (Reasoning::Medium, "medium"),
                (Reasoning::High, "high"),
                (Reasoning::Xhigh, "xhigh"),
            ] {
                let mut request = ModelRequest::new(vec![ModelMessage::user_text("hi")]);
                request.reasoning = Some(reasoning);
                request.max_output_tokens = Some(128_000);
                let body = model.build_body(&request).unwrap();
                assert_eq!(body["thinking"], json!({"type": "adaptive"}));
                assert_eq!(body["output_config"], json!({"effort": effort}));
                assert_eq!(body["max_tokens"], json!(128_000));
            }
        }
    }

    #[test]
    fn sonnet_five_preserves_provider_default_and_explicitly_disables_thinking() {
        use adam_definitions::agent::Reasoning;
        let model = AnthropicModel::new("claude-sonnet-5", "k");
        for reasoning in [
            None,
            Some(Reasoning::ProviderDefault),
            Some(Reasoning::None),
        ] {
            let mut request = ModelRequest::new(vec![ModelMessage::user_text("hi")]);
            request.reasoning = reasoning;
            let body = model.build_body(&request).unwrap();
            if reasoning == Some(Reasoning::None) {
                assert_eq!(body["thinking"], json!({"type": "disabled"}));
            } else {
                assert!(!body.contains_key("thinking"));
            }
            assert!(!body.contains_key("output_config"));
            assert_eq!(body["max_tokens"], json!(8192));
        }
    }

    #[test]
    fn builds_request_body() {
        let model = AnthropicModel::new("claude-sonnet-4-5", "k");
        let mut request = ModelRequest::new(vec![
            ModelMessage::user_text("hi"),
            ModelMessage::Assistant {
                content: AssistantMessageContent::Parts(vec![AssistantContentPart::ToolCall {
                    tool_call_id: "toolu_1".into(),
                    tool_name: "bash".into(),
                    input: json!({"command": "ls"}),
                    provider_executed: None,
                    provider_options: None,
                }]),
                provider_options: None,
            },
            ModelMessage::Tool {
                content: vec![ToolContentPart::ToolResult {
                    tool_call_id: "toolu_1".into(),
                    tool_name: "bash".into(),
                    output: ToolResultOutput::ErrorText {
                        value: "boom".into(),
                    },
                    provider_options: None,
                }],
                provider_options: None,
            },
        ]);
        request.system = vec![SystemMessage::new("be brief")];
        request.tools = vec![ToolSpec::function(
            "bash",
            Some("run".into()),
            json!({"type": "object"}).as_object().cloned().unwrap(),
        )];
        request.reasoning = Some(adam_definitions::agent::Reasoning::Low);
        let body = model.build_body(&request).unwrap();
        assert_eq!(body["max_tokens"], json!(8192 + 4096));
        assert_eq!(body["thinking"]["budget_tokens"], json!(4096));
        assert_eq!(body["messages"].as_array().unwrap().len(), 3);
        assert_eq!(body["messages"][2]["role"], "user");
        assert_eq!(body["messages"][2]["content"][0]["is_error"], json!(true));
        assert_eq!(body["tools"][0]["input_schema"]["type"], "object");
    }

    #[test]
    fn renders_a_cached_base_system_block_before_an_uncached_dynamic_block() {
        let model = AnthropicModel::new("claude-sonnet-5", "k");
        let mut request = ModelRequest::new(vec![ModelMessage::user_text("hi")]);
        let mut base = SystemMessage::new("base prompt");
        base.provider_options = Some(crate::prompt_cache::anthropic_cache_marker_with_ttl(Some(
            adam_definitions::agent::PromptCacheTtl::OneHour,
        )));
        request.system = vec![base, SystemMessage::new("retry note")];
        let body = model.build_body(&request).unwrap();
        assert_eq!(
            body["system"],
            json!([
                {
                    "type": "text",
                    "text": "base prompt",
                    "cache_control": { "type": "ephemeral", "ttl": "1h" },
                },
                { "type": "text", "text": "retry note" },
            ])
        );
    }

    #[tokio::test]
    async fn surfaces_a_stream_error_event_with_its_provider_error_type() {
        use futures::StreamExt;
        let raw = concat!(
            "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"model\":\"claude\",\"usage\":{\"input_tokens\":1}}}\n\n",
            "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\",\"message\":\"Overloaded\"}}\n\n",
        );
        let parts: Vec<ModelStreamPart> =
            parse_stream(futures::stream::iter(events(raw).into_iter().map(Ok)), None)
                .filter_map(|part| async move { part.ok() })
                .collect()
                .await;
        assert!(
            parts.contains(&ModelStreamPart::Error {
                message: "Overloaded".into(),
                error_type: Some("overloaded_error".into()),
            }),
            "{parts:?}"
        );
    }

    #[tokio::test]
    async fn parses_stream() {
        let raw = concat!(
            "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"model\":\"claude\",\"usage\":{\"input_tokens\":10,\"cache_read_input_tokens\":2,\"cache_creation_input_tokens\":1}}}\n\n",
            "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
            "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"Hel\"}}\n\n",
            "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"lo\"}}\n\n",
            "event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
            "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":1,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_1\",\"name\":\"bash\",\"input\":{}}}\n\n",
            "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"command\\\":\"}}\n\n",
            "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"\\\"ls\\\"}\"}}\n\n",
            "event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":1}\n\n",
            "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"},\"usage\":{\"output_tokens\":7}}\n\n",
            "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
        );
        let stream = parse_stream(futures::stream::iter(events(raw).into_iter().map(Ok)), None);
        let result = collect_stream(stream).await.unwrap();
        assert_eq!(result.text(), "Hello");
        assert_eq!(result.finish_reason, Some(FinishReason::ToolCalls));
        assert_eq!(result.usage.output_tokens, 7);
        assert_eq!(result.usage.cache_read_tokens, 2);
        assert_eq!(result.response.id.as_deref(), Some("msg_1"));
        let call = result.tool_calls().next().unwrap();
        match call {
            GeneratedPart::ToolCall {
                tool_name, input, ..
            } => {
                assert_eq!(tool_name, "bash");
                assert_eq!(input, &json!({"command": "ls"}));
            }
            _ => panic!(),
        }
    }
}
