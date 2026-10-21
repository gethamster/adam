//! Anthropic Messages API client (streaming).

use std::collections::BTreeMap;

use adam_definitions::BoxFuture;
use adam_protocol::{
    AssistantContentPart, AssistantMessageContent, JsonObject, JsonValue, ModelMessage,
    ToolContentPart, ToolResultContentPart, ToolResultOutput, UserContentPart, UserMessageContent,
};
use futures::StreamExt;
use serde_json::json;

use crate::error::{ModelError, ModelResult};
use crate::http;
use crate::model::{LanguageModel, ModelStream};
use crate::model_auth::transport::{ModelAuth, send_authenticated};
use crate::providers::convert::{
    FileSource, anthropic_finish_reason, anthropic_thinking_budget, file_source, parse_tool_input,
    provider_option, tool_result_is_error, tool_result_text,
};
use crate::sse::sse_events;
use crate::types::{
    FinishReason, ModelRequest, ModelStreamPart, ModelUsage, ResponseFormat, ResponseMetadata,
    ToolChoice, ToolSpec,
};

pub const ANTHROPIC_DEFAULT_BASE_URL: &str = "https://api.anthropic.com/v1";
pub const ANTHROPIC_VERSION: &str = "2023-06-01";
const DEFAULT_MAX_TOKENS: u64 = 8_192;
const PROVIDER: &str = "anthropic.messages";

/// A direct Anthropic model.
#[derive(Clone)]
pub struct AnthropicModel {
    model_id: String,
    auth: ModelAuth,
    base_url: String,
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
            headers: BTreeMap::new(),
        }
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
            JsonValue::Array(convert_messages(&request.messages, &mut system_messages)?),
        );
        if let Some(system) = system_messages.system {
            body.insert("system".into(), JsonValue::Array(system));
        }
        if !request.tools.is_empty() {
            let tools: Vec<JsonValue> = request.tools.iter().map(convert_tool).collect();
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
        if let Some(ResponseFormat::Json { schema, .. }) = &request.response_format {
            // Anthropic has no native JSON mode; the caller's schema is advertised as a tool
            // the model must call, which `evaluate` unwraps.
            let schema = schema.clone().unwrap_or_else(|| {
                json!({ "type": "object" })
                    .as_object()
                    .cloned()
                    .unwrap_or_default()
            });
            if capabilities.rejects_forced {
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
                if key == "cacheControl" {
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

fn attach_cache_control(block: &mut JsonValue, options: Option<&JsonObject>) {
    if let Some(cache_control) = provider_option(options, "anthropic", "cacheControl")
        && let Some(object) = block.as_object_mut()
    {
        object.insert("cache_control".into(), cache_control.clone());
    }
}

fn convert_tool(tool: &ToolSpec) -> JsonValue {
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
            let tool_type = id.strip_prefix("anthropic.").unwrap_or(id);
            let mut object = json!({ "type": tool_type, "name": name });
            for (key, value) in args {
                object[key] = value.clone();
            }
            object
        }
    };
    attach_cache_control(&mut value, tool.provider_options());
    value
}

fn convert_messages(
    messages: &[ModelMessage],
    system: &mut super::anthropic_system::SystemMessages,
) -> ModelResult<Vec<JsonValue>> {
    let mut out: Vec<JsonValue> = Vec::new();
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
                push_message(&mut out, "user", blocks);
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
                        parts.iter().filter_map(convert_assistant_part).collect()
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
                let mut blocks: Vec<JsonValue> = content
                    .iter()
                    .filter_map(|part| match part {
                        ToolContentPart::ToolResult {
                            tool_call_id,
                            output,
                            ..
                        } => Some(convert_tool_result(tool_call_id, output)),
                        ToolContentPart::ToolApprovalResponse { .. } => None,
                    })
                    .collect();
                if let Some(last) = blocks.last_mut() {
                    attach_cache_control(last, provider_options.as_ref());
                }
                if !blocks.is_empty() {
                    push_message(&mut out, "user", blocks);
                }
            }
        }
    }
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

fn convert_assistant_part(part: &AssistantContentPart) -> Option<JsonValue> {
    match part {
        AssistantContentPart::Text {
            text,
            provider_options,
        } => {
            if text.is_empty() {
                None
            } else if provider_option(provider_options.as_ref(), "anthropic", "type")
                .and_then(JsonValue::as_str)
                == Some("compaction")
            {
                let mut block = json!({"type":"compaction", "content":text});
                if let Some(signature) =
                    provider_option(provider_options.as_ref(), "anthropic", "signature")
                        .and_then(JsonValue::as_str)
                {
                    block["signature"] = json!(signature);
                }
                attach_cache_control(&mut block, provider_options.as_ref());
                Some(block)
            } else {
                Some(json!({ "type": "text", "text": text }))
            }
        }
        AssistantContentPart::Reasoning {
            text,
            provider_options,
        } => {
            let signature = provider_option(provider_options.as_ref(), "anthropic", "signature")
                .and_then(JsonValue::as_str);
            let redacted = provider_option(provider_options.as_ref(), "anthropic", "redactedData")
                .and_then(JsonValue::as_str);
            match (signature, redacted) {
                (Some(signature), _) => {
                    Some(json!({ "type": "thinking", "thinking": text, "signature": signature }))
                }
                (None, Some(data)) => Some(json!({ "type": "redacted_thinking", "data": data })),
                // Unsigned reasoning cannot be replayed; the provider rejects it.
                (None, None) => None,
            }
        }
        AssistantContentPart::ToolCall {
            tool_call_id,
            tool_name,
            input,
            provider_executed,
            ..
        } => {
            let block_type = if provider_executed.unwrap_or(false) {
                "server_tool_use"
            } else {
                "tool_use"
            };
            Some(
                json!({ "type": block_type, "id": tool_call_id, "name": tool_name, "input": input }),
            )
        }
        AssistantContentPart::ToolResult {
            tool_call_id,
            tool_name,
            output,
            ..
        } => Some(json!({
            "type": format!("{tool_name}_tool_result"),
            "tool_use_id": tool_call_id,
            "content": tool_result_value(output),
        })),
        AssistantContentPart::File { .. } | AssistantContentPart::ToolApprovalRequest { .. } => {
            None
        }
    }
}

fn tool_result_value(output: &ToolResultOutput) -> JsonValue {
    match output {
        ToolResultOutput::Json { value } | ToolResultOutput::ErrorJson { value } => value.clone(),
        other => json!(tool_result_text(other)),
    }
}

fn convert_tool_result(tool_call_id: &str, output: &ToolResultOutput) -> JsonValue {
    let content = match output {
        ToolResultOutput::Content { value } => JsonValue::Array(
            value
                .iter()
                .map(|part| match part {
                    ToolResultContentPart::Text { text } => json!({ "type": "text", "text": text }),
                    ToolResultContentPart::Media { data, media_type }
                    | ToolResultContentPart::FileData {
                        data, media_type, ..
                    } => json!({
                        "type": "image",
                        "source": { "type": "base64", "media_type": media_type, "data": data }
                    }),
                })
                .collect(),
        ),
        other => json!(tool_result_text(other)),
    };
    let mut block =
        json!({ "type": "tool_result", "tool_use_id": tool_call_id, "content": content });
    if tool_result_is_error(output) {
        block["is_error"] = json!(true);
    }
    block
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
            let betas = super::anthropic_compaction::beta_header(
                &body,
                self.headers.iter().chain(request.headers.iter()),
                request
                    .provider_namespace("anthropic")
                    .and_then(|options| options.get("anthropicBeta")),
            );
            let response =
                send_authenticated(PROVIDER, &self.auth, request.abort.as_ref(), |credential| {
                    let mut builder = http::credential_client()
                        .post(format!("{}/messages", self.base_url))
                        .header("x-api-key", &credential.token)
                        .header("anthropic-version", ANTHROPIC_VERSION)
                        .header("accept", "text/event-stream")
                        .json(&body);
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
                parse_stream(events, request.abort.clone()),
                warnings,
            ))
        })
    }
}

#[derive(Default)]
struct StreamState {
    blocks: BTreeMap<u64, Block>,
    usage: ModelUsage,
    input_received: bool,
    output_received: bool,
    usage_invalid: bool,
    iterations: Option<JsonValue>,
    safeguard_results: Option<JsonValue>,
    finish_reason: FinishReason,
    finished: bool,
}

enum Block {
    Text {
        id: String,
    },
    Compaction {
        id: String,
    },
    Thinking {
        id: String,
        signature: Option<String>,
    },
    ToolUse {
        id: String,
        name: String,
        input: String,
        provider_executed: bool,
    },
}

/// Turns Anthropic SSE events into stream parts.
pub fn parse_stream<S>(
    events: S,
    abort: Option<adam_definitions::context::CancelToken>,
) -> ModelStream
where
    S: futures::Stream<Item = ModelResult<crate::sse::SseEvent>> + Send + 'static,
{
    let state = StreamState {
        finish_reason: FinishReason::Unknown,
        ..Default::default()
    };
    let started =
        futures::stream::once(async { Ok(ModelStreamPart::StreamStart { warnings: vec![] }) });
    let parts = futures::stream::unfold(
        (Box::pin(events), state, std::collections::VecDeque::new()),
        move |(mut events, mut state, mut queue)| {
            let abort = abort.clone();
            async move {
                loop {
                    if let Some(part) = queue.pop_front() {
                        return Some((part, (events, state, queue)));
                    }
                    if state.finished {
                        return None;
                    }
                    if abort.as_ref().is_some_and(|token| token.is_cancelled()) {
                        state.finished = true;
                        return Some((Err(ModelError::Aborted), (events, state, queue)));
                    }
                    match events.next().await {
                        Some(Ok(event)) => match handle_event(&mut state, &event) {
                            Ok(parts) => queue.extend(parts.into_iter().map(Ok)),
                            Err(error) => {
                                state.finished = true;
                                return Some((Err(error), (events, state, queue)));
                            }
                        },
                        Some(Err(error)) => {
                            state.finished = true;
                            return Some((Err(error), (events, state, queue)));
                        }
                        None => {
                            state.finished = true;
                            queue.push_back(Ok(ModelStreamPart::Finish {
                                finish_reason: state.finish_reason,
                                usage: state.usage,
                                provider_metadata: None,
                            }));
                        }
                    }
                }
            }
        },
    );
    Box::pin(started.chain(parts))
}

fn parse_error(message: impl Into<String>) -> ModelError {
    ModelError::Parse {
        provider: PROVIDER.to_string(),
        message: message.into(),
    }
}

fn handle_event(
    state: &mut StreamState,
    event: &crate::sse::SseEvent,
) -> ModelResult<Vec<ModelStreamPart>> {
    if event.data.trim().is_empty() {
        return Ok(vec![]);
    }
    let data: JsonValue =
        serde_json::from_str(&event.data).map_err(|e| parse_error(e.to_string()))?;
    let event_type = data
        .get("type")
        .and_then(JsonValue::as_str)
        .or(event.event.as_deref())
        .unwrap_or("");
    let mut parts = Vec::new();
    match event_type {
        "message_start" => {
            let message = &data["message"];
            let usage = &message["usage"];
            state.usage_invalid |= state.input_received
                || usage["input_tokens"].as_u64().is_none()
                || [
                    "cache_read_input_tokens",
                    "cache_creation_input_tokens",
                    "output_tokens",
                ]
                .iter()
                .any(|key| {
                    usage
                        .get(*key)
                        .is_some_and(|value| value.as_u64().is_none())
                });
            state.input_received = true;
            state.usage.input_tokens = usage["input_tokens"].as_u64().unwrap_or(0);
            state.usage.cache_read_tokens = usage["cache_read_input_tokens"].as_u64().unwrap_or(0);
            state.usage.cache_write_tokens =
                usage["cache_creation_input_tokens"].as_u64().unwrap_or(0);
            parts.push(ModelStreamPart::ResponseMetadata(ResponseMetadata {
                id: message["id"].as_str().map(str::to_string),
                model_id: message["model"].as_str().map(str::to_string),
                timestamp: None,
            }));
        }
        "content_block_start" => {
            let index = data["index"].as_u64().unwrap_or(0);
            let block = &data["content_block"];
            match block["type"].as_str().unwrap_or("") {
                "text" => {
                    let id = format!("text_{index}");
                    state.blocks.insert(index, Block::Text { id: id.clone() });
                    parts.push(ModelStreamPart::TextStart {
                        id,
                        provider_metadata: None,
                    });
                }
                "compaction" => {
                    let id = format!("compaction_{index}");
                    state
                        .blocks
                        .insert(index, Block::Compaction { id: id.clone() });
                    let mut metadata = json!({"anthropic":{"type":"compaction"}});
                    if let Some(signature) = block["signature"].as_str() {
                        metadata["anthropic"]["signature"] = json!(signature);
                    }
                    parts.push(ModelStreamPart::TextStart {
                        id: id.clone(),
                        provider_metadata: metadata.as_object().cloned(),
                    });
                    if block["signature"].is_string()
                        && let Some(content) =
                            block["content"].as_str().filter(|text| !text.is_empty())
                    {
                        parts.push(ModelStreamPart::TextDelta {
                            id,
                            delta: content.into(),
                        });
                    }
                }
                "thinking" | "redacted_thinking" => {
                    let id = format!("reasoning_{index}");
                    state.blocks.insert(
                        index,
                        Block::Thinking {
                            id: id.clone(),
                            signature: None,
                        },
                    );
                    parts.push(ModelStreamPart::ReasoningStart {
                        id: id.clone(),
                        provider_metadata: None,
                    });
                    if let Some(redacted) = block["data"].as_str() {
                        parts.push(ModelStreamPart::ReasoningEnd {
                            id,
                            provider_metadata: Some(
                                json!({ "anthropic": { "redactedData": redacted } })
                                    .as_object()
                                    .cloned()
                                    .unwrap_or_default(),
                            ),
                        });
                        state.blocks.remove(&index);
                    }
                }
                "tool_use" | "server_tool_use" => {
                    let id = block["id"].as_str().unwrap_or("").to_string();
                    let name = block["name"].as_str().unwrap_or("").to_string();
                    let provider_executed = block["type"] == "server_tool_use";
                    state.blocks.insert(
                        index,
                        Block::ToolUse {
                            id: id.clone(),
                            name: name.clone(),
                            input: String::new(),
                            provider_executed,
                        },
                    );
                    parts.push(ModelStreamPart::ToolInputStart {
                        id,
                        tool_name: name,
                        provider_executed,
                    });
                }
                other if other.ends_with("_tool_result") => {
                    let tool_name = other.trim_end_matches("_tool_result").to_string();
                    let is_error = block["content"]["type"]
                        .as_str()
                        .is_some_and(|t| t.ends_with("_error"));
                    parts.push(ModelStreamPart::ToolResult {
                        tool_call_id: block["tool_use_id"].as_str().unwrap_or("").to_string(),
                        tool_name,
                        result: block["content"].clone(),
                        is_error,
                    });
                }
                _ => {}
            }
        }
        "content_block_delta" => {
            let index = data["index"].as_u64().unwrap_or(0);
            let delta = &data["delta"];
            match (
                state.blocks.get_mut(&index),
                delta["type"].as_str().unwrap_or(""),
            ) {
                (Some(Block::Text { id }), "text_delta") => {
                    parts.push(ModelStreamPart::TextDelta {
                        id: id.clone(),
                        delta: delta["text"].as_str().unwrap_or("").to_string(),
                    });
                }
                (Some(Block::Compaction { id }), "compaction_delta") => {
                    parts.push(ModelStreamPart::TextDelta {
                        id: id.clone(),
                        delta: delta["content"].as_str().unwrap_or("").to_string(),
                    });
                }
                (Some(Block::Thinking { id, .. }), "thinking_delta") => {
                    parts.push(ModelStreamPart::ReasoningDelta {
                        id: id.clone(),
                        delta: delta["thinking"].as_str().unwrap_or("").to_string(),
                    });
                }
                (Some(Block::Thinking { signature, .. }), "signature_delta") => {
                    let existing = signature.take().unwrap_or_default();
                    *signature = Some(existing + delta["signature"].as_str().unwrap_or(""));
                }
                (Some(Block::ToolUse { id, input, .. }), "input_json_delta") => {
                    let partial = delta["partial_json"].as_str().unwrap_or("");
                    input.push_str(partial);
                    parts.push(ModelStreamPart::ToolInputDelta {
                        id: id.clone(),
                        delta: partial.to_string(),
                    });
                }
                _ => {}
            }
        }
        "content_block_stop" => {
            let index = data["index"].as_u64().unwrap_or(0);
            match state.blocks.remove(&index) {
                Some(Block::Text { id } | Block::Compaction { id }) => {
                    parts.push(ModelStreamPart::TextEnd {
                        id,
                        provider_metadata: None,
                    })
                }
                Some(Block::Thinking { id, signature }) => {
                    parts.push(ModelStreamPart::ReasoningEnd {
                        id,
                        provider_metadata: signature.map(|signature| {
                            json!({ "anthropic": { "signature": signature } })
                                .as_object()
                                .cloned()
                                .unwrap_or_default()
                        }),
                    })
                }
                Some(Block::ToolUse {
                    id,
                    name,
                    input,
                    provider_executed,
                }) => {
                    parts.push(ModelStreamPart::ToolInputEnd { id: id.clone() });
                    let (parsed, invalid) = parse_tool_input(&input);
                    parts.push(ModelStreamPart::ToolCall {
                        tool_call_id: id,
                        tool_name: name,
                        input: parsed,
                        raw_input: input,
                        provider_executed,
                        invalid,
                        provider_metadata: None,
                    });
                }
                None => {}
            }
        }
        "message_delta" => {
            if let Some(verdict) = data["delta"]
                .get("safeguard_results")
                .filter(|value| !value.is_null())
            {
                state.safeguard_results = Some(verdict.clone());
            }
            if let Some(iterations) = data["usage"]
                .get("iterations")
                .filter(|value| !value.is_null())
            {
                state.iterations = Some(iterations.clone());
            }
            for key in [
                "input_tokens",
                "output_tokens",
                "cache_read_input_tokens",
                "cache_creation_input_tokens",
            ] {
                if let Some(value) = data["usage"].get(key) {
                    state.usage_invalid |= value.as_u64().is_none();
                }
            }
            state.output_received |= data["usage"]["output_tokens"].as_u64().is_some();
            if let Some(reason) = data["delta"]["stop_reason"].as_str() {
                state.finish_reason = anthropic_finish_reason(Some(reason));
            }
            if let Some(output) = data["usage"]["output_tokens"].as_u64() {
                state.usage.output_tokens = output;
            }
            if let Some(input) = data["usage"]["input_tokens"].as_u64() {
                state.usage.input_tokens = input;
            }
            if let Some(cached) = data["usage"]["cache_read_input_tokens"].as_u64() {
                state.usage.cache_read_tokens = cached;
            }
            if let Some(cached) = data["usage"]["cache_creation_input_tokens"].as_u64() {
                state.usage.cache_write_tokens = cached;
            }
        }
        "message_stop" => {
            state.finished = true;
            let iterations = state
                .iterations
                .as_ref()
                .map(|iterations| {
                    super::anthropic_compaction::apply_iterations(&mut state.usage, iterations)
                })
                .transpose()?;
            let valid = state.input_received
                && state.output_received
                && !state.usage_invalid
                && state
                    .usage
                    .input_tokens
                    .checked_add(state.usage.cache_read_tokens)
                    .and_then(|n| n.checked_add(state.usage.cache_write_tokens))
                    .is_some();
            let mut metadata = if valid {
                crate::model::terminal_usage_metadata()
            } else {
                JsonObject::new()
            };
            if let Some(iterations) = iterations {
                metadata.insert("anthropic".into(), json!({"iterations":iterations}));
            }
            if let Some(verdict) = &state.safeguard_results {
                metadata.entry("anthropic").or_insert_with(|| json!({}))["safeguardResults"] =
                    verdict.clone();
            }
            parts.push(ModelStreamPart::Finish {
                finish_reason: state.finish_reason,
                usage: state.usage,
                provider_metadata: (!metadata.is_empty()).then_some(metadata),
            });
        }
        "error" => {
            state.usage_invalid = true;
            // The AI SDK surfaces Anthropic's `error` event as a stream error part carrying the
            // provider's `{ type, message }`; the harness classifies it by `type`
            // (`overloaded_error` retries), so the type must survive.
            let message = data["error"]["message"]
                .as_str()
                .unwrap_or("unknown Anthropic stream error")
                .to_string();
            parts.push(ModelStreamPart::Error {
                message,
                error_type: data["error"]["type"].as_str().map(str::to_string),
            });
        }
        _ => {}
    }
    Ok(parts)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::collect_stream;
    use crate::sse::SseParser;
    use crate::types::{GeneratedPart, SystemMessage};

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
