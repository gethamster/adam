//! OpenAI Responses API client (streaming).

use std::collections::BTreeMap;

use adam_definitions::BoxFuture;
use adam_protocol::{
    AssistantContentPart, AssistantMessageContent, JsonObject, JsonValue, ModelMessage,
    ToolContentPart, UserMessageContent,
};
use futures::StreamExt;
use serde_json::json;

use crate::error::{ModelError, ModelResult};
use crate::http;
use crate::model::{LanguageModel, ModelStream};
use crate::model_auth::transport::{ModelAuth, apply_bearer, send_authenticated};
use crate::providers::convert::{openai_reasoning_effort, parse_tool_input, provider_option};
use crate::providers::openai_chat::OPENAI_DEFAULT_BASE_URL;
use crate::sse::{SseEvent, sse_events};
use crate::types::{
    FinishReason, ModelRequest, ModelStreamPart, ModelUsage, ResponseFormat, ResponseMetadata,
    ToolChoice, ToolSpec,
};

const PROVIDER: &str = "openai.responses";
#[path = "openai_budget.rs"]
mod budget;

/// A direct OpenAI model on the Responses API.
#[derive(Clone)]
pub struct OpenAiResponsesModel {
    model_id: String,
    auth: ModelAuth,
    base_url: String,
    http_client: Option<reqwest::Client>,
    headers: BTreeMap<String, String>,
    file_policy: super::openai_responses_files::FilePolicy,
}

impl std::fmt::Debug for OpenAiResponsesModel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OpenAiResponsesModel")
            .field("model_id", &self.model_id)
            .field("base_url", &self.base_url)
            .finish()
    }
}

impl OpenAiResponsesModel {
    /// Executes a native JSON Responses request. Ordinary `generate` keeps stream collection
    /// unless the caller explicitly selects `openai.stream:false`.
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
            let response = self
                .send_response(&request, &body, "application/json")
                .await?;
            super::responses_completion::collect_response(response, &request, warnings).await
        })
    }
    pub fn new(model_id: impl Into<String>, api_key: impl Into<ModelAuth>) -> Self {
        Self {
            model_id: model_id.into(),
            auth: api_key.into(),
            base_url: OPENAI_DEFAULT_BASE_URL.to_string(),
            http_client: None,
            headers: BTreeMap::new(),
            file_policy: Default::default(),
        }
    }
    pub(super) fn with_file_policy(
        mut self,
        policy: super::openai_responses_files::FilePolicy,
    ) -> Self {
        self.file_policy = policy;
        self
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

    /// Builds the Responses API request body.
    pub fn build_body(&self, request: &ModelRequest) -> ModelResult<JsonObject> {
        self.prepare_body(request).map(|(body, _)| body)
    }

    pub(crate) fn prepare_body(
        &self,
        request: &ModelRequest,
    ) -> ModelResult<(JsonObject, Vec<String>)> {
        super::convert::reject_tagged_tool_files(&request.messages)?;
        super::openai_responses_tools::validate_choice(request)?;
        let mut body = JsonObject::new();
        let files = super::openai_responses_files::Files::new(self.file_policy, request)?;
        let (input, mut warnings) = super::openai_reasoning::input(&self.model_id, request, files)?;
        body.insert("model".into(), json!(self.model_id));
        if !request.system.is_empty() {
            let instructions: Vec<&str> =
                request.system.iter().map(|m| m.content.as_str()).collect();
            body.insert("instructions".into(), json!(instructions.join("\n\n")));
        }
        body.insert("input".into(), JsonValue::Array(input));
        if !request.tools.is_empty() {
            let tools: Vec<JsonValue> = request
                .tools
                .iter()
                .filter(|tool| !super::openai_responses_tools::omitted(tool))
                .filter_map(|tool| match tool {
                    ToolSpec::Function {
                        name,
                        description,
                        input_schema,
                        provider_options,
                        strict,
                        ..
                    } => {
                        let mut function = json!({
                            "type": "function",
                            "name": name,
                            "parameters": input_schema,
                            "strict": strict.unwrap_or(false),
                        });
                        if let Some(schema) = super::openai_function_output::schema(tool) {
                            function["output_schema"] = schema.clone();
                        }
                        if let Some(description) = description {
                            function["description"] = json!(description);
                        }
                        match super::openai_capabilities::async_tool(
                            &self.model_id,
                            name,
                            provider_options.as_ref(),
                            &mut warnings,
                        ) {
                            Ok(Some(value)) => {
                                function["async"] = json!(value);
                            }
                            Ok(None) => {}
                            Err(error) => return Some(Err(error)),
                        }
                        Some(Ok(function))
                    }
                    ToolSpec::Provider { id, args, .. }
                        if matches!(
                            id.as_str(),
                            "openai.web_search" | "openai.web_search_preview"
                        ) =>
                    {
                        Some(super::openai_web_search::prepare_tool(id, args))
                    }
                    ToolSpec::Provider { id, args, .. } if id == "openai.shell" => {
                        Some(super::openai_shell::prepare(args))
                    }
                    ToolSpec::Provider { id, args, .. } => {
                        id.strip_prefix("openai.").map(|tool_type| {
                            let mut tool = json!({ "type": tool_type });
                            for (key, value) in args {
                                tool[key] = value.clone();
                            }
                            Ok(tool)
                        })
                    }
                })
                .collect::<ModelResult<Vec<_>>>()?;
            body.insert("tools".into(), JsonValue::Array(tools));
            if let Some(choice) = &request.tool_choice {
                let value = match choice {
                    ToolChoice::Auto => json!("auto"),
                    ToolChoice::None => json!("none"),
                    ToolChoice::Required => json!("required"),
                    ToolChoice::Tool { tool_name } => {
                        // Only declared hosted tools change wire kind. A native function may
                        // legitimately use a reserved-looking name such as `web_search`.
                        let hosted = request.tools.iter().find_map(|tool| match tool {
                            ToolSpec::Provider { name, id, .. }
                                if name == tool_name
                                    && matches!(
                                        id.as_str(),
                                        "openai.web_search" | "openai.web_search_preview"
                                    ) =>
                            {
                                id.strip_prefix("openai.")
                            }
                            _ => None,
                        });
                        super::openai_shell::choice(tool_name, &request.tools).unwrap_or_else(
                            || match hosted {
                                Some(kind) => json!({ "type": kind }),
                                None => json!({ "type": "function", "name": tool_name }),
                            },
                        )
                    }
                };
                body.insert("tool_choice".into(), value);
            }
        }
        if let Some(max) = request.max_output_tokens {
            body.insert("max_output_tokens".into(), json!(max));
        }
        let reasoning_effort = openai_reasoning_effort(request.reasoning);
        // Final sampling compatibility uses the last positioned update, after provider options.
        if let Some(temperature) = request.temperature {
            body.insert("temperature".into(), json!(temperature));
        }
        if let Some(effort) = reasoning_effort {
            body.insert(
                "reasoning".into(),
                json!({ "effort": effort, "summary": "auto" }),
            );
            body.insert("include".into(), json!(["reasoning.encrypted_content"]));
        }
        if let Some(ResponseFormat::Json { schema, name, .. }) = &request.response_format {
            let format = match schema {
                Some(schema) => json!({
                    "type": "json_schema",
                    "name": name.clone().unwrap_or_else(|| "response".to_string()),
                    "schema": schema,
                    "strict": false,
                }),
                None => json!({ "type": "json_object" }),
            };
            body.insert("text".into(), json!({ "format": format }));
        }
        body.insert("store".into(), json!(false));
        body.insert("stream".into(), json!(true));
        if let Some(options) = request.provider_namespace("openai") {
            for (key, value) in options {
                if !matches!(key.as_str(), "allowedTools" | "passThroughUnsupportedFiles") {
                    body.insert(key.clone(), value.clone());
                }
            }
        }
        super::openai_responses_tools::apply_choice(&mut body, request, &mut warnings)?;
        super::openai_web_search::include_sources(&mut body, &request.tools)?;
        warnings.extend(super::openai_reasoning::normalize(
            &self.model_id,
            &mut body,
        )?);
        warnings.extend(super::openai_schema::normalize_body(&mut body)?);
        Ok((body, warnings))
    }
}

pub(super) fn convert_input(
    messages: &[ModelMessage],
    request: &ModelRequest,
    reasoning_model: bool,
    files: super::openai_responses_files::Files,
    warnings: &mut Vec<String>,
) -> ModelResult<Vec<JsonValue>> {
    let options = request.provider_namespace("openai");
    let conversation = options
        .and_then(|options| options.get("conversation"))
        .is_some_and(|value| !value.is_null());
    let previous_response = options
        .and_then(|options| {
            options
                .get("previousResponseId")
                .or_else(|| options.get("previous_response_id"))
        })
        .is_some_and(|value| !value.is_null());
    let store = options
        .and_then(|options| options.get("store"))
        .and_then(JsonValue::as_bool)
        == Some(true);
    let mut out = Vec::new();
    for message in messages {
        match message {
            ModelMessage::System { content, .. } => {
                out.push(json!({ "role": "system", "content": content }));
            }
            ModelMessage::User { content, .. } => {
                let content = match content {
                    UserMessageContent::Text(text) => {
                        json!([{ "type": "input_text", "text": text }])
                    }
                    UserMessageContent::Parts(parts) => JsonValue::Array(
                        parts
                            .iter()
                            .enumerate()
                            .map(|(index, part)| files.part(part, index))
                            .collect::<ModelResult<Vec<_>>>()?,
                    ),
                };
                out.push(json!({ "role": "user", "content": content }));
            }
            ModelMessage::Assistant { content, .. } => match content {
                AssistantMessageContent::Text(text) => {
                    out.push(assistant_text(text, None));
                }
                AssistantMessageContent::Parts(parts) => {
                    let mut reasoning_groups = BTreeMap::<String, ReasoningGroup>::new();
                    let mut emitted_text_ids = std::collections::BTreeSet::new();
                    let mut has_preceding_reasoning = false;
                    for part in parts {
                        match part {
                            AssistantContentPart::Text {
                                text,
                                provider_options,
                            } if !text.is_empty() => {
                                if !conversation
                                    || provider_option(
                                        provider_options.as_ref(),
                                        "openai",
                                        "itemId",
                                    )
                                    .is_none_or(JsonValue::is_null)
                                {
                                    let id = provider_option(
                                        provider_options.as_ref(),
                                        "openai",
                                        "itemId",
                                    )
                                    .and_then(JsonValue::as_str);
                                    if store
                                        && (!reasoning_model || has_preceding_reasoning)
                                        && let Some(id) = id
                                    {
                                        if emitted_text_ids.insert(id.to_string()) {
                                            out.push(json!({"type":"item_reference","id":id}));
                                        }
                                    } else {
                                        out.push(assistant_text(text, provider_options.as_ref()));
                                    }
                                }
                            }
                            AssistantContentPart::Reasoning {
                                text,
                                provider_options,
                            } => {
                                has_preceding_reasoning = true;
                                let item_id =
                                    provider_option(provider_options.as_ref(), "openai", "itemId")
                                        .and_then(JsonValue::as_str);
                                let encrypted = provider_option(
                                    provider_options.as_ref(),
                                    "openai",
                                    "reasoningEncryptedContent",
                                )
                                .and_then(JsonValue::as_str);
                                if item_id.is_some() && (conversation || previous_response) {
                                    continue;
                                }
                                if let Some(item_id) = item_id {
                                    if let Some(group) = reasoning_groups.get(item_id) {
                                        if !store {
                                            if text.is_empty() {
                                                warnings.push("Cannot append empty reasoning part to existing reasoning sequence. Skipping reasoning part.".into());
                                            } else {
                                                out[group.index]["summary"]
                                                    .as_array_mut()
                                                    .expect("reasoning summary array")
                                                    .push(
                                                        json!({"type":"summary_text","text":text}),
                                                    );
                                            }
                                            if let Some(encrypted) = encrypted {
                                                out[group.index]["encrypted_content"] =
                                                    json!(encrypted);
                                            }
                                        }
                                    } else {
                                        let index = out.len();
                                        out.push(if store {
                                            json!({"type":"item_reference","id":item_id})
                                        } else {
                                            reasoning_item(text, encrypted)
                                        });
                                        reasoning_groups
                                            .insert(item_id.to_string(), ReasoningGroup { index });
                                    }
                                } else if let Some(encrypted) = encrypted {
                                    out.push(reasoning_item(text, Some(encrypted)));
                                } else {
                                    warnings.push("Non-OpenAI reasoning parts are not supported. Skipping reasoning part.".into());
                                }
                            }
                            AssistantContentPart::ToolCall {
                                tool_call_id,
                                tool_name,
                                input,
                                provider_executed,
                                provider_options,
                            } if super::openai_shell::is_name(tool_name, &request.tools) => {
                                let id =
                                    provider_option(provider_options.as_ref(), "openai", "itemId")
                                        .and_then(JsonValue::as_str);
                                if conversation && id.is_some()
                                    || previous_response && store && id.is_some()
                                {
                                    continue;
                                }
                                if store {
                                    if let Some(id) = id {
                                        out.push(json!({"type":"item_reference","id":id}));
                                        continue;
                                    }
                                    if provider_executed.unwrap_or(false) {
                                        continue;
                                    }
                                }
                                out.push(super::openai_shell::replay_call(
                                    tool_call_id,
                                    id,
                                    input,
                                )?);
                            }
                            AssistantContentPart::ToolResult {
                                tool_call_id,
                                tool_name,
                                output,
                                ..
                            } if super::openai_shell::is_name(tool_name, &request.tools) => {
                                if matches!(output,adam_protocol::ToolResultOutput::Json{value} if value["type"]=="execution-denied")
                                {
                                    continue;
                                }
                                if !conversation
                                    && let Some(item) =
                                        super::openai_shell::replay_result(tool_call_id, output)?
                                {
                                    out.push(item);
                                }
                            }
                            AssistantContentPart::ToolResult {
                                tool_call_id,
                                tool_name,
                                output,
                                provider_options,
                                ..
                            } if super::openai_web_search::wire_name(tool_name, &request.tools)
                                .is_some() =>
                            {
                                let id =
                                    provider_option(provider_options.as_ref(), "openai", "itemId")
                                        .and_then(JsonValue::as_str)
                                        .unwrap_or(tool_call_id);
                                if conversation {
                                    continue;
                                }
                                if store {
                                    out.push(json!({"type":"item_reference","id":id}));
                                } else if let Some(replayed) =
                                    super::openai_web_search::replay(id, output)
                                {
                                    out.push(replayed);
                                } else {
                                    warnings.push(format!("Results for OpenAI tool {tool_name} are not sent to the API when store is false"));
                                }
                            }
                            AssistantContentPart::ToolCall {
                                tool_call_id,
                                tool_name,
                                input,
                                provider_executed,
                                provider_options,
                                ..
                            } if !provider_executed.unwrap_or(false) => {
                                if conversation
                                    && provider_option(
                                        provider_options.as_ref(),
                                        "openai",
                                        "itemId",
                                    )
                                    .is_some_and(|value| !value.is_null())
                                {
                                    continue;
                                }
                                out.push(json!({
                                    "type": "function_call",
                                    "call_id": tool_call_id,
                                    "name": tool_name,
                                    "arguments": serde_json::to_string(input).unwrap_or_default(),
                                }));
                            }
                            _ => {}
                        }
                    }
                }
            },
            ModelMessage::Tool { content, .. } => {
                for part in content {
                    if let ToolContentPart::ToolResult {
                        tool_call_id,
                        tool_name,
                        output,
                        provider_options,
                        ..
                    } = part
                    {
                        if super::openai_shell::is_name(tool_name, &request.tools)
                            && let Some(item) =
                                super::openai_shell::replay_result(tool_call_id, output)?
                        {
                            out.push(item);
                            continue;
                        }
                        out.push(json!({
                            "type": "function_call_output",
                            "call_id": tool_call_id,
                            "output": super::openai_function_output::output(output,tool_name,&request.tools,provider_options.as_ref()),
                        }));
                        super::openai_responses_tools::append_definitions(
                            &mut out,
                            provider_options.as_ref(),
                            tool_name,
                            &request.tools,
                            output,
                        )?;
                    }
                }
            }
        }
    }
    if !store
        && out
            .iter()
            .any(|item| item["type"] == "reasoning" && item["encrypted_content"].is_null())
    {
        warnings.push("Reasoning parts without encrypted content are not supported when store is false. Skipping reasoning parts.".into());
        out.retain(|item| item["type"] != "reasoning" || !item["encrypted_content"].is_null());
    }
    Ok(out)
}

/// Indexes one reasoning item across all parts of the owning assistant message.
struct ReasoningGroup {
    index: usize,
}

/// Stateless encrypted replay retains Adam's published wire format without item IDs.
fn reasoning_item(text: &str, encrypted: Option<&str>) -> JsonValue {
    let mut item = json!({"type":"reasoning","summary":[]});
    if !text.is_empty() {
        item["summary"]
            .as_array_mut()
            .expect("summary array")
            .push(json!({"type":"summary_text","text":text}));
    }
    if let Some(encrypted) = encrypted {
        item["encrypted_content"] = json!(encrypted);
    }
    item
}

/// `phase` (e.g. `"final_answer"`) is preserved at the top level when set through
/// `providerOptions.openai.phase`; every other id-shaped provider option (`itemId`, and the
/// Codex-only `reasoningEncryptedContent`) belongs to reasoning parts, not assistant text.
fn assistant_text(text: &str, provider_options: Option<&JsonObject>) -> JsonValue {
    let mut value = json!({
        "role": "assistant",
        "content": [{ "type": "output_text", "text": text }],
    });
    if let Some(phase) =
        provider_option(provider_options, "openai", "phase").and_then(JsonValue::as_str)
    {
        value["phase"] = json!(phase);
    }
    value
}

impl LanguageModel for OpenAiResponsesModel {
    fn generate(&self, request: ModelRequest) -> BoxFuture<'_, ModelResult<crate::GenerateResult>> {
        if request
            .provider_namespace("openai")
            .and_then(|options| options.get("stream"))
            == Some(&json!(false))
        {
            return self.generate_nonstream(request);
        }
        Box::pin(async move { crate::model::collect_stream(self.stream(request).await?).await })
    }
    fn verified_terminal_usage(&self, part: &ModelStreamPart) -> Option<ModelUsage> {
        crate::model::verified_terminal_usage(part)
    }
    fn provider(&self) -> &str {
        PROVIDER
    }
    fn model_id(&self) -> &str {
        &self.model_id
    }
    fn supports_strict_token_budget(&self) -> bool {
        self.base_url == "https://api.openai.com/v1"
    }
    fn count_input_tokens(&self, request: ModelRequest) -> BoxFuture<'_, ModelResult<u64>> {
        Box::pin(budget::count(self, request))
    }
    fn stream_with_output_token_ceiling(
        &self,
        request: ModelRequest,
        ceiling: u64,
    ) -> BoxFuture<'_, ModelResult<ModelStream>> {
        Box::pin(async move {
            let body = budget::strict_body(self, &request, ceiling)?;
            self.send_body(request, body).await
        })
    }
    fn stream(&self, request: ModelRequest) -> BoxFuture<'_, ModelResult<ModelStream>> {
        Box::pin(async move {
            let mut body = self.build_body(&request)?;
            body.insert("stream".into(), json!(true));
            self.send_body(request, body).await
        })
    }
}
impl OpenAiResponsesModel {
    async fn send_body(&self, request: ModelRequest, body: JsonObject) -> ModelResult<ModelStream> {
        if request.is_aborted() {
            return Err(ModelError::Aborted);
        }
        let (_, warnings) = self.prepare_body(&request)?;
        let response = self
            .send_response(&request, &body, "text/event-stream")
            .await?;
        let events = sse_events(http::body_stream(PROVIDER, response));
        Ok(super::convert::stream_warnings(
            parse_responses_stream_with_tools(events, request.abort.clone(), request.tools.clone()),
            warnings,
        ))
    }
    async fn send_response(
        &self,
        request: &ModelRequest,
        body: &JsonObject,
        accept: &str,
    ) -> ModelResult<reqwest::Response> {
        send_authenticated(PROVIDER, &self.auth, request.abort.as_ref(), |credential| {
            let mut builder = apply_bearer(
                self.http_client
                    .clone()
                    .unwrap_or_else(http::credential_client)
                    .post(format!("{}/responses", self.base_url)),
                credential,
            )
            .header("accept", accept)
            .json(body);
            for (name, value) in self.headers.iter().chain(request.headers.iter()) {
                builder = builder.header(name, value);
            }
            builder
        })
        .await
    }
}

#[derive(Default)]
struct ResponsesState {
    tools: Vec<ToolSpec>,
    items: BTreeMap<String, Item>,
    output_started: bool,
    finished: bool,
    finish_reason: Option<FinishReason>,
    usage: ModelUsage,
    metadata_sent: bool,
}

enum Item {
    WebSearch {
        name: String,
    },
    Message {
        text_id: String,
        open: bool,
    },
    Reasoning {
        /// The outer Responses item id (`rs_1`), reused as `provider_options.openai.itemId`.
        item_id: String,
        /// The stream id of the currently open summary sub-block.
        sub_id: String,
        /// The `summary_index` of the currently open sub-block, so a new index can close it and
        /// open a fresh one (each `summary_index` becomes its own [`AssistantContentPart::Reasoning`],
        /// matching the AI SDK's OpenAI Responses provider).
        summary_index: Option<u64>,
        open: bool,
    },
    FunctionCall {
        call_id: String,
        name: String,
        arguments: String,
    },
}

/// Turns Responses API SSE events into stream parts.
pub fn parse_responses_stream<S>(
    events: S,
    abort: Option<adam_definitions::context::CancelToken>,
) -> ModelStream
where
    S: futures::Stream<Item = ModelResult<SseEvent>> + Send + 'static,
{
    parse_responses_stream_with_tools(events, abort, Vec::new())
}

pub(crate) fn parse_responses_stream_with_tools<S>(
    events: S,
    abort: Option<adam_definitions::context::CancelToken>,
    tools: Vec<ToolSpec>,
) -> ModelStream
where
    S: futures::Stream<Item = ModelResult<SseEvent>> + Send + 'static,
{
    let started =
        futures::stream::once(async { Ok(ModelStreamPart::StreamStart { warnings: vec![] }) });
    let parts = futures::stream::unfold(
        (
            Box::pin(events),
            ResponsesState {
                tools,
                ..Default::default()
            },
            std::collections::VecDeque::new(),
        ),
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
                                finish_reason: state.finish_reason.unwrap_or(FinishReason::Unknown),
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

/// Reuse terminal usage validation for an actual, complete HTTP JSON response. JSON API
/// failures are terminal (upstream `doGenerate` never classifies a body error as retryable).
pub(super) fn json_finish(
    response: &JsonValue,
    function_calls: bool,
) -> ModelResult<Vec<ModelStreamPart>> {
    let mut state = ResponsesState {
        output_started: true,
        finish_reason: function_calls.then_some(FinishReason::ToolCalls),
        ..Default::default()
    };
    let kind = if response["status"] == "incomplete" || response["incomplete_details"].is_object() {
        "response.incomplete"
    } else {
        "response.completed"
    };
    handle_event(
        &mut state,
        &SseEvent {
            data: json!({"type":kind,"response":response}).to_string(),
            ..Default::default()
        },
    )
}

fn handle_event(state: &mut ResponsesState, event: &SseEvent) -> ModelResult<Vec<ModelStreamPart>> {
    let data = event.data.trim();
    if data.is_empty() || data == "[DONE]" {
        return Ok(vec![]);
    }
    let value: JsonValue = serde_json::from_str(data).map_err(|e| parse_error(e.to_string()))?;
    let event_type = value["type"]
        .as_str()
        .or(event.event.as_deref())
        .unwrap_or("");
    let mut parts = Vec::new();
    match event_type {
        "response.created" | "response.in_progress" => {
            if !state.metadata_sent {
                state.metadata_sent = true;
                let response = &value["response"];
                parts.push(ModelStreamPart::ResponseMetadata(ResponseMetadata {
                    id: response["id"].as_str().map(str::to_string),
                    model_id: response["model"].as_str().map(str::to_string),
                    timestamp: response["created_at"].as_u64().map(|t| t.to_string()),
                }));
            }
        }
        "response.output_item.added" => {
            state.output_started = true;
            let item = &value["item"];
            let id = item["id"].as_str().unwrap_or("").to_string();
            match item["type"].as_str().unwrap_or("") {
                "message" => {
                    let text_id = format!("text_{id}");
                    state.items.insert(
                        id,
                        Item::Message {
                            text_id: text_id.clone(),
                            open: true,
                        },
                    );
                    parts.push(ModelStreamPart::TextStart {
                        id: text_id,
                        provider_metadata: None,
                    });
                }
                "reasoning" => {
                    let reasoning_id = format!("reasoning_{id}");
                    state.items.insert(
                        id.clone(),
                        Item::Reasoning {
                            item_id: id,
                            sub_id: reasoning_id.clone(),
                            summary_index: None,
                            open: true,
                        },
                    );
                    parts.push(ModelStreamPart::ReasoningStart {
                        id: reasoning_id,
                        provider_metadata: None,
                    });
                }
                "shell_call" => {
                    // The modeled added frame has the same required schema as done.
                    super::openai_shell::call(item, &state.tools)?;
                }
                "shell_call_output" => {
                    super::openai_shell::result(item, &state.tools)?;
                }
                "web_search_call" => {
                    let name = super::openai_web_search::custom_name(&state.tools);
                    parts.extend(super::openai_web_search::call(&id, &name));
                    state.items.insert(id, Item::WebSearch { name });
                }
                "function_call" => {
                    let call_id = item["call_id"].as_str().unwrap_or("").to_string();
                    let name = item["name"].as_str().unwrap_or("").to_string();
                    state.items.insert(
                        id,
                        Item::FunctionCall {
                            call_id: call_id.clone(),
                            name: name.clone(),
                            arguments: item["arguments"].as_str().unwrap_or("").to_string(),
                        },
                    );
                    parts.push(ModelStreamPart::ToolInputStart {
                        id: call_id,
                        tool_name: name,
                        provider_executed: false,
                    });
                }
                _ => {}
            }
        }
        "response.output_text.delta" => {
            let item_id = value["item_id"].as_str().unwrap_or("");
            if let Some(Item::Message { text_id, .. }) = state.items.get(item_id) {
                parts.push(ModelStreamPart::TextDelta {
                    id: text_id.clone(),
                    delta: value["delta"].as_str().unwrap_or("").to_string(),
                });
            }
        }
        "response.reasoning_summary_part.added" => {
            // A new `summary_index` on an already-open reasoning item closes the previous
            // summary as its own `AssistantContentPart::Reasoning` and opens a fresh one, all
            // sharing `item_id` (the AI SDK's OpenAI Responses provider does the same: multiple
            // summary parts on one reasoning item become multiple reasoning content parts).
            let item_id = value["item_id"].as_str().unwrap_or("");
            let summary_index = value["summary_index"].as_u64();
            if let Some(Item::Reasoning {
                item_id: base_id,
                sub_id,
                summary_index: current_index,
                ..
            }) = state.items.get_mut(item_id)
                && summary_index.is_some()
                && *current_index != summary_index
            {
                if current_index.is_some() {
                    parts.push(ModelStreamPart::ReasoningEnd {
                        id: sub_id.clone(),
                        provider_metadata: json!({ "openai": { "itemId": base_id } })
                            .as_object()
                            .cloned(),
                    });
                    *sub_id = format!("reasoning_{base_id}_{}", summary_index.unwrap_or_default());
                    parts.push(ModelStreamPart::ReasoningStart {
                        id: sub_id.clone(),
                        provider_metadata: None,
                    });
                }
                *current_index = summary_index;
            }
        }
        "response.reasoning_summary_text.delta" | "response.reasoning_text.delta" => {
            let item_id = value["item_id"].as_str().unwrap_or("");
            if let Some(Item::Reasoning { sub_id, .. }) = state.items.get(item_id) {
                parts.push(ModelStreamPart::ReasoningDelta {
                    id: sub_id.clone(),
                    delta: value["delta"].as_str().unwrap_or("").to_string(),
                });
            }
        }
        "response.function_call_arguments.delta" => {
            let item_id = value["item_id"].as_str().unwrap_or("");
            if let Some(Item::FunctionCall {
                call_id, arguments, ..
            }) = state.items.get_mut(item_id)
            {
                let delta = value["delta"].as_str().unwrap_or("");
                arguments.push_str(delta);
                parts.push(ModelStreamPart::ToolInputDelta {
                    id: call_id.clone(),
                    delta: delta.to_string(),
                });
            }
        }
        "response.output_item.done" => {
            // A terminal item is irreversible output even if a gateway omitted its added frame.
            state.output_started = true;
            let item = &value["item"];
            if item["type"] == "shell_call" {
                parts.push(super::openai_shell::call(item, &state.tools)?);
                return Ok(parts);
            }
            if item["type"] == "shell_call_output" {
                parts.push(super::openai_shell::result(item, &state.tools)?);
                return Ok(parts);
            }
            let id = item["id"].as_str().unwrap_or("");
            match state.items.remove(id) {
                Some(Item::Message { text_id, open }) => {
                    if open {
                        parts.push(ModelStreamPart::TextEnd {
                            id: text_id,
                            provider_metadata: None,
                        });
                    }
                }
                Some(Item::Reasoning { sub_id, open, .. }) => {
                    if open {
                        let mut metadata = json!({ "openai": { "itemId": id } });
                        if let Some(encrypted) = item["encrypted_content"].as_str() {
                            metadata["openai"]["reasoningEncryptedContent"] = json!(encrypted);
                        }
                        parts.push(ModelStreamPart::ReasoningEnd {
                            id: sub_id,
                            provider_metadata: metadata.as_object().cloned(),
                        });
                    }
                }
                Some(Item::WebSearch { name }) => {
                    parts.push(super::openai_web_search::result(id, &name, item)?);
                }
                Some(Item::FunctionCall {
                    call_id,
                    name,
                    mut arguments,
                }) => {
                    if let Some(final_arguments) = item["arguments"].as_str() {
                        arguments = final_arguments.to_string();
                    }
                    parts.push(ModelStreamPart::ToolInputEnd {
                        id: call_id.clone(),
                    });
                    let (input, invalid) = parse_tool_input(&arguments);
                    parts.push(ModelStreamPart::ToolCall {
                        tool_call_id: call_id,
                        tool_name: name,
                        input,
                        raw_input: arguments,
                        provider_executed: false,
                        invalid,
                        provider_metadata: None,
                    });
                }
                None => {
                    if item["type"] == "web_search_call" {
                        let name = super::openai_web_search::custom_name(&state.tools);
                        parts.extend(super::openai_web_search::call(id, &name));
                        parts.push(super::openai_web_search::result(id, &name, item)?);
                    }
                }
            }
        }
        "response.completed" | "response.incomplete" | "response.failed" => {
            let response = &value["response"];
            let receipt = &response["usage"];
            let verified = receipt["input_tokens"]
                .as_u64()
                .zip(receipt["output_tokens"].as_u64())
                .is_some_and(|(input, output)| {
                    let cached = &receipt["input_tokens_details"]["cached_tokens"];
                    let reasoning = &receipt["output_tokens_details"]["reasoning_tokens"];
                    (cached.is_null() || cached.as_u64().is_some_and(|n| n <= input))
                        && (reasoning.is_null() || reasoning.as_u64().is_some_and(|n| n <= output))
                });
            if let Some(usage) = response.get("usage").filter(|u| u.is_object()) {
                let input = usage["input_tokens"].as_u64().unwrap_or(0);
                let cached = usage["input_tokens_details"]["cached_tokens"]
                    .as_u64()
                    .unwrap_or(0)
                    .min(input);
                state.usage = ModelUsage {
                    input_tokens: input - cached,
                    cache_read_tokens: cached,
                    cache_write_tokens: 0,
                    output_tokens: usage["output_tokens"].as_u64().unwrap_or(0),
                    reasoning_tokens: usage["output_tokens_details"]["reasoning_tokens"]
                        .as_u64()
                        .unwrap_or(0),
                };
            }
            let had_tool_calls = state.finish_reason == Some(FinishReason::ToolCalls);
            state.finish_reason = Some(match event_type {
                "response.failed" => FinishReason::Error,
                "response.incomplete" => match response["incomplete_details"]["reason"].as_str() {
                    Some("max_output_tokens") => FinishReason::Length,
                    Some("content_filter") => FinishReason::ContentFilter,
                    _ => FinishReason::Other,
                },
                _ if had_tool_calls => FinishReason::ToolCalls,
                _ => FinishReason::Stop,
            });
            if event_type == "response.failed" {
                if !state.output_started {
                    return Err(super::openai_stream_error::before_output(PROVIDER, &value));
                }
                let message = response["error"]["message"]
                    .as_str()
                    .unwrap_or("OpenAI response failed")
                    .to_string();
                return Err(ModelError::Other(message));
            }
            state.finished = true;
            parts.push(ModelStreamPart::Finish {
                finish_reason: state.finish_reason.unwrap_or(FinishReason::Unknown),
                usage: state.usage,
                provider_metadata: verified.then(crate::model::terminal_usage_metadata),
            });
        }
        "error" => {
            if !state.output_started {
                return Err(super::openai_stream_error::before_output(PROVIDER, &value));
            }
            let message = value["message"]
                .as_str()
                .or_else(|| value["error"]["message"].as_str())
                .unwrap_or("OpenAI stream error")
                .to_string();
            return Err(ModelError::Other(message));
        }
        _ => {}
    }
    if matches!(event_type, "response.output_item.added")
        && value["item"]["type"] == "function_call"
    {
        state.finish_reason = Some(FinishReason::ToolCalls);
    }
    Ok(parts)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::collect_stream;
    use crate::sse::SseParser;
    use crate::types::GeneratedPart;

    #[test]
    fn builds_body() {
        let model = OpenAiResponsesModel::new("gpt-5.6", "k");
        let mut request = ModelRequest::new(vec![ModelMessage::user_text("hi")]);
        request.reasoning = Some(adam_definitions::agent::Reasoning::Medium);
        let body = model.build_body(&request).unwrap();
        assert_eq!(body["reasoning"]["effort"], "medium");
        assert_eq!(body["input"][0]["content"][0]["type"], "input_text");
        assert_eq!(body["store"], json!(false));
    }

    /// Also the SSE-event-parsing half of
    /// `internal/model-auth/providers.integration.test.ts`'s "streams the first response with a
    /// newly saved connection" (`response.output_item.added` /
    /// `response.output_text.delta` / `response.output_item.done` / `response.completed`); the
    /// broker-resolved-connection half is `model_auth_development_broker.rs`'s
    /// `uses_host_owned_keys_only_in_provider_headers`.
    #[tokio::test]
    async fn parses_stream() {
        let raw = concat!(
            "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_1\",\"model\":\"gpt-5.6\"}}\n\n",
            "event: response.output_item.added\ndata: {\"type\":\"response.output_item.added\",\"item\":{\"id\":\"msg_1\",\"type\":\"message\"}}\n\n",
            "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"item_id\":\"msg_1\",\"delta\":\"Hey\"}\n\n",
            "event: response.output_item.done\ndata: {\"type\":\"response.output_item.done\",\"item\":{\"id\":\"msg_1\",\"type\":\"message\"}}\n\n",
            "event: response.output_item.added\ndata: {\"type\":\"response.output_item.added\",\"item\":{\"id\":\"fc_1\",\"type\":\"function_call\",\"call_id\":\"call_9\",\"name\":\"bash\",\"arguments\":\"\"}}\n\n",
            "event: response.function_call_arguments.delta\ndata: {\"type\":\"response.function_call_arguments.delta\",\"item_id\":\"fc_1\",\"delta\":\"{\\\"command\\\":\\\"pwd\\\"}\"}\n\n",
            "event: response.output_item.done\ndata: {\"type\":\"response.output_item.done\",\"item\":{\"id\":\"fc_1\",\"type\":\"function_call\",\"call_id\":\"call_9\",\"name\":\"bash\",\"arguments\":\"{\\\"command\\\":\\\"pwd\\\"}\"}}\n\n",
            "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"usage\":{\"input_tokens\":20,\"output_tokens\":6,\"input_tokens_details\":{\"cached_tokens\":5},\"output_tokens_details\":{\"reasoning_tokens\":2}}}}\n\n",
        );
        let mut parser = SseParser::new();
        let events = parser.feed(raw.as_bytes());
        let stream =
            parse_responses_stream(futures::stream::iter(events.into_iter().map(Ok)), None);
        let result = collect_stream(stream).await.unwrap();
        assert_eq!(result.text(), "Hey");
        assert_eq!(result.finish_reason, Some(FinishReason::ToolCalls));
        assert_eq!(result.usage.input_tokens, 15);
        assert_eq!(result.usage.reasoning_tokens, 2);
        match result.tool_calls().next().unwrap() {
            GeneratedPart::ToolCall {
                tool_call_id,
                input,
                ..
            } => {
                assert_eq!(tool_call_id, "call_9");
                assert_eq!(input, &json!({"command": "pwd"}));
            }
            _ => panic!(),
        }
    }

    /// Two `summary_index` values on one reasoning item stream as two separate
    /// [`GeneratedPart::Reasoning`] parts sharing `provider_metadata.openai.itemId`, only the
    /// last carrying `reasoningEncryptedContent`, matching the AI SDK's OpenAI Responses provider
    /// (see `public/models/openai/chatgpt/model.integration.test.ts`'s "preserves all summaries
    /// and encrypted reasoning through a tool and durable history").
    #[tokio::test]
    async fn splits_multiple_reasoning_summary_indices_into_separate_parts() {
        let raw = concat!(
            "event: response.output_item.added\ndata: {\"type\":\"response.output_item.added\",\"item\":{\"id\":\"rs_1\",\"type\":\"reasoning\",\"encrypted_content\":null}}\n\n",
            "event: response.reasoning_summary_part.added\ndata: {\"type\":\"response.reasoning_summary_part.added\",\"item_id\":\"rs_1\",\"summary_index\":0}\n\n",
            "event: response.reasoning_summary_text.delta\ndata: {\"type\":\"response.reasoning_summary_text.delta\",\"item_id\":\"rs_1\",\"summary_index\":0,\"delta\":\"Checking invoice fields.\"}\n\n",
            "event: response.reasoning_summary_part.done\ndata: {\"type\":\"response.reasoning_summary_part.done\",\"item_id\":\"rs_1\",\"summary_index\":0}\n\n",
            "event: response.reasoning_summary_part.added\ndata: {\"type\":\"response.reasoning_summary_part.added\",\"item_id\":\"rs_1\",\"summary_index\":1}\n\n",
            "event: response.reasoning_summary_text.delta\ndata: {\"type\":\"response.reasoning_summary_text.delta\",\"item_id\":\"rs_1\",\"summary_index\":1,\"delta\":\"Reading the total.\"}\n\n",
            "event: response.reasoning_summary_part.done\ndata: {\"type\":\"response.reasoning_summary_part.done\",\"item_id\":\"rs_1\",\"summary_index\":1}\n\n",
            "event: response.output_item.done\ndata: {\"type\":\"response.output_item.done\",\"item\":{\"id\":\"rs_1\",\"type\":\"reasoning\",\"encrypted_content\":\"encrypted-reasoning\"}}\n\n",
            "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}}\n\n",
        );
        let mut parser = SseParser::new();
        let events = parser.feed(raw.as_bytes());
        let stream =
            parse_responses_stream(futures::stream::iter(events.into_iter().map(Ok)), None);
        let result = collect_stream(stream).await.unwrap();
        let reasoning: Vec<&GeneratedPart> = result
            .content
            .iter()
            .filter(|part| matches!(part, GeneratedPart::Reasoning { .. }))
            .collect();
        assert_eq!(reasoning.len(), 2);
        assert_eq!(
            reasoning[0],
            &GeneratedPart::Reasoning {
                text: "Checking invoice fields.".into(),
                provider_metadata: json!({ "openai": { "itemId": "rs_1" } })
                    .as_object()
                    .cloned(),
            }
        );
        assert_eq!(
            reasoning[1],
            &GeneratedPart::Reasoning {
                text: "Reading the total.".into(),
                provider_metadata: json!({
                    "openai": { "itemId": "rs_1", "reasoningEncryptedContent": "encrypted-reasoning" },
                })
                .as_object()
                .cloned(),
            }
        );
    }
}
