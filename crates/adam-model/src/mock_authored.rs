//! The deterministic authored-model mock adapter (`runtime/agent/mock-model-adapter.ts`, with
//! `mock-model-fixtures.ts`, `mock-model-skill-selection.ts` and `mock-structured-output.ts`).
//!
//! Under the test seam (`EVE_MOCK_AUTHORED_MODELS=1`, or `NODE_ENV=test`) every authored model
//! resolves to [`MockAuthoredModel`], which reads the provider prompt and answers like a tiny
//! rule-based model: it loads a relevant advertised skill, delegates to a subagent on an explicit
//! directive, calls the tool the user names (deriving its input from the message), chains the
//! `lookup-step-a` → `lookup-step-b` pair, calls `final_output` with a schema-shaped sample when
//! offered, and otherwise replies with a fixture token or `Bootstrap reply: <message>`.

use std::sync::LazyLock;

use adam_definitions::BoxFuture;
use adam_protocol::{
    AssistantContentPart, AssistantMessageContent, JsonValue, ModelMessage, ToolContentPart,
    ToolResultOutput, UserContentPart, UserMessageContent,
};
use indexmap::IndexMap;
use regex::Regex;
use serde_json::{Map, json};

use crate::bootstrap::BOOTSTRAP_RUNTIME_SYSTEM_PROMPT;
use crate::error::ModelResult;
use crate::mock::is_agents_announcement_text;
use crate::model::{LanguageModel, ModelStream};
use crate::types::{
    FinishReason, ModelRequest, ModelStreamPart, ModelUsage, ResponseMetadata, ToolSpec,
};
use crate::usage::estimate_token_count;

/// Provider name of the authored-model mock (`MOCK_RUNTIME_MODEL_PROVIDER`).
pub const MOCK_RUNTIME_MODEL_PROVIDER: &str = "eve-runtime-mock";
const LOAD_SKILL_TOOL_NAME: &str = "load_skill";
const LOAD_SKILL_TOOL_CALL_ID: &str = "call_load_skill";
const FINAL_OUTPUT_TOOL_NAME: &str = "final_output";
const SUBAGENT_TOOL_NAME: &str = "agent";
const RESPONSE_ID: &str = "bootstrap-response";
const RESPONSE_TIMESTAMP: &str = "2026-03-16T00:00:00.000Z";

/// `shouldMockAuthoredRuntimeModels`: the unit/integration tiers activate the adapter through
/// `NODE_ENV=test`; spawned servers opt in with `EVE_MOCK_AUTHORED_MODELS=1`.
pub fn should_mock_authored_runtime_models(node_env: Option<&str>, flag: Option<&str>) -> bool {
    node_env == Some("test") || flag == Some("1")
}

/// `createMockAuthoredRuntimeModel`: a deterministic authored-model mock for one model id.
#[derive(Clone, Debug)]
pub struct MockAuthoredModel {
    model_id: String,
}

impl MockAuthoredModel {
    pub fn new(model_id: impl Into<String>) -> Self {
        Self {
            model_id: model_id.into(),
        }
    }
}

impl LanguageModel for MockAuthoredModel {
    fn provider(&self) -> &str {
        MOCK_RUNTIME_MODEL_PROVIDER
    }
    fn model_id(&self) -> &str {
        &self.model_id
    }
    fn is_mock(&self) -> bool {
        true
    }
    fn stream(&self, request: ModelRequest) -> BoxFuture<'_, ModelResult<ModelStream>> {
        Box::pin(async move {
            let parts = create_mock_model_result(&request).into_parts(&self.model_id);
            Ok(Box::pin(futures::stream::iter(parts.into_iter().map(Ok))) as ModelStream)
        })
    }
}

// ---------------------------------------------------------------------------------------------
// Prompt view
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Role {
    System,
    User,
    Assistant,
    Tool,
}

struct PromptToolResult<'a> {
    tool_name: &'a str,
    output: &'a ToolResultOutput,
}

/// One provider-prompt message: its text (`getPromptContentText`), tool calls, and tool results.
struct PromptMessage<'a> {
    role: Role,
    text: String,
    tool_calls: Vec<(&'a str, &'a JsonValue)>,
    tool_results: Vec<PromptToolResult<'a>>,
}

/// The provider prompt eve's adapter sees: system messages first, then the history, without
/// approval-response-only tool messages (the AI SDK strips those before the provider call).
fn prompt_of(request: &ModelRequest) -> Vec<PromptMessage<'_>> {
    let mut prompt: Vec<PromptMessage<'_>> = request
        .system
        .iter()
        .map(|system| PromptMessage {
            role: Role::System,
            text: system.content.clone(),
            tool_calls: Vec::new(),
            tool_results: Vec::new(),
        })
        .collect();
    for message in &request.messages {
        let mut entry = PromptMessage {
            role: Role::System,
            text: String::new(),
            tool_calls: Vec::new(),
            tool_results: Vec::new(),
        };
        match message {
            ModelMessage::System { content, .. } => entry.text = content.clone(),
            ModelMessage::User { content, .. } => {
                entry.role = Role::User;
                entry.text = match content {
                    UserMessageContent::Text(text) => text.clone(),
                    UserMessageContent::Parts(parts) => parts
                        .iter()
                        .filter_map(|part| match part {
                            UserContentPart::Text { text, .. } => Some(text.as_str()),
                            _ => None,
                        })
                        .collect(),
                };
            }
            ModelMessage::Assistant { content, .. } => {
                entry.role = Role::Assistant;
                match content {
                    AssistantMessageContent::Text(text) => entry.text = text.clone(),
                    AssistantMessageContent::Parts(parts) => {
                        for part in parts {
                            match part {
                                AssistantContentPart::Text { text, .. } => {
                                    entry.text.push_str(text)
                                }
                                AssistantContentPart::ToolCall {
                                    tool_name, input, ..
                                } => entry.tool_calls.push((tool_name, input)),
                                AssistantContentPart::ToolResult {
                                    tool_name, output, ..
                                } => entry
                                    .tool_results
                                    .push(PromptToolResult { tool_name, output }),
                                _ => {}
                            }
                        }
                    }
                }
            }
            ModelMessage::Tool { content, .. } => {
                if content
                    .iter()
                    .all(|part| matches!(part, ToolContentPart::ToolApprovalResponse { .. }))
                {
                    continue;
                }
                entry.role = Role::Tool;
                for part in content {
                    if let ToolContentPart::ToolResult {
                        tool_name, output, ..
                    } = part
                    {
                        entry
                            .tool_results
                            .push(PromptToolResult { tool_name, output });
                    }
                }
            }
        }
        prompt.push(entry);
    }
    prompt
}

/// `getLastUserPromptText`: the last authored user message, skipping `[Agents]` announcements.
fn last_user_prompt_text(prompt: &[PromptMessage<'_>]) -> Option<String> {
    prompt.iter().rev().find_map(|message| {
        if message.role != Role::User {
            return None;
        }
        let text = message.text.trim();
        (!is_agents_announcement_text(text) && !text.is_empty()).then(|| text.to_string())
    })
}

/// `getPromptText`.
fn prompt_text(prompt: &[PromptMessage<'_>]) -> String {
    prompt
        .iter()
        .map(|message| message.text.as_str())
        .collect::<Vec<_>>()
        .join(" ")
}

fn system_text(prompt: &[PromptMessage<'_>]) -> String {
    prompt
        .iter()
        .filter(|message| message.role == Role::System)
        .map(|message| message.text.as_str())
        .collect::<Vec<_>>()
        .join("\n")
}

struct AvailableTool<'a> {
    name: &'a str,
    description: Option<&'a str>,
    input_schema: Option<JsonValue>,
}

/// `getAvailableTools`: function tools only.
fn available_tools(request: &ModelRequest) -> Vec<AvailableTool<'_>> {
    request
        .tools
        .iter()
        .filter_map(|tool| match tool {
            ToolSpec::Function {
                name,
                description,
                input_schema,
                ..
            } => Some(AvailableTool {
                name,
                description: description.as_deref(),
                input_schema: Some(JsonValue::Object(input_schema.clone())),
            }),
            ToolSpec::Provider { .. } => None,
        })
        .collect()
}

// ---------------------------------------------------------------------------------------------
// Result
// ---------------------------------------------------------------------------------------------

struct ToolCall {
    tool_call_id: String,
    tool_name: String,
    input: JsonValue,
}

enum MockResult {
    Text {
        text: String,
        input_tokens: u64,
    },
    ToolCalls {
        calls: Vec<ToolCall>,
        input_tokens: u64,
        output_tokens: u64,
    },
}

impl MockResult {
    fn tool_call(
        tool_name: &str,
        tool_call_id: String,
        input: JsonValue,
        input_tokens: u64,
        output_tokens: u64,
    ) -> Self {
        MockResult::ToolCalls {
            calls: vec![ToolCall {
                tool_call_id,
                tool_name: tool_name.to_string(),
                input,
            }],
            input_tokens,
            output_tokens,
        }
    }

    fn into_parts(self, model_id: &str) -> Vec<ModelStreamPart> {
        let mut parts = vec![
            ModelStreamPart::StreamStart { warnings: vec![] },
            ModelStreamPart::ResponseMetadata(ResponseMetadata {
                id: Some(RESPONSE_ID.to_string()),
                model_id: Some(model_id.to_string()),
                timestamp: Some(RESPONSE_TIMESTAMP.to_string()),
            }),
        ];
        let (finish_reason, input_tokens, output_tokens) = match self {
            MockResult::Text { text, input_tokens } => {
                let output_tokens = estimate_token_count(&text);
                parts.push(ModelStreamPart::TextStart {
                    id: "text_0".into(),
                    provider_metadata: None,
                });
                parts.push(ModelStreamPart::TextDelta {
                    id: "text_0".into(),
                    delta: text,
                });
                parts.push(ModelStreamPart::TextEnd {
                    id: "text_0".into(),
                    provider_metadata: None,
                });
                (FinishReason::Stop, input_tokens, output_tokens)
            }
            MockResult::ToolCalls {
                calls,
                input_tokens,
                output_tokens,
            } => {
                for call in calls {
                    parts.push(ModelStreamPart::ToolCall {
                        tool_call_id: call.tool_call_id,
                        tool_name: call.tool_name,
                        raw_input: call.input.to_string(),
                        input: call.input,
                        provider_executed: false,
                        invalid: None,
                        provider_metadata: None,
                    });
                }
                (FinishReason::ToolCalls, input_tokens, output_tokens)
            }
        };
        parts.push(ModelStreamPart::Finish {
            finish_reason,
            usage: ModelUsage {
                input_tokens,
                output_tokens,
                ..Default::default()
            },
            provider_metadata: None,
        });
        parts
    }
}

/// `createMockModelResult`.
fn create_mock_model_result(request: &ModelRequest) -> MockResult {
    let prompt = prompt_of(request);
    let tools = available_tools(request);
    let input_tokens = estimate_token_count(&prompt_text(&prompt));
    let authored_result = last_authored_tool_result(&prompt);

    if let Some(result) = &authored_result {
        if let Some(follow_up) = follow_up_tool_call(&prompt, &tools, result, input_tokens) {
            return follow_up;
        }
    } else if let Some(call) = parallel_tool_calls(&prompt, &tools, input_tokens)
        .or_else(|| subagent_delegation(&prompt, &tools, input_tokens))
        .or_else(|| skill_load(&prompt, input_tokens))
        .or_else(|| authored_tool_call(&prompt, &tools, input_tokens))
    {
        return call;
    }

    // Ready to answer: with `final_output` offered, deliver the answer through it.
    if let Some(tool) = tools
        .iter()
        .find(|tool| tool.name == FINAL_OUTPUT_TOOL_NAME)
    {
        let sample = create_json_schema_sample(tool.input_schema.as_ref());
        let output_tokens = estimate_token_count(&sample.to_string());
        return MockResult::tool_call(
            FINAL_OUTPUT_TOOL_NAME,
            create_tool_call_id(FINAL_OUTPUT_TOOL_NAME),
            sample,
            input_tokens,
            output_tokens,
        );
    }

    let text = match &authored_result {
        Some(result) => format_tool_result_reply(result, &prompt),
        None => create_assistant_message(&prompt),
    };
    MockResult::Text { text, input_tokens }
}

fn regex(pattern: &str) -> Regex {
    Regex::new(pattern).expect("static mock-model regex")
}

static PARALLEL_DIRECTIVE: LazyLock<Regex> =
    LazyLock::new(|| regex(r"(?im)^call tools in parallel:\s*(.+)$"));
static SUBAGENT_DIRECTIVE: LazyLock<Regex> =
    LazyLock::new(|| regex(r"(?i)\bdelegate\s+to\s+a\s+subagent\s*:\s*(.+)$"));
static BACKGROUND_TASK_NOTICE: LazyLock<Regex> =
    LazyLock::new(|| regex(r"(?i)^Background task task_[a-z0-9]+\b"));
static WEATHER_WORDS: LazyLock<Regex> =
    LazyLock::new(|| regex(r"\b(forecast|temperature|weather|wind|rain|snow)\b"));

/// `createParallelAuthoredToolCallsResult`.
fn parallel_tool_calls(
    prompt: &[PromptMessage<'_>],
    tools: &[AvailableTool<'_>],
    input_tokens: u64,
) -> Option<MockResult> {
    let last = last_user_prompt_text(prompt)?;
    let names: Vec<&str> = PARALLEL_DIRECTIVE
        .captures(&last)?
        .get(1)?
        .as_str()
        .split(',')
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .collect();
    if names.len() < 2 {
        return None;
    }
    let mut seen = std::collections::HashSet::new();
    if !names.iter().all(|name| seen.insert(*name)) {
        return None;
    }
    let requested: Vec<&AvailableTool<'_>> = names
        .iter()
        .map(|name| tools.iter().find(|tool| tool.name == *name))
        .collect::<Option<_>>()?;
    let city = resolve_weather_city(&last);
    Some(MockResult::ToolCalls {
        calls: requested
            .into_iter()
            .map(|tool| ToolCall {
                tool_call_id: create_tool_call_id(tool.name),
                tool_name: tool.name.to_string(),
                input: create_mock_authored_tool_input(tool, &last, &city),
            })
            .collect(),
        input_tokens,
        output_tokens: estimate_token_count(&last),
    })
}

/// `createSubagentDelegationResult`: `Delegate to a subagent: <message>` calls the `agent` tool.
fn subagent_delegation(
    prompt: &[PromptMessage<'_>],
    tools: &[AvailableTool<'_>],
    input_tokens: u64,
) -> Option<MockResult> {
    let last = last_user_prompt_text(prompt)?;
    let message = SUBAGENT_DIRECTIVE
        .captures(&last)?
        .get(1)?
        .as_str()
        .trim()
        .to_string();
    tools.iter().find(|tool| tool.name == SUBAGENT_TOOL_NAME)?;
    let output_tokens = estimate_token_count(&message);
    Some(MockResult::tool_call(
        SUBAGENT_TOOL_NAME,
        create_tool_call_id(SUBAGENT_TOOL_NAME),
        json!({ "message": message }),
        input_tokens,
        output_tokens,
    ))
}

/// `createSkillLoadResult`.
fn skill_load(prompt: &[PromptMessage<'_>], input_tokens: u64) -> Option<MockResult> {
    let last = last_user_prompt_text(prompt)?;
    if !activated_skill_ids(prompt).is_empty() {
        return None;
    }
    let skills = available_skills(prompt);
    let skill = find_relevant_skill(&skills, &last)?;
    Some(MockResult::tool_call(
        LOAD_SKILL_TOOL_NAME,
        LOAD_SKILL_TOOL_CALL_ID.to_string(),
        json!({ "skill": skill.name }),
        input_tokens,
        estimate_token_count(&skill.name),
    ))
}

/// `createAuthoredToolCallResult`.
fn authored_tool_call(
    prompt: &[PromptMessage<'_>],
    tools: &[AvailableTool<'_>],
    input_tokens: u64,
) -> Option<MockResult> {
    let last = last_user_prompt_text(prompt)?;
    if BACKGROUND_TASK_NOTICE.is_match(&last) {
        return None;
    }
    let tool = find_relevant_tool(tools, &last)?;
    let city = resolve_weather_city(&last);
    let input = create_mock_authored_tool_input(tool, &last, &city);
    let output_tokens = estimate_token_count(&join_values(&input));
    Some(MockResult::tool_call(
        tool.name,
        create_tool_call_id(tool.name),
        input,
        input_tokens,
        output_tokens,
    ))
}

/// `Object.values(input).join(" ")`.
fn join_values(input: &JsonValue) -> String {
    input
        .as_object()
        .map(|object| {
            object
                .values()
                .map(|value| match value {
                    JsonValue::String(text) => text.clone(),
                    other => other.to_string(),
                })
                .collect::<Vec<_>>()
                .join(" ")
        })
        .unwrap_or_default()
}

struct AuthoredToolResult {
    is_error: bool,
    output: JsonValue,
    tool_name: String,
}

fn tool_output_value(output: &ToolResultOutput) -> JsonValue {
    match output {
        ToolResultOutput::Text { value } | ToolResultOutput::ErrorText { value } => {
            JsonValue::String(value.clone())
        }
        ToolResultOutput::Json { value } | ToolResultOutput::ErrorJson { value } => value.clone(),
        ToolResultOutput::ExecutionDenied { reason } => {
            json!({ "reason": reason, "type": "execution-denied" })
        }
        ToolResultOutput::Content { value } => {
            serde_json::to_value(value).unwrap_or(JsonValue::Null)
        }
    }
}

/// `getLastAuthoredToolResult`: the newest non-`load_skill` tool result of the current turn.
/// An `[Agents]` announcement is scaffolding, not a turn boundary.
fn last_authored_tool_result(prompt: &[PromptMessage<'_>]) -> Option<AuthoredToolResult> {
    for message in prompt.iter().rev() {
        match message.role {
            Role::User => {
                if is_agents_announcement_text(message.text.trim()) {
                    continue;
                }
                return None;
            }
            Role::System => continue,
            Role::Tool | Role::Assistant => {}
        }
        for part in message.tool_results.iter().rev() {
            if part.tool_name == LOAD_SKILL_TOOL_NAME {
                continue;
            }
            return Some(AuthoredToolResult {
                is_error: matches!(
                    part.output,
                    ToolResultOutput::ErrorJson { .. }
                        | ToolResultOutput::ErrorText { .. }
                        | ToolResultOutput::ExecutionDenied { .. }
                ),
                output: tool_output_value(part.output),
                tool_name: part.tool_name.to_string(),
            });
        }
    }
    None
}

/// `createFollowUpToolCallResult`: the `lookup-step-a` → `lookup-step-b` `stepKey` handoff.
fn follow_up_tool_call(
    prompt: &[PromptMessage<'_>],
    tools: &[AvailableTool<'_>],
    result: &AuthoredToolResult,
    input_tokens: u64,
) -> Option<MockResult> {
    let last = last_user_prompt_text(prompt)?;
    let message = normalize_text(&last);
    let previous = message.find(&normalize_text(&result.tool_name))?;
    let next = tools
        .iter()
        .filter(|tool| tool.name != result.tool_name)
        .filter_map(|tool| {
            let from = previous + 1;
            message
                .get(from..)?
                .find(&normalize_text(tool.name))
                .map(|index| (index + from, tool))
        })
        .min_by_key(|(index, _)| *index)?
        .1;
    let step_key = result.output.get("stepKey")?.as_str()?;
    Some(MockResult::tool_call(
        next.name,
        create_tool_call_id(next.name),
        json!({ "stepKey": step_key }),
        input_tokens,
        estimate_token_count(step_key),
    ))
}

static SYSTEM_LABEL: LazyLock<Regex> = LazyLock::new(|| regex(r"^System \((.+)\)$"));
static SKILL_LABEL: LazyLock<Regex> = LazyLock::new(|| regex(r"^Skill \((.+)\)$"));
static HMR_PROBE: LazyLock<Regex> = LazyLock::new(|| regex(r"(?i)hmr-probe:\s*([^\n]+)"));

/// `createAssistantMessage`.
fn create_assistant_message(prompt: &[PromptMessage<'_>]) -> String {
    let last = last_user_prompt_text(prompt).unwrap_or_else(|| "Hello from eve".to_string());
    if let Some(token) = resolve_mock_fixture_token(prompt) {
        return token;
    }
    let labels = system_prompt_labels(prompt);
    let probe = HMR_PROBE
        .captures(&system_text(prompt))
        .and_then(|captures| captures.get(1))
        .map(|probe| probe.as_str().trim().to_string())
        .filter(|probe| !probe.is_empty());
    match (labels.is_empty(), probe) {
        (false, None) => format!("Bootstrap reply [{}]: {last}", labels.join(", ")),
        (false, Some(probe)) => {
            format!(
                "Bootstrap reply [{}; probe={probe}]: {last}",
                labels.join(", ")
            )
        }
        (true, Some(probe)) => format!("Bootstrap reply [probe={probe}]: {last}"),
        (true, None) => format!("Bootstrap reply: {last}"),
    }
}

/// `getSystemPromptLabels`.
fn system_prompt_labels(prompt: &[PromptMessage<'_>]) -> Vec<String> {
    let mut labels: Vec<String> = Vec::new();
    for message in prompt.iter().filter(|m| m.role == Role::System) {
        if message.text.starts_with("Available skills\n") {
            continue;
        }
        let lines: Vec<&str> = message
            .text
            .split('\n')
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .collect();
        let skip =
            |line: &&str| *line == BOOTSTRAP_RUNTIME_SYSTEM_PROMPT || *line == "Available skills";
        let extracted: Vec<String> = lines
            .iter()
            .filter(|line| !skip(line))
            .filter_map(|line| {
                SYSTEM_LABEL
                    .captures(line)
                    .or_else(|| SKILL_LABEL.captures(line))
                    .and_then(|captures| captures.get(1))
                    .map(|label| label.as_str().to_string())
            })
            .collect();
        let found = if extracted.is_empty() {
            lines
                .iter()
                .find(|line| !skip(line))
                .map(|line| vec![line.to_string()])
                .unwrap_or_default()
        } else {
            extracted
        };
        for label in found {
            if !labels.contains(&label) {
                labels.push(label);
            }
        }
    }
    labels
}

fn format_tool_result_reply(result: &AuthoredToolResult, prompt: &[PromptMessage<'_>]) -> String {
    if result.is_error {
        return format!(
            "Local weather tool failed: {}",
            format_tool_output(&result.output)
        );
    }
    if let Some(weather) = weather_payload(&result.output) {
        return weather;
    }
    let last = last_user_prompt_text(prompt).unwrap_or_else(|| "Hello from eve".to_string());
    format!(
        "Used {} for \"{last}\": {}",
        result.tool_name,
        format_tool_output(&result.output)
    )
}

/// The local weather reply when `output` is exactly `{ city, condition, summary, temperatureF }`.
fn weather_payload(output: &JsonValue) -> Option<String> {
    let object = output.as_object()?;
    if object.len() != 4 {
        return None;
    }
    let city = object.get("city")?.as_str()?;
    let condition = object.get("condition")?.as_str()?;
    let summary = object.get("summary")?.as_str()?;
    let temperature = object.get("temperatureF")?.as_f64()?;
    if !temperature.is_finite() {
        return None;
    }
    Some(format!(
        "Used local weather tool for {city}: {condition}, {}F. {summary}",
        format_js_number(temperature)
    ))
}

/// JavaScript's `String(number)` for the values a fixture emits.
fn format_js_number(value: f64) -> String {
    if value.fract() == 0.0 && value.abs() < 1e15 {
        format!("{}", value as i64)
    } else {
        format!("{value}")
    }
}

/// `formatToolOutput`.
fn format_tool_output(output: &JsonValue) -> String {
    match output {
        JsonValue::String(text) => text.clone(),
        other => other.to_string(),
    }
}

/// `findRelevantTool`: an explicitly named tool (never `agent` or `load_skill`), else a weather
/// tool for a weather question.
fn find_relevant_tool<'t, 'a>(
    tools: &'t [AvailableTool<'a>],
    message: &str,
) -> Option<&'t AvailableTool<'a>> {
    let normalized = normalize_text(message);
    if let Some(tool) = tools.iter().find(|tool| {
        tool.name != SUBAGENT_TOOL_NAME
            && tool.name != LOAD_SKILL_TOOL_NAME
            && normalized.contains(&normalize_text(tool.name))
    }) {
        return Some(tool);
    }
    if !WEATHER_WORDS.is_match(&normalized) {
        return None;
    }
    tools.iter().find(|tool| {
        WEATHER_WORDS.is_match(&normalize_text(&format!(
            "{} {}",
            tool.name,
            tool.description.unwrap_or("")
        )))
    })
}

static NON_ALNUM: LazyLock<Regex> = LazyLock::new(|| regex(r"[^a-z0-9]+"));

fn normalize_text(value: &str) -> String {
    NON_ALNUM
        .replace_all(&value.to_lowercase(), " ")
        .trim()
        .to_string()
}

/// `createToolCallId`.
fn create_tool_call_id(tool_name: &str) -> String {
    let lowercase = tool_name.to_lowercase();
    let replaced = NON_ALNUM.replace_all(&lowercase, "_");
    let normalized = replaced.trim_matches('_');
    format!(
        "call_{}",
        if normalized.is_empty() {
            "tool"
        } else {
            normalized
        }
    )
}

// ---------------------------------------------------------------------------------------------
// mock-model-skill-selection.ts
// ---------------------------------------------------------------------------------------------

struct AvailableSkill {
    description: String,
    name: String,
}

static AVAILABLE_SKILL_LINE: LazyLock<Regex> =
    LazyLock::new(|| regex(r"^- (.+?): (.+?)(?: \(path: (.+)\))?$"));

/// `getAvailableSkills`: bullet lines under every "Available skills" header, up to a blank line.
fn available_skills(prompt: &[PromptMessage<'_>]) -> Vec<AvailableSkill> {
    let mut skills: IndexMap<String, String> = IndexMap::new();
    for message in prompt.iter().filter(|m| m.role == Role::System) {
        let lines: Vec<&str> = message.text.split('\n').collect();
        let Some(header) = lines
            .iter()
            .position(|line| line.trim() == "Available skills")
        else {
            continue;
        };
        for line in &lines[header + 1..] {
            if line.trim().is_empty() {
                break;
            }
            if let Some(captures) = AVAILABLE_SKILL_LINE.captures(line.trim()) {
                skills.insert(captures[1].to_string(), captures[2].to_string());
            }
        }
    }
    skills
        .into_iter()
        .map(|(name, description)| AvailableSkill { description, name })
        .collect()
}

/// `findRelevantSkill`.
fn find_relevant_skill<'s>(
    skills: &'s [AvailableSkill],
    message: &str,
) -> Option<&'s AvailableSkill> {
    let normalized = normalize_text(message);
    if let Some(skill) = skills
        .iter()
        .find(|skill| normalized.contains(&normalize_text(&skill.name)))
    {
        return Some(skill);
    }
    if !WEATHER_WORDS.is_match(&normalized) {
        return None;
    }
    skills.iter().find(|skill| {
        WEATHER_WORDS.is_match(&normalize_text(&format!(
            "{} {}",
            skill.name, skill.description
        )))
    })
}

/// `getActivatedSkillIds`: `Skill (<id>)` system labels plus `load_skill` calls in history.
fn activated_skill_ids(prompt: &[PromptMessage<'_>]) -> Vec<String> {
    let mut ids: Vec<String> = prompt
        .iter()
        .filter(|m| m.role == Role::System)
        .flat_map(|m| m.text.split('\n'))
        .filter_map(|line| {
            SKILL_LABEL
                .captures(line.trim())
                .map(|captures| captures[1].to_string())
        })
        .collect();
    for message in prompt.iter().filter(|m| m.role == Role::Assistant) {
        for (tool_name, input) in &message.tool_calls {
            if *tool_name != LOAD_SKILL_TOOL_NAME {
                continue;
            }
            let parsed = match input {
                JsonValue::String(text) => serde_json::from_str(text).ok(),
                other => Some((*other).clone()),
            };
            if let Some(skill) = parsed
                .as_ref()
                .and_then(|value| value.get("skill"))
                .and_then(JsonValue::as_str)
            {
                ids.push(skill.to_string());
            }
        }
    }
    ids
}

// ---------------------------------------------------------------------------------------------
// mock-model-fixtures.ts
// ---------------------------------------------------------------------------------------------

fn tool_input_property_names(schema: Option<&JsonValue>) -> Vec<String> {
    schema
        .and_then(|schema| schema.get("properties"))
        .and_then(JsonValue::as_object)
        .map(|properties| properties.keys().cloned().collect())
        .unwrap_or_default()
}

fn has_declared_input_properties(schema: Option<&JsonValue>) -> bool {
    schema
        .and_then(|schema| schema.get("properties"))
        .is_some_and(JsonValue::is_object)
}

static TOPIC_WORD: LazyLock<Regex> = LazyLock::new(|| regex(r"\btopic\b"));

/// `createMockAuthoredToolInput`.
fn create_mock_authored_tool_input(
    tool: &AvailableTool<'_>,
    message: &str,
    city: &str,
) -> JsonValue {
    let schema = tool.input_schema.as_ref();
    let properties = tool_input_property_names(schema);
    let has = |name: &str| properties.iter().any(|property| property == name);
    if tool.name == "ask_question" || (has("prompt") && has("options")) {
        return create_ask_question_input(message);
    }
    if has("command") {
        return json!({ "command": resolve_shell_command(message) });
    }
    if has("topic")
        || (!has_declared_input_properties(schema) && TOPIC_WORD.is_match(&normalize_text(message)))
    {
        return json!({ "topic": resolve_lookup_topic(message) });
    }
    let anchored = extract_anchored_inputs(&properties, message);
    if !anchored.is_empty() {
        return JsonValue::Object(anchored);
    }
    if properties.len() == 1 && properties[0] == "message" {
        return json!({ "message": message });
    }
    if has("city") || !has_declared_input_properties(schema) {
        return json!({ "city": city });
    }
    match create_json_schema_sample(schema) {
        JsonValue::Object(sample) => JsonValue::Object(sample),
        _ => json!({}),
    }
}

/// `extractAnchoredInputs`: `label "x"`, ``value `x` ``, `note: 'x'` anchored to property names.
fn extract_anchored_inputs(properties: &[String], message: &str) -> Map<String, JsonValue> {
    let mut inputs = Map::new();
    for property in properties {
        let pattern = Regex::new(&format!(
            r#"(?i)\b{}\b\s*(?:to|=|:)?\s*(?:`([^`]+)`|"([^"]+)"|'([^']+)')"#,
            regex::escape(property)
        ));
        let Ok(pattern) = pattern else { continue };
        if let Some(value) = pattern.captures(message).and_then(|captures| {
            captures
                .get(1)
                .or_else(|| captures.get(2))
                .or_else(|| captures.get(3))
        }) {
            inputs.insert(
                property.clone(),
                JsonValue::String(value.as_str().trim().to_string()),
            );
        }
    }
    inputs
}

static EXACT_STRING: LazyLock<Regex> = LazyLock::new(|| {
    regex(
        r#"(?i)\breply\s+with\s+the\s+exact\s+string\s+(`([^`]+)`|"([^"]+)"|'([^']+)'|([^\s.]+))\s+and\s+nothing\s+else\b"#,
    )
});
static INLINE_EXACT_BLOCK: LazyLock<Regex> = LazyLock::new(|| {
    regex(
        r"(?i)\breply\s+with\s+exactly(?:\s+the\s+following\s+text\s+and\s+nothing\s+else)?:\s*(.+)$",
    )
});
static EXACT_BLOCK_HEADER: LazyLock<Regex> = LazyLock::new(|| {
    regex(r"(?i)\breply\s+with\s+exactly\s+the\s+following\s+text\s+and\s+nothing\s+else:\s*$")
});
static EXACT_HEADER: LazyLock<Regex> =
    LazyLock::new(|| regex(r"(?i)\breply\s+with\s+exactly:\s*$"));
static EXACT_TOKEN: LazyLock<Regex> = LazyLock::new(|| {
    regex(
        r#"(?i)\binclude\s+the\s+exact\s+token\s+(`([^`]+)`|"([^"]+)"|'([^']+)'|([^\s.]+))\s+verbatim\b"#,
    )
});

/// `resolveMockFixtureToken`: loaded skill results, then system text, then the current turn's
/// trailing user batch (earlier turns' directives never leak).
fn resolve_mock_fixture_token(prompt: &[PromptMessage<'_>]) -> Option<String> {
    loaded_skill_result_texts(prompt)
        .into_iter()
        .chain([system_text(prompt), trailing_user_text(prompt)])
        .find_map(|text| resolve_exact_fixture_reply(&text))
}

fn trailing_user_text(prompt: &[PromptMessage<'_>]) -> String {
    let mut texts: Vec<&str> = Vec::new();
    for message in prompt.iter().rev() {
        match message.role {
            Role::System => continue,
            Role::User => {}
            _ => break,
        }
        if is_agents_announcement_text(message.text.trim()) {
            continue;
        }
        texts.insert(0, &message.text);
    }
    texts.join("\n")
}

fn loaded_skill_result_texts(prompt: &[PromptMessage<'_>]) -> Vec<String> {
    prompt
        .iter()
        .filter(|m| matches!(m.role, Role::Tool | Role::Assistant))
        .flat_map(|m| m.tool_results.iter())
        .filter(|part| {
            part.tool_name == LOAD_SKILL_TOOL_NAME
                && !matches!(part.output, ToolResultOutput::ExecutionDenied { .. })
        })
        .map(|part| format_tool_output(&tool_output_value(part.output)))
        .collect()
}

fn match_exact_value(pattern: &Regex, text: &str) -> Option<String> {
    let captures = pattern.captures(text)?;
    let value = [2, 3, 4, 5, 1]
        .into_iter()
        .find_map(|group| captures.get(group))
        .map_or("", |m| m.as_str());
    Some(value.trim().to_string())
}

fn resolve_exact_fixture_reply(text: &str) -> Option<String> {
    if let Some(value) = match_exact_value(&EXACT_STRING, text) {
        return Some(value);
    }
    let lines: Vec<&str> = text
        .split('\n')
        .map(|line| line.trim_end_matches('\r'))
        .collect();
    for (index, line) in lines.iter().enumerate() {
        let line = line.trim();
        if let Some(value) = INLINE_EXACT_BLOCK
            .captures(line)
            .and_then(|captures| captures.get(1))
        {
            return Some(value.as_str().trim().to_string());
        }
        if (EXACT_BLOCK_HEADER.is_match(line) || EXACT_HEADER.is_match(line))
            && let Some(next) = lines[index + 1..]
                .iter()
                .map(|candidate| candidate.trim())
                .find(|candidate| !candidate.is_empty())
        {
            return Some(next.to_string());
        }
    }
    match_exact_value(&EXACT_TOKEN, text)
}

static INVOCATION_JSON_CITY: LazyLock<Regex> = LazyLock::new(|| regex(r#""city"\s*:\s*"([^"]+)""#));
static PREPOSITION_CITY: LazyLock<Regex> =
    LazyLock::new(|| regex(r"\b(?:in|for)\s+([A-Za-z][A-Za-z\s.-]*?)(?:[?.!,]|$)"));
static CAPITALIZED_CITY: LazyLock<Regex> =
    LazyLock::new(|| regex(r"\b([A-Z][a-z]+(?:\s+[A-Z][a-z]+)*)\b"));

/// `resolveWeatherCity`.
fn resolve_weather_city(message: &str) -> String {
    if let Some(city) = INVOCATION_JSON_CITY
        .captures(message)
        .and_then(|captures| captures.get(1))
    {
        return city.as_str().trim().to_string();
    }
    PREPOSITION_CITY
        .captures(message)
        .or_else(|| CAPITALIZED_CITY.captures(message))
        .and_then(|captures| captures.get(1))
        .map(|city| city.as_str().trim().to_string())
        .filter(|city| !city.is_empty())
        .unwrap_or_else(|| "Brooklyn".to_string())
}

static INPUT_OPTION: LazyLock<Regex> =
    LazyLock::new(|| regex(r#"(?i)\bid\b\s*:?\s*"([^"]+)"\s*,\s*label\b\s*:?\s*"([^"]+)""#));
static ALLOW_FREEFORM: LazyLock<Regex> = LazyLock::new(|| {
    regex(r"(?i)\ballow\s*freeform\s+(?:to\s+)?true\b|\ballowfreeform\s+(?:to\s+)?true\b")
});
static PROMPT_SINGLE: LazyLock<Regex> =
    LazyLock::new(|| regex(r"(?i)\b(?:set\s+)?prompt\s+to:\s*'([^']+)'"));
static PROMPT_DOUBLE: LazyLock<Regex> =
    LazyLock::new(|| regex(r#"(?i)\b(?:set\s+)?prompt\s+to:\s*"([^"]+)""#));
static ASK: LazyLock<Regex> =
    LazyLock::new(|| regex(r"(?i)\bask(?:\s+me)?\s+(?:to\s+)?(.+?)(?:\.|$)"));

fn create_ask_question_input(message: &str) -> JsonValue {
    let mut input = Map::new();
    let prompt = PROMPT_SINGLE
        .captures(message)
        .or_else(|| PROMPT_DOUBLE.captures(message))
        .and_then(|captures| captures.get(1))
        .map(|prompt| prompt.as_str().trim().to_string())
        .filter(|prompt| !prompt.is_empty())
        .or_else(|| {
            ASK.captures(message)
                .and_then(|captures| captures.get(1))
                .map(|ask| ask.as_str().trim().to_string())
                .filter(|ask| !ask.is_empty())
        })
        .unwrap_or_else(|| "Please choose an option.".to_string());
    input.insert("prompt".into(), JsonValue::String(prompt));
    let options: Vec<JsonValue> = INPUT_OPTION
        .captures_iter(message)
        .map(|captures| json!({ "id": &captures[1], "label": &captures[2] }))
        .collect();
    if !options.is_empty() {
        input.insert("options".into(), JsonValue::Array(options));
    }
    if ALLOW_FREEFORM.is_match(message) {
        input.insert("allowFreeform".into(), JsonValue::Bool(true));
    }
    JsonValue::Object(input)
}

static BACKTICK: LazyLock<Regex> = LazyLock::new(|| regex(r"`([^`]+)`"));
static QUOTED_COMMAND: LazyLock<Regex> =
    LazyLock::new(|| regex(r#"(?i)\b(?:run|command)\s+["']([^"']+)["']"#));
static BARE_COMMAND: LazyLock<Regex> = LazyLock::new(|| regex(r"(?i)\bcommand\s+(.+?)(?:\.|$)"));

fn resolve_shell_command(message: &str) -> String {
    if let Some(command) = BACKTICK
        .captures(message)
        .and_then(|captures| captures.get(1))
    {
        return command.as_str().trim().to_string();
    }
    QUOTED_COMMAND
        .captures(message)
        .or_else(|| BARE_COMMAND.captures(message))
        .and_then(|captures| captures.get(1))
        .map(|command| command.as_str().trim().to_string())
        .filter(|command| !command.is_empty())
        .unwrap_or_else(|| "pwd".to_string())
}

static LOOKUP_TOPIC: LazyLock<Regex> =
    LazyLock::new(|| regex(r#"\btopic\s+['"]?([A-Za-z0-9_.-]+)['"]?"#));

fn resolve_lookup_topic(message: &str) -> String {
    LOOKUP_TOPIC
        .captures(message)
        .map_or_else(|| "demo".to_string(), |captures| captures[1].to_string())
}

// ---------------------------------------------------------------------------------------------
// mock-structured-output.ts
// ---------------------------------------------------------------------------------------------

/// `createJsonSchemaSample`: a deterministic value satisfying a JSON Schema.
pub fn create_json_schema_sample(schema: Option<&JsonValue>) -> JsonValue {
    let Some(schema) = schema.and_then(JsonValue::as_object) else {
        return json!({});
    };
    if let Some(value) = schema.get("const") {
        return value.clone();
    }
    if let Some(first) = schema
        .get("enum")
        .and_then(JsonValue::as_array)
        .and_then(|values| values.first())
    {
        return first.clone();
    }
    let first_schema = |value: Option<&JsonValue>| -> Option<JsonValue> {
        match value? {
            JsonValue::Array(items) => items.first().cloned(),
            other => Some(other.clone()),
        }
    };
    if let Some(composite) =
        first_schema(schema.get("oneOf")).or_else(|| first_schema(schema.get("anyOf")))
    {
        return create_json_schema_sample(Some(&composite));
    }
    let items_sample = || {
        JsonValue::Array(vec![create_json_schema_sample(
            first_schema(schema.get("items")).as_ref(),
        )])
    };
    let schema_type = match schema.get("type") {
        Some(JsonValue::String(kind)) => Some(kind.as_str()),
        Some(JsonValue::Array(kinds)) => kinds
            .iter()
            .filter_map(JsonValue::as_str)
            .find(|kind| *kind != "null"),
        _ => None,
    };
    match schema_type {
        Some("array") => items_sample(),
        Some("boolean") => JsonValue::Bool(true),
        Some("integer" | "number") => json!(1),
        Some("null") => JsonValue::Null,
        Some("object") => object_sample(schema),
        Some("string") => JsonValue::String(
            match schema.get("format").and_then(JsonValue::as_str) {
                Some("date") => "2026-01-01",
                Some("date-time") => "2026-01-01T00:00:00.000Z",
                Some("email") => "eve@example.com",
                Some("uri") => "https://example.com",
                _ => "structured-output",
            }
            .to_string(),
        ),
        _ if schema.get("properties").is_some_and(JsonValue::is_object) => object_sample(schema),
        _ if schema.contains_key("items") => items_sample(),
        _ => json!({}),
    }
}

fn object_sample(schema: &Map<String, JsonValue>) -> JsonValue {
    let empty = Map::new();
    let properties = schema
        .get("properties")
        .and_then(JsonValue::as_object)
        .unwrap_or(&empty);
    let mut keys: Vec<&str> = schema
        .get("required")
        .and_then(JsonValue::as_array)
        .map(|required| required.iter().filter_map(JsonValue::as_str).collect())
        .unwrap_or_default();
    for key in properties.keys() {
        if !keys.contains(&key.as_str()) {
            keys.push(key);
        }
    }
    let mut sample = Map::new();
    for key in keys {
        sample.insert(
            key.to_string(),
            create_json_schema_sample(properties.get(key)),
        );
    }
    JsonValue::Object(sample)
}

#[cfg(test)]
#[path = "mock_authored_eve_tests.rs"]
mod eve_tests;
