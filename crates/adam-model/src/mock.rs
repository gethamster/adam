//! Deterministic mock model for eval fixtures (`evals/mock-model.ts`).

use std::sync::Arc;

use adam_definitions::{BoxError, BoxFuture};
use adam_protocol::{
    AssistantContentPart, AssistantMessageContent, JsonValue, ModelMessage, ToolContentPart,
    ToolResultOutput, UserContentPart, UserMessageContent, UserMessageKind,
};
use parking_lot::Mutex;

use crate::error::{ModelError, ModelResult};
use crate::model::{LanguageModel, ModelStream};
use crate::providers::convert::{tool_result_is_error, tool_result_text};
use crate::types::{
    FinishReason, ModelRequest, ModelStreamPart, ModelUsage, ResponseMetadata, ToolSpec,
};
use crate::usage::estimate_token_count;

pub const MOCK_DEFAULT_MODEL_ID: &str = "model";
pub const MOCK_DEFAULT_PROVIDER: &str = "eve-mock";
pub const MOCK_DEFAULT_RESPONSE: &str = "Mock response";
/// Fixed response timestamp (`2026-01-01T00:00:00.000Z`).
pub const MOCK_RESPONSE_TIMESTAMP: &str = "2026-01-01T00:00:00.000Z";
/// Label of the framework-injected `[Agents]` announcement (`subagents/handles/prompt.ts`).
pub const AGENTS_SNIPPET_LABEL: &str = "[Agents]";
/// Label of the framework-injected pending-approval notice (`harness/hitl/approval-prompt.ts`).
pub const PENDING_APPROVALS_LABEL: &str = "[Pending approvals]";

/// A text-only view of one message passed to a mock model.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MockModelMessage {
    pub role: String,
    pub text: String,
}

/// A tool available to a mock model call.
#[derive(Clone, Debug, PartialEq)]
pub struct MockModelTool {
    pub name: String,
    pub description: Option<String>,
    pub input_schema: Option<JsonValue>,
}

/// A completed tool call present in the model prompt.
#[derive(Clone, Debug, PartialEq)]
pub struct MockModelToolResult {
    pub id: String,
    pub name: String,
    pub output: JsonValue,
    pub is_error: bool,
}

/// Normalized input supplied to a [`MockModelResponder`].
#[derive(Clone, Debug, PartialEq)]
pub struct MockModelRequest {
    pub messages: Vec<MockModelMessage>,
    pub user_messages: Vec<String>,
    pub last_user_message: Option<String>,
    pub user_message_count: usize,
    pub tools: Vec<MockModelTool>,
    pub tool_results: Vec<MockModelToolResult>,
    /// How many model calls this session made before this one, derived from the prompt alone
    /// (adam's scripted catalog indexes its replies with it; eve's programmatic responders have
    /// no equivalent): one per authored user turn after the first, plus one per batch of tool
    /// results (each fed one follow-up call; parallel results are one batch). A cancelled turn
    /// leaves no assistant or tool messages behind, so it adds nothing beyond its user turn.
    pub prior_model_calls: usize,
}

/// One tool call emitted by a mock model response.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct MockModelToolCall {
    pub name: String,
    pub input: Option<JsonValue>,
    pub id: Option<String>,
}

impl MockModelToolCall {
    pub fn new(name: impl Into<String>, input: JsonValue) -> Self {
        Self {
            name: name.into(),
            input: Some(input),
            id: None,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MockModelUsage {
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
}

/// Advanced response shape for text, tool calls, and explicit token usage.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct MockModelResponse {
    pub text: Option<String>,
    pub tool_calls: Vec<MockModelToolCall>,
    pub usage: Option<MockModelUsage>,
}

impl From<&str> for MockModelResponse {
    fn from(value: &str) -> Self {
        MockModelResponse {
            text: Some(value.to_string()),
            ..Default::default()
        }
    }
}
impl From<String> for MockModelResponse {
    fn from(value: String) -> Self {
        MockModelResponse {
            text: Some(value),
            ..Default::default()
        }
    }
}

/// Produces the next deterministic mock-model response.
pub type MockModelResponder = Arc<
    dyn Fn(MockModelRequest) -> BoxFuture<'static, Result<MockModelResponse, BoxError>>
        + Send
        + Sync,
>;

/// A deterministic local language model for eval fixtures.
#[derive(Clone)]
pub struct MockModel {
    model_id: String,
    provider: String,
    respond: MockModelResponder,
    calls: Arc<Mutex<Vec<MockModelRequest>>>,
}

impl std::fmt::Debug for MockModel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MockModel")
            .field("model_id", &self.model_id)
            .field("provider", &self.provider)
            .finish()
    }
}

impl Default for MockModel {
    fn default() -> Self {
        Self::text(MOCK_DEFAULT_RESPONSE)
    }
}

impl MockModel {
    /// A static reply (`mockModel("...")`).
    pub fn text(reply: impl Into<String>) -> Self {
        let reply = reply.into();
        Self::respond(move |_| MockModelResponse::from(reply.clone()))
    }

    /// A prompt-aware synchronous responder.
    pub fn respond<R>(respond: impl Fn(MockModelRequest) -> R + Send + Sync + 'static) -> Self
    where
        R: Into<MockModelResponse>,
    {
        let respond = Arc::new(respond);
        Self::respond_async(move |request| {
            let respond = Arc::clone(&respond);
            Box::pin(async move { Ok(respond(request).into()) })
        })
    }

    /// An async responder that may fail.
    pub fn respond_async(
        respond: impl Fn(MockModelRequest) -> BoxFuture<'static, Result<MockModelResponse, BoxError>>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        Self {
            model_id: MOCK_DEFAULT_MODEL_ID.to_string(),
            provider: MOCK_DEFAULT_PROVIDER.to_string(),
            respond: Arc::new(respond),
            calls: Arc::new(Mutex::new(Vec::new())),
        }
    }

    pub fn with_model_id(mut self, model_id: impl Into<String>) -> Self {
        self.model_id = model_id.into();
        self
    }
    pub fn with_provider(mut self, provider: impl Into<String>) -> Self {
        self.provider = provider.into();
        self
    }

    /// Every request this model has answered, in order.
    pub fn calls(&self) -> Vec<MockModelRequest> {
        self.calls.lock().clone()
    }
}

/// `TASK_DELIVERY_CONTEXT_LABEL` (`tasks/delivery-context.ts`, `adam_tasks`): the runtime-authored
/// task-state context a background task wake carries.
const TASK_DELIVERY_CONTEXT_LABEL: &str = "[Task state]";

/// True when text is framework scaffolding rather than authored input.
pub fn is_framework_scaffolding(message: &str) -> bool {
    let text = message.trim();
    text.starts_with(AGENTS_SNIPPET_LABEL) || text.starts_with(PENDING_APPROVALS_LABEL)
}

/// True when the text is a framework-injected `[Agents]` announcement.
pub fn is_agents_announcement_text(text: &str) -> bool {
    text.starts_with(AGENTS_SNIPPET_LABEL)
}

/// Extracts all text from one history message (text and reasoning parts, tool results as text).
pub fn extract_message_text(message: &ModelMessage) -> String {
    match message {
        ModelMessage::System { content, .. } => content.clone(),
        ModelMessage::User { content, .. } => match content {
            UserMessageContent::Text(text) => text.clone(),
            UserMessageContent::Parts(parts) => parts
                .iter()
                .filter_map(|part| match part {
                    UserContentPart::Text { text, .. } => Some(text.as_str()),
                    _ => None,
                })
                .collect(),
        },
        ModelMessage::Assistant { content, .. } => match content {
            AssistantMessageContent::Text(text) => text.clone(),
            AssistantMessageContent::Parts(parts) => parts
                .iter()
                .filter_map(|part| match part {
                    AssistantContentPart::Text { text, .. }
                    | AssistantContentPart::Reasoning { text, .. } => Some(text.clone()),
                    AssistantContentPart::ToolResult { output, .. } => {
                        Some(format_value(&normalize_tool_output(output)))
                    }
                    _ => None,
                })
                .collect(),
        },
        ModelMessage::Tool { content, .. } => content
            .iter()
            .filter_map(|part| match part {
                ToolContentPart::ToolResult { output, .. } => {
                    Some(format_value(&normalize_tool_output(output)))
                }
                ToolContentPart::ToolApprovalResponse { .. } => None,
            })
            .collect(),
    }
}

fn normalize_tool_output(output: &ToolResultOutput) -> JsonValue {
    match output {
        ToolResultOutput::Json { value } | ToolResultOutput::ErrorJson { value } => value.clone(),
        ToolResultOutput::Content { value } => {
            serde_json::to_value(value).unwrap_or(JsonValue::Null)
        }
        other => JsonValue::String(tool_result_text(other)),
    }
}

fn format_value(value: &JsonValue) -> String {
    match value {
        JsonValue::String(text) => text.clone(),
        other => serde_json::to_string(other).unwrap_or_default(),
    }
}

/// True for a tool message carrying only approval responses. eve's mock sees the provider
/// prompt, where the AI SDK strips (non-provider-executed) approval responses and drops the
/// tool messages left empty, so a resumed approval does not read as an extra tool result.
fn is_approval_response_only(message: &ModelMessage) -> bool {
    match message {
        ModelMessage::Tool { content, .. } => content
            .iter()
            .all(|part| matches!(part, ToolContentPart::ToolApprovalResponse { .. })),
        _ => false,
    }
}

/// Builds the responder-facing request from a model request.
pub fn create_mock_request(request: &ModelRequest) -> MockModelRequest {
    let mut messages: Vec<MockModelMessage> = request
        .system
        .iter()
        .map(|system| MockModelMessage {
            role: "system".into(),
            text: system.content.clone(),
        })
        .collect();
    // The runtime-authored `[Task state]` context rides a context kind but is task state a
    // responder reads (eve's fixture-tasks mock keys its reports off it), so it stays a user
    // message below.
    // `messages` is the whole prompt the provider would see, exactly as eve's `createRequest`
    // builds it: responders inspect framework messages too (the compaction checkpoint marker, the
    // `[Agents]` notice). Approval-response-only tool messages never reach a provider prompt.
    let prompt: Vec<&ModelMessage> = request
        .messages
        .iter()
        .filter(|message| !is_approval_response_only(message))
        .collect();
    messages.extend(prompt.iter().map(|message| MockModelMessage {
        role: message.role().to_string(),
        text: extract_message_text(message),
    }));
    // Authored-instruction reminders (skills/agents content loaded onto the session) are not
    // authored turns: eve's scripted responders key off the human's messages, so they must not
    // count as user messages. Unlike eve, these carry arbitrary authored text with no
    // recognizable prefix `is_framework_scaffolding` could match, so they are excluded by their
    // `UserMessageKind` instead. Every other framework-authored kind (background-task
    // notifications, continuations, retries, ...) stays a user message, matching eve's
    // `createRequest`, where only `isFrameworkScaffolding` narrows `userMessages`.
    let is_authored_user = |message: &ModelMessage| {
        message.role() == "user"
            && (!matches!(
                message.user_kind(),
                Some(UserMessageKind::ContextInstruction | UserMessageKind::ContextState)
            ) || extract_message_text(message).starts_with(TASK_DELIVERY_CONTEXT_LABEL))
            && !is_framework_scaffolding(&extract_message_text(message))
    };
    let user_messages: Vec<String> = prompt
        .iter()
        .filter(|message| is_authored_user(message))
        .map(|message| extract_message_text(message))
        .collect();
    // The `[Task state]` context rides alongside the task wake that carries it: responders read
    // it, but it is not a turn of its own, so it never advances the scripted position.
    let turn_messages = user_messages
        .iter()
        .filter(|message| !message.starts_with(TASK_DELIVERY_CONTEXT_LABEL))
        .count();
    let mut prior_model_calls = turn_messages.saturating_sub(1);
    let mut index = 0;
    while index < prompt.len() {
        if prompt[index].role() != "tool" {
            index += 1;
            continue;
        }
        // Every batch fed exactly one follow-up call, even when that call's output was elided
        // from history (an `<eve-empty-delivery/>` reply) before the next authored message.
        prior_model_calls += 1;
        index = prompt[index..]
            .iter()
            .position(|message| message.role() != "tool")
            .map_or(prompt.len(), |offset| index + offset);
    }
    MockModelRequest {
        prior_model_calls,
        last_user_message: user_messages.last().cloned(),
        user_message_count: user_messages.len(),
        user_messages,
        tool_results: extract_tool_results(request),
        tools: request
            .tools
            .iter()
            .map(|tool| match tool {
                ToolSpec::Function {
                    name,
                    description,
                    input_schema,
                    ..
                } => MockModelTool {
                    name: name.clone(),
                    description: description.clone(),
                    input_schema: Some(JsonValue::Object(input_schema.clone())),
                },
                ToolSpec::Provider { name, .. } => MockModelTool {
                    name: name.clone(),
                    description: None,
                    input_schema: None,
                },
            })
            .collect(),
        messages,
    }
}

fn extract_tool_results(request: &ModelRequest) -> Vec<MockModelToolResult> {
    let mut results = Vec::new();
    for message in &request.messages {
        match message {
            ModelMessage::Tool { content, .. } => {
                for part in content {
                    if let ToolContentPart::ToolResult {
                        tool_call_id,
                        tool_name,
                        output,
                        ..
                    } = part
                    {
                        results.push(MockModelToolResult {
                            id: tool_call_id.clone(),
                            name: tool_name.clone(),
                            output: normalize_tool_output(output),
                            is_error: tool_result_is_error(output),
                        });
                    }
                }
            }
            ModelMessage::Assistant {
                content: AssistantMessageContent::Parts(parts),
                ..
            } => {
                for part in parts {
                    if let AssistantContentPart::ToolResult {
                        tool_call_id,
                        tool_name,
                        output,
                        ..
                    } = part
                    {
                        results.push(MockModelToolResult {
                            id: tool_call_id.clone(),
                            name: tool_name.clone(),
                            output: normalize_tool_output(output),
                            is_error: tool_result_is_error(output),
                        });
                    }
                }
            }
            _ => {}
        }
    }
    results
}

/// Renders a mock response as the stream parts a real provider would emit.
pub fn mock_response_parts(
    response: &MockModelResponse,
    request: &ModelRequest,
    model_id: &str,
) -> ModelResult<Vec<ModelStreamPart>> {
    if response.text.is_none() && response.tool_calls.is_empty() {
        return Err(ModelError::Other(
            "mockModel responders must return text or at least one item in \"toolCalls\"."
                .to_string(),
        ));
    }
    let user_count = request
        .messages
        .iter()
        .filter(|message| matches!(message, ModelMessage::User { .. }))
        .count();
    let result_count = extract_tool_results(request).len();
    let mut parts = vec![
        ModelStreamPart::StreamStart { warnings: vec![] },
        ModelStreamPart::ResponseMetadata(ResponseMetadata {
            id: Some(format!("mock-response-{user_count}-{result_count}")),
            model_id: Some(model_id.to_string()),
            timestamp: Some(MOCK_RESPONSE_TIMESTAMP.to_string()),
        }),
    ];
    if let Some(text) = &response.text {
        parts.push(ModelStreamPart::TextStart {
            id: "mock-text-0".into(),
            provider_metadata: None,
        });
        if !text.is_empty() {
            parts.push(ModelStreamPart::TextDelta {
                id: "mock-text-0".into(),
                delta: text.clone(),
            });
        }
        parts.push(ModelStreamPart::TextEnd {
            id: "mock-text-0".into(),
            provider_metadata: None,
        });
    }
    for (index, call) in response.tool_calls.iter().enumerate() {
        let input = call.input.clone().unwrap_or_else(|| serde_json::json!({}));
        let id = call
            .id
            .clone()
            .unwrap_or_else(|| format!("mock-tool-call-{user_count}-{result_count}-{}", index + 1));
        parts.push(ModelStreamPart::ToolCall {
            tool_call_id: id,
            tool_name: call.name.clone(),
            raw_input: serde_json::to_string(&input).unwrap_or_default(),
            input,
            provider_executed: false,
            invalid: None,
            provider_metadata: None,
        });
    }
    let prompt_text = request
        .system
        .iter()
        .map(|system| system.content.clone())
        .chain(request.messages.iter().map(extract_message_text))
        .collect::<Vec<_>>()
        .join(" ");
    let output_text =
        std::iter::once(response.text.clone().unwrap_or_default())
            .chain(response.tool_calls.iter().map(|call| {
                format_value(&call.input.clone().unwrap_or_else(|| serde_json::json!({})))
            }))
            .collect::<Vec<_>>()
            .join(" ");
    let usage = response.usage.unwrap_or_default();
    parts.push(ModelStreamPart::Finish {
        finish_reason: if response.tool_calls.is_empty() {
            FinishReason::Stop
        } else {
            FinishReason::ToolCalls
        },
        usage: ModelUsage {
            input_tokens: usage
                .input_tokens
                .unwrap_or_else(|| estimate_token_count(&prompt_text)),
            output_tokens: usage
                .output_tokens
                .unwrap_or_else(|| estimate_token_count(&output_text)),
            ..Default::default()
        },
        provider_metadata: None,
    });
    Ok(parts)
}

impl LanguageModel for MockModel {
    fn provider(&self) -> &str {
        &self.provider
    }
    fn model_id(&self) -> &str {
        &self.model_id
    }
    fn is_mock(&self) -> bool {
        true
    }
    fn stream(&self, request: ModelRequest) -> BoxFuture<'_, ModelResult<ModelStream>> {
        Box::pin(async move {
            let mock_request = create_mock_request(&request);
            self.calls.lock().push(mock_request.clone());
            let response = (self.respond)(mock_request)
                .await
                .map_err(|error| ModelError::Other(error.to_string()))?;
            let parts = mock_response_parts(&response, &request, &self.model_id)?;
            Ok(Box::pin(futures::stream::iter(parts.into_iter().map(Ok))) as ModelStream)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::collect_stream;
    use crate::types::GeneratedPart;

    #[tokio::test]
    async fn echoes_last_user_message() {
        let model = MockModel::respond(|request| {
            format!("Echo: {}", request.last_user_message.unwrap_or_default())
        });
        let request = ModelRequest::new(vec![
            ModelMessage::user_text("[Agents]\n- worker"),
            ModelMessage::user_text("hello"),
        ]);
        let result = collect_stream(model.stream(request).await.unwrap())
            .await
            .unwrap();
        assert_eq!(result.text(), "Echo: hello");
        assert_eq!(result.response.id.as_deref(), Some("mock-response-2-0"));
        assert_eq!(model.calls().len(), 1);
        assert_eq!(model.calls()[0].user_message_count, 1);
    }

    /// eve's `createRequest` keeps every prompt message in `messages` (the compaction-envelope
    /// fixture's responder looks for the framework checkpoint marker there); authored-instruction
    /// reminders alone are left out of the user messages.
    #[test]
    fn framework_messages_stay_in_messages_but_reminders_are_not_user_turns() {
        let request = ModelRequest::new(vec![
            ModelMessage::user_text("seed"),
            ModelMessage::framework_user(UserMessageKind::ContextInstruction, "skill reminder"),
            ModelMessage::framework_user(
                UserMessageKind::ContextCompaction,
                "Summary of our conversation so far:",
            ),
            ModelMessage::user_text("follow-up"),
        ]);
        let mock = create_mock_request(&request);
        for text in ["skill reminder", "Summary of our conversation so far:"] {
            assert!(mock.messages.iter().any(|message| message.text == text));
        }
        assert_eq!(
            mock.user_messages,
            vec!["seed", "Summary of our conversation so far:", "follow-up"]
        );
        assert_eq!(mock.last_user_message.as_deref(), Some("follow-up"));
    }

    /// A task wake's `[Task state]` context is readable by responders but does not advance the
    /// scripted position: it accompanies the wake message rather than being a turn of its own
    /// (agent-subagents-hitl `mixed-runtime-action-approval` skipped its final reply otherwise).
    #[test]
    fn task_state_context_is_a_user_message_but_not_a_turn() {
        let request = ModelRequest::new(vec![
            ModelMessage::user_text("go"),
            ModelMessage::user_text("Background task task_1 (child) is completed."),
            ModelMessage::framework_user(
                UserMessageKind::ContextState,
                "[Task state]\n- child: completed",
            ),
        ]);
        let mock = create_mock_request(&request);
        assert_eq!(mock.user_messages.len(), 3);
        assert_eq!(
            mock.last_user_message.as_deref(),
            Some("[Task state]\n- child: completed")
        );
        assert_eq!(mock.prior_model_calls, 1);
    }

    #[test]
    fn omits_approval_response_only_tool_messages_like_the_provider_prompt() {
        let request = ModelRequest::new(vec![
            ModelMessage::user_text("go"),
            ModelMessage::Tool {
                content: vec![ToolContentPart::ToolApprovalResponse {
                    approval_id: "approval_call-1".into(),
                    approved: true,
                    reason: None,
                }],
                provider_options: None,
            },
            ModelMessage::Tool {
                content: vec![ToolContentPart::ToolResult {
                    tool_call_id: "call-1".into(),
                    tool_name: "echo".into(),
                    output: ToolResultOutput::Json {
                        value: serde_json::json!({"ok": true}),
                    },
                    provider_options: None,
                }],
                provider_options: None,
            },
        ]);
        let mock = create_mock_request(&request);
        let roles: Vec<&str> = mock.messages.iter().map(|m| m.role.as_str()).collect();
        assert_eq!(roles, ["user", "tool"]);
        assert_eq!(mock.tool_results.len(), 1);
    }

    #[tokio::test]
    async fn emits_tool_calls_with_derived_ids() {
        let model = MockModel::respond(|_| MockModelResponse {
            text: None,
            tool_calls: vec![MockModelToolCall::new(
                "bash",
                serde_json::json!({"command": "ls"}),
            )],
            usage: None,
        });
        let request = ModelRequest::new(vec![ModelMessage::user_text("go")]);
        let result = collect_stream(model.stream(request).await.unwrap())
            .await
            .unwrap();
        assert_eq!(result.finish_reason, Some(FinishReason::ToolCalls));
        match result.tool_calls().next().unwrap() {
            GeneratedPart::ToolCall { tool_call_id, .. } => {
                assert_eq!(tool_call_id, "mock-tool-call-1-0-1");
            }
            _ => panic!(),
        }
    }

    #[tokio::test]
    async fn rejects_empty_responses() {
        let model = MockModel::respond(|_| MockModelResponse::default());
        let request = ModelRequest::new(vec![ModelMessage::user_text("go")]);
        let error = model.stream(request).await.map(|_| ()).unwrap_err();
        assert!(error.to_string().contains("toolCalls"));
    }
}

#[cfg(test)]
mod eve_port_tests {
    //! Port of `evals/mock-model.test.ts`. "supports deterministic tool-call loops" needs the
    //! AI SDK's `generateText` loop; adam's equivalent is exercised end to end by the harness
    //! tool-loop tests (`emits_actions_requested_and_action_result_on_tool_call_step`) on top of
    //! `emits_tool_calls_with_derived_ids` here. "rejects empty advanced responses" is
    //! `rejects_empty_responses`.

    use super::*;
    use crate::model::collect_stream;
    use futures::StreamExt;

    async fn generate(model: &MockModel, messages: Vec<ModelMessage>) -> crate::GenerateResult {
        collect_stream(model.stream(ModelRequest::new(messages)).await.unwrap())
            .await
            .unwrap()
    }

    fn mock_message(role: &str, text: &str) -> MockModelMessage {
        MockModelMessage {
            role: role.into(),
            text: text.into(),
        }
    }

    #[tokio::test]
    async fn returns_a_deterministic_default_response() {
        let result = generate(
            &MockModel::default(),
            vec![ModelMessage::user_text("Hello")],
        )
        .await;

        assert_eq!(result.text(), "Mock response");
        assert_eq!(result.response.model_id.as_deref(), Some("model"));
        assert_eq!(result.usage.total_input_tokens(), 2);
        assert_eq!(result.usage.output_tokens, 4);
    }

    #[tokio::test]
    async fn accepts_a_static_response_and_streams_it() {
        let model = MockModel::text("Always the same");
        let deltas: Vec<String> = model
            .stream(ModelRequest::new(vec![ModelMessage::user_text("Hello")]))
            .await
            .unwrap()
            .filter_map(|part| async move {
                match part.unwrap() {
                    ModelStreamPart::TextDelta { delta, .. } => Some(delta),
                    _ => None,
                }
            })
            .collect()
            .await;

        assert_eq!(deltas.concat(), "Always the same");
    }

    #[tokio::test]
    async fn gives_responders_a_normalized_prompt_and_supports_identity_and_usage_overrides() {
        let model = MockModel::respond(|request| MockModelResponse {
            text: Some(format!(
                "{}:{}",
                request.user_message_count,
                request.last_user_message.clone().unwrap_or_default()
            )),
            usage: Some(MockModelUsage {
                input_tokens: Some(10),
                output_tokens: Some(20),
            }),
            ..Default::default()
        })
        .with_model_id("scripted")
        .with_provider("test-provider");

        let result = generate(
            &model,
            vec![
                ModelMessage::user_text("First"),
                ModelMessage::assistant_text("Previous"),
                ModelMessage::user_text("Second"),
            ],
        )
        .await;

        assert_eq!(result.text(), "2:Second");
        assert_eq!(result.response.model_id.as_deref(), Some("scripted"));
        assert_eq!(model.provider(), "test-provider");
        assert_eq!(result.usage.total_input_tokens(), 10);
        assert_eq!(result.usage.output_tokens, 20);
        let requests = model.calls();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].last_user_message.as_deref(), Some("Second"));
        assert_eq!(
            requests[0].messages,
            vec![
                mock_message("user", "First"),
                mock_message("assistant", "Previous"),
                mock_message("user", "Second"),
            ]
        );
        assert_eq!(requests[0].user_message_count, 2);
        assert_eq!(requests[0].user_messages, vec!["First", "Second"]);
    }

    #[tokio::test]
    async fn keeps_framework_scaffolding_out_of_authored_user_messages() {
        let agents = "[Agents]\n<agents>\n</agents>";
        let notice = [
            "[Pending approvals]",
            "The following tool calls are awaiting approval and have not executed:",
            "{\"requestId\":\"approval-1\",\"toolName\":\"gate\"}",
        ]
        .join("\n");
        let model = MockModel::respond(|request| {
            request
                .last_user_message
                .unwrap_or_else(|| "missing".into())
        });

        let result = generate(
            &model,
            vec![
                ModelMessage::user_text("Run the mixed approval flow."),
                ModelMessage::user_text(agents),
                ModelMessage::user_text(notice.clone()),
            ],
        )
        .await;

        assert_eq!(result.text(), "Run the mixed approval flow.");
        let request = &model.calls()[0];
        assert_eq!(
            request.last_user_message.as_deref(),
            Some("Run the mixed approval flow.")
        );
        assert_eq!(
            request.messages,
            vec![
                mock_message("user", "Run the mixed approval flow."),
                mock_message("user", agents),
                mock_message("user", &notice),
            ]
        );
        assert_eq!(request.user_message_count, 1);
        assert_eq!(request.user_messages, vec!["Run the mixed approval flow."]);
    }
}
