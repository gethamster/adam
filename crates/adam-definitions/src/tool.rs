//! Tools (`tools/definition.ts`, `tools/model-output.ts`, `tools/workflow-definition.ts`, `tools/dynamic.ts`).

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_protocol::{JsonObject, JsonValue, UserContent};
pub use adam_protocol::{ToolInputRequest, ToolInputResponse};
use serde::{Deserialize, Serialize};

use crate::approval::Approval;
use crate::connection::{ConnectionAuthError, TokenResult, ToolAuthOptions, ToolAuthProvider};
use crate::context::{CancelToken, SessionContext};
use crate::{BoxError, BoxFuture, BoxStream, DefinitionKey};

/// Model-facing tool result produced by `to_model_output` (`ToolModelOutput`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum ToolModelOutput {
    Text { value: String },
    Json { value: JsonValue },
    Content { value: Vec<ToolModelOutputPart> },
}

impl ToolModelOutput {
    pub fn text(value: impl Into<String>) -> Self {
        ToolModelOutput::Text {
            value: value.into(),
        }
    }
    pub fn json(value: JsonValue) -> Self {
        ToolModelOutput::Json { value }
    }
    pub fn content(value: Vec<ToolModelOutputPart>) -> Self {
        ToolModelOutput::Content { value }
    }
}

/// One part of a `content` output; file data is base64 so it survives the durable JSON boundary.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum ToolModelOutputPart {
    Text {
        text: String,
    },
    File {
        data: Base64FileData,
        #[serde(rename = "mediaType")]
        media_type: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filename: Option<String>,
    },
}

impl ToolModelOutputPart {
    pub fn text(text: impl Into<String>) -> Self {
        ToolModelOutputPart::Text { text: text.into() }
    }
    pub fn file(
        base64: impl Into<String>,
        media_type: impl Into<String>,
        filename: Option<String>,
    ) -> Self {
        ToolModelOutputPart::File {
            data: Base64FileData {
                kind: DataTag,
                data: base64.into(),
            },
            media_type: media_type.into(),
            filename,
        }
    }
}

adam_protocol::literal_marker!(DataTag = "data");

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Base64FileData {
    #[serde(rename = "type", default)]
    pub kind: DataTag,
    pub data: String,
}

/// Fixed acknowledgement returned when a background task is admitted.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskReceipt {
    pub status: adam_protocol::WorkingStatus,
    pub task_id: String,
}

/// Errors an authored tool can surface.
#[derive(Debug, thiserror::Error)]
pub enum ToolError {
    /// The tool needs the caller to authorize a provider before proceeding (`ctx.require_auth`).
    #[error(transparent)]
    Authorization(#[from] ConnectionAuthError),
    /// The tool input did not match the input schema.
    #[error("invalid tool input: {0}")]
    InvalidInput(String),
    #[error("tool execution was cancelled")]
    Cancelled,
    #[error(transparent)]
    Other(#[from] BoxError),
}

impl ToolError {
    pub fn other(error: impl std::error::Error + Send + Sync + 'static) -> Self {
        ToolError::Other(Box::new(error))
    }
    pub fn message(message: impl Into<String>) -> Self {
        ToolError::Other(message.into().into())
    }
}

/// What an `execute` produces: one value, or a stream of preliminary snapshots whose last item is
/// the final result.
pub enum ToolOutcome {
    Value(JsonValue),
    Stream(BoxStream<'static, Result<JsonValue, ToolError>>),
}

impl From<JsonValue> for ToolOutcome {
    fn from(value: JsonValue) -> Self {
        ToolOutcome::Value(value)
    }
}

/// Authored tool context passed as the last argument to `execute`.
pub trait ToolContext: SessionContext {
    /// Cancelled when the work this tool is doing is cancelled.
    fn abort(&self) -> &CancelToken;
    /// Id of the current tool call, the same `callId` carried by the call's stream events.
    fn call_id(&self) -> &str;
    /// Final runtime name of the current tool, including any namespace qualification.
    fn tool_name(&self) -> &str;
    /// Resolves the bearer token for an inline provider.
    fn get_token(
        &self,
        provider: ToolAuthProvider,
        options: Option<ToolAuthOptions>,
    ) -> BoxFuture<'_, Result<TokenResult, ConnectionAuthError>>;
    /// Builds the error that signals the caller must authorize before proceeding.
    fn require_auth(
        &self,
        provider: ToolAuthProvider,
        options: Option<ToolAuthOptions>,
    ) -> ToolError;
}

/// Metadata for an agent callable from a workflow tool.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowAgentMetadata {
    pub description: String,
}

/// Input a workflow tool passes to `agent()`.
#[derive(Clone, Debug, PartialEq)]
pub struct AgentInput {
    pub agent_id: Option<String>,
    pub message: UserContent,
    pub output_schema: Option<JsonObject>,
}

/// Context supplied to a workflow tool body.
pub trait WorkflowToolContext: ToolContext {
    /// Invokes an agent by its invocation name.
    fn agent(&self, target: &str, input: AgentInput)
    -> BoxFuture<'_, Result<JsonValue, ToolError>>;
    /// Metadata for agents callable by this workflow, including hidden agents.
    fn agents(&self) -> BTreeMap<String, WorkflowAgentMetadata>;
    /// Asks the human on the session's channel; awaiting the answer suspends the run.
    fn ask(&self, request: ToolInputRequest)
    -> BoxFuture<'_, Result<ToolInputResponse, ToolError>>;
}

pub type ToolExecuteFn = Arc<
    dyn Fn(JsonValue, Arc<dyn ToolContext>) -> BoxFuture<'static, Result<ToolOutcome, ToolError>>
        + Send
        + Sync,
>;
pub type WorkflowToolExecuteFn = Arc<
    dyn Fn(
            JsonValue,
            Arc<dyn WorkflowToolContext>,
        ) -> BoxFuture<'static, Result<ToolOutcome, ToolError>>
        + Send
        + Sync,
>;
pub type ToModelOutputFn =
    Arc<dyn Fn(JsonValue) -> BoxFuture<'static, Result<ToolModelOutput, ToolError>> + Send + Sync>;
pub type ApprovalKeyFn = Arc<dyn Fn(&JsonValue) -> String + Send + Sync>;
pub type LabelStartFn = Arc<dyn Fn(&JsonValue) -> String + Send + Sync>;
pub type LabelProgressFn = Arc<dyn Fn(&JsonValue, &JsonValue) -> String + Send + Sync>;

/// Presentation-safe labels for one tool.
#[derive(Clone, Default)]
pub struct ToolLabel {
    /// Label when one action invocation starts.
    pub start: Option<LabelStartFn>,
    /// Projects one preliminary output snapshot into label text.
    pub delta: Option<LabelProgressFn>,
    /// Projects a successful final output into settlement text.
    pub complete: Option<LabelProgressFn>,
}

impl std::fmt::Debug for ToolLabel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ToolLabel")
            .field("start", &self.start.is_some())
            .field("delta", &self.delta.is_some())
            .field("complete", &self.complete.is_some())
            .finish()
    }
}

/// How a tool executes.
#[derive(Clone)]
pub enum ToolExecution {
    /// Runs inline inside the harness step.
    Inline(ToolExecuteFn),
    /// Runs as a blocking durable workflow; the turn waits for its result.
    Workflow(WorkflowToolExecuteFn),
    /// Runs as a background durable task; the model receives a [`TaskReceipt`] immediately.
    Background(WorkflowToolExecuteFn),
}

impl ToolExecution {
    pub fn is_workflow(&self) -> bool {
        !matches!(self, ToolExecution::Inline(_))
    }
    pub fn is_background(&self) -> bool {
        matches!(self, ToolExecution::Background(_))
    }
}

/// Public tool definition authored in `agent/tools/*.rs`. Identity is path-derived: no `name`.
#[derive(Clone)]
pub struct ToolDefinition {
    pub description: String,
    /// JSON Schema (draft 2020-12) of the model-facing input.
    pub input_schema: JsonObject,
    pub output_schema: Option<JsonObject>,
    /// Whether delegated agent sessions receive this tool. Defaults to `true`.
    pub available_in_subagents: Option<bool>,
    pub label: Option<ToolLabel>,
    pub approval: Option<Approval>,
    /// Derives the input-scoped key recorded when this tool is approved.
    pub approval_key: Option<ApprovalKeyFn>,
    pub execution: ToolExecution,
    /// Projection controlling what the model sees as the tool result.
    pub to_model_output: Option<ToModelOutputFn>,
    pub definition_key: DefinitionKey,
}

impl ToolDefinition {
    pub fn new(
        description: impl Into<String>,
        input_schema: JsonObject,
        execute: ToolExecuteFn,
    ) -> Self {
        let description = description.into();
        Self {
            definition_key: DefinitionKey::tool(&description),
            description,
            input_schema,
            output_schema: None,
            available_in_subagents: None,
            label: None,
            approval: None,
            approval_key: None,
            execution: ToolExecution::Inline(execute),
            to_model_output: None,
        }
    }

    pub fn has_execute(&self) -> bool {
        true
    }
    pub fn requires_approval(&self) -> bool {
        self.approval.is_some()
    }
    pub fn has_model_output_projection(&self) -> bool {
        self.to_model_output.is_some()
    }
    pub fn available_in_subagents(&self) -> bool {
        self.available_in_subagents.unwrap_or(true)
    }
}

impl std::fmt::Debug for ToolDefinition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ToolDefinition")
            .field("description", &self.description)
            .field("workflow", &self.execution.is_workflow())
            .field("background", &self.execution.is_background())
            .field("requires_approval", &self.requires_approval())
            .finish()
    }
}

/// Marker discriminator for [`disable_tool`].
pub const DISABLED_TOOL_SENTINEL_KIND: &str = "eve:disabled-tool";
/// Marker discriminator for `disable_route`.
pub const DISABLED_ROUTE_SENTINEL_KIND: &str = "eve:disabled-channel";

/// Return value of a dynamic tool resolver: a single tool (named after the file slug), a map
/// (named by key), or nothing.
#[derive(Clone)]
pub enum DynamicToolResult {
    Single(Arc<ToolDefinition>),
    Map(BTreeMap<String, Arc<ToolDefinition>>),
    None,
}

impl std::fmt::Debug for DynamicToolResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DynamicToolResult::Single(t) => f.debug_tuple("Single").field(&t.description).finish(),
            DynamicToolResult::Map(m) => f
                .debug_tuple("Map")
                .field(&m.keys().collect::<Vec<_>>())
                .finish(),
            DynamicToolResult::None => f.write_str("None"),
        }
    }
}

/// Web search providers available through a gateway (`shared/web-search.ts`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WebSearchProvider {
    Exa,
    Parallel,
}
