//! Tools (`tools/definition.ts`, `tools/model-output.ts`, `tools/workflow-definition.ts`, `tools/dynamic.ts`).
//!
//! `tools/workflow-definition.test.ts`'s 7 cases are all **adapted** (no Rust equivalent), for two
//! reasons:
//!
//! - "infers input, output, and the workflow context", "exposes only step-safe capabilities on
//!   WorkflowStepToolContext", "provides progress yields and receipt projections for background
//!   workflows", and "keeps workflow capabilities off ordinary tools and top-level exports" are
//!   `expectTypeOf`/`@ts-expect-error` compile-time assertions that `WorkflowToolContext` (not
//!   plain `ToolContext`) is required to reach `agent`/`agents`/`ask`, and that a step body sees a
//!   narrower `WorkflowStepToolContext` without them. adam enforces the same shape structurally,
//!   checked by `cargo build`/`cargo doc` rather than a runtime test: [`WorkflowToolContext`]
//!   requires [`ToolContext`], which has no `agent`/`agents`/`ask` methods, and
//!   the ordinary [`WorkflowToolContext::step`] stays JSON-only, while
//!   [`WorkflowToolContext::step_with_context`] exposes only [`WorkflowChannelStepContext`].
//!   The one runtime assertion embedded in these cases, `isWorkflowToolDefinition(...)`, is
//!   [`ToolExecution::is_workflow`], already exercised by every test that builds a
//!   [`ToolExecution::Workflow`] or [`ToolExecution::Background`] value.
//! - "rejects an uncompiled workflow tool rather than running it inline" and the `it.each` pair
//!   "rejects a workflow executor in defineTool"/"rejects a workflow executor in bare object" test
//!   eve's two-phase JS bundler consistency check between the `defineWorkflowTool()` brand and a
//!   separately bundler-stamped `execute.workflowId`
//!   (`internal/authored-definition/schema-backed.ts`'s `normalizeToolDefinition`). adam's
//!   [`ToolExecution`] is a single enum (`Workflow`/`Background` vs. `Inline`/`BackgroundInline`),
//!   so a "branded but uncompiled" or "compiled but unbranded" state cannot be constructed — the
//!   mismatch these cases check for is structurally impossible. The one sub-case with a real adam
//!   analog — a background executor authored without going through the workflow-tool path — is
//!   already ported, under its correct eve title, in
//!   `adam-compiler/tests/authored_definition.rs::rejects_workflow_executors_during_compilation`
//!   (that title belongs to a different eve file,
//!   `authored-module-loader.scenario.test.ts`).

use std::collections::BTreeMap;
use std::sync::Arc;

pub use adam_protocol::workflow_tool::ToolInputResponseStatus;
use adam_protocol::{JsonObject, JsonValue, UserContent};
pub use adam_protocol::{ToolInputRequest, ToolInputResponse};
use serde::{Deserialize, Serialize};

use crate::approval::Approval;
use crate::authorization::AuthorizationSignal;
use crate::connection::{ConnectionAuthError, TokenResult, ToolAuthOptions, ToolAuthProvider};
use crate::context::{CancelToken, SessionContext};
use crate::durable_callbacks::{LiveDurableDynamicToolCallbacks, StampedDurableDynamicCallback};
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

/// One model-facing content part. Inline bytes and provider references survive durable JSON.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "ToolModelOutputPartWire", into = "ToolModelOutputPartWire")]
pub enum ToolModelOutputPart {
    ReferenceFile {
        reference: JsonValue,
        media_type: String,
        filename: Option<String>,
    },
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
    /// References a file owned by the target provider; validation occurs before model dispatch.
    pub fn reference_file(
        reference: JsonValue,
        media_type: impl Into<String>,
        filename: Option<String>,
    ) -> Self {
        Self::ReferenceFile {
            reference,
            media_type: media_type.into(),
            filename,
        }
    }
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

// A common wire variant keeps existing inline Rust fields source-compatible while encoding
// referenced files with the upstream `type:file` discriminator, rather than inventing a new ID.
#[derive(Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
enum ToolModelOutputPartWire {
    Text {
        text: String,
    },
    File {
        data: JsonValue,
        #[serde(rename = "mediaType")]
        media_type: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filename: Option<String>,
    },
}
impl From<ToolModelOutputPart> for ToolModelOutputPartWire {
    fn from(part: ToolModelOutputPart) -> Self {
        match part {
            ToolModelOutputPart::Text { text } => Self::Text { text },
            ToolModelOutputPart::File {
                data,
                media_type,
                filename,
            } => Self::File {
                data: serde_json::json!({"type":"data","data":data.data}),
                media_type,
                filename,
            },
            ToolModelOutputPart::ReferenceFile {
                reference,
                media_type,
                filename,
            } => Self::File {
                data: serde_json::json!({"type":"reference","reference":reference}),
                media_type,
                filename,
            },
        }
    }
}
impl TryFrom<ToolModelOutputPartWire> for ToolModelOutputPart {
    type Error = &'static str;
    fn try_from(part: ToolModelOutputPartWire) -> Result<Self, Self::Error> {
        match part {
            ToolModelOutputPartWire::Text { text } => Ok(Self::Text { text }),
            ToolModelOutputPartWire::File {
                data,
                media_type,
                filename,
            } if data["type"] == "reference" => {
                let reference = data
                    .get("reference")
                    .cloned()
                    .ok_or("File reference is missing.")?;
                Ok(Self::ReferenceFile {
                    reference,
                    media_type,
                    filename,
                })
            }
            ToolModelOutputPartWire::File {
                data,
                media_type,
                filename,
            } => {
                let data = serde_json::from_value(data)
                    .map_err(|_| "File data must contain base64 data or a provider reference.")?;
                Ok(Self::File {
                    data,
                    media_type,
                    filename,
                })
            }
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

/// A native capability acknowledging one exact, durably journaled inline operation.
/// This runtime-only capability is never reconstructed from tool input or output JSON.
pub trait ToolCompletionLease: std::fmt::Debug + Send + Sync {
    /// The private operation identity issued by the owning session journal.
    fn id(&self) -> &str;
    /// Acknowledges completion only after the operation's private effects have settled.
    fn acknowledge(&self) -> BoxFuture<'_, Result<(), BoxError>>;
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

/// What an `execute` produces: one value, a stream of preliminary snapshots whose last item is
/// the final result, or an authorization signal that parks the turn until the user signs in.
pub enum ToolOutcome {
    Value(JsonValue),
    Stream(BoxStream<'static, Result<JsonValue, ToolError>>),
    Authorization(AuthorizationSignal),
}

impl From<JsonValue> for ToolOutcome {
    fn from(value: JsonValue) -> Self {
        ToolOutcome::Value(value)
    }
}

/// Authored tool context passed as the last argument to `execute`.
pub trait ToolContext: SessionContext {
    fn channel(&self) -> crate::channel::ToolChannelInfo {
        Default::default()
    }
    fn to(
        &self,
        _channel: &dyn crate::channel::ChannelExport,
        _target: JsonValue,
    ) -> Result<Box<dyn crate::channel::ToolChannelTarget>, BoxError> {
        Err("ctx.to() is only available while a native session turn runs the tool.".into())
    }

    /// Cancelled when the work this tool is doing is cancelled.
    fn abort(&self) -> &CancelToken;
    /// Id of the current tool call, the same `callId` carried by the call's stream events.
    fn call_id(&self) -> &str;
    /// Final runtime name of the current tool, including any namespace qualification.
    fn tool_name(&self) -> &str;
    /// Native completion capability for selected inline tools; absent for ordinary execution.
    fn completion_lease(&self) -> Option<Arc<dyn ToolCompletionLease>> {
        None
    }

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

pub use crate::agent_session_model::{
    AgentSessionModelConfig, AgentSessionModelSelection, AgentSessionOptions,
};

/// Input a workflow tool passes to `agent()`.
#[derive(Clone, Debug, PartialEq)]
pub struct AgentInput {
    pub agent_id: Option<String>,
    pub message: UserContent,
    pub output_schema: Option<JsonObject>,
}

/// An additional cancellation signal for one question, independent of its workflow execution.
#[derive(Clone, Debug, Default)]
pub struct WorkflowAskOptions {
    pub signal: Option<CancelToken>,
}

/// Context supplied to a workflow tool body.
pub trait WorkflowToolContext: ToolContext {
    /// Invokes an agent by its invocation name.
    fn agent(&self, target: &str, input: AgentInput)
    -> BoxFuture<'_, Result<JsonValue, ToolError>>;
    /// Starts a local child with a model bound to its session. Continuing an `agent_id` uses
    /// the model already stored on that child. Remote agents own their model configuration.
    fn agent_with_options(
        &self,
        target: &str,
        input: AgentInput,
        options: AgentSessionOptions,
    ) -> BoxFuture<'_, Result<JsonValue, ToolError>> {
        if options.model.is_none() {
            return self.agent(target, input);
        }
        Box::pin(async {
            Err(ToolError::message(
                "This workflow context does not support session model overrides.",
            ))
        })
    }
    /// Metadata for agents callable by this workflow, including hidden agents.
    fn agents(&self) -> BTreeMap<String, WorkflowAgentMetadata>;
    /// Asks the human on the session's channel; awaiting the answer suspends the run.
    fn ask(&self, request: ToolInputRequest)
    -> BoxFuture<'_, Result<ToolInputResponse, ToolError>>;
    /// Asks with a signal for this question. Its owner orders cancellation with accepted answers.
    /// A context without individual-signal support returns unavailable without publishing input.
    fn ask_with_options(
        &self,
        request: ToolInputRequest,
        options: WorkflowAskOptions,
    ) -> BoxFuture<'_, Result<ToolInputResponse, ToolError>> {
        if options.signal.is_none() {
            return self.ask(request);
        }
        Box::pin(async { Ok(ToolInputResponse::unavailable()) })
    }
    /// Waits durably for `ms` milliseconds without holding a runtime open.
    fn sleep(&self, ms: u64) -> BoxFuture<'_, Result<(), ToolError>>;
    /// Opens a public webhook (`createWebhook` from `workflow`): a durable hook whose minted
    /// token is served at `/.well-known/workflow/v1/webhook/:token`. Each inbound request
    /// resumes the parked body with a [`WebhookRequest`] and is answered with
    /// `options.respond_with` (else `202 Accepted`).
    fn create_webhook(
        &self,
        options: WebhookOptions,
    ) -> Result<Box<dyn WorkflowWebhook>, ToolError> {
        let _ = options;
        Err(ToolError::message(
            "`createWebhook()` can only be called inside a workflow function",
        ))
    }
    /// Runs channel work inside its own durable step. The workflow body cannot send directly.
    fn step_with_context(
        &self,
        name: &str,
        input: JsonValue,
        body: WorkflowChannelStepFn,
    ) -> BoxFuture<'_, Result<JsonValue, ToolError>> {
        let _ = (name, input, body);
        Box::pin(async {
            Err(ToolError::message(
                "A contextual step requires a native workflow tool.",
            ))
        })
    }

    /// Runs `body` as a durable step (a `"use step"` function): at least once, with its result
    /// journaled so a replayed body never repeats a completed step. Capture the original
    /// `Arc<dyn WorkflowToolContext>` for credential lookup inside the step; credentials are
    /// unavailable in the replayed body. Authorization can re-enter authored code before a
    /// successful credential lookup, so protect earlier side effects with idempotency keys.
    fn step(
        &self,
        name: &str,
        input: JsonValue,
        body: WorkflowStepFn,
    ) -> BoxFuture<'_, Result<JsonValue, ToolError>> {
        let _ = (name, input, body);
        Box::pin(async {
            Err(ToolError::message(
                "A step can only be called inside a workflow function",
            ))
        })
    }
}

/// The body of one durable workflow step (see [`WorkflowToolContext::step`]).
pub type WorkflowStepFn =
    Arc<dyn Fn(JsonValue) -> BoxFuture<'static, Result<JsonValue, ToolError>> + Send + Sync>;

/// A static response a webhook answers every inbound request with (`respondWith: Response`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WebhookResponse {
    pub status: u16,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: BTreeMap<String, String>,
    #[serde(default)]
    pub body: String,
}

impl WebhookResponse {
    /// `new Response(body, { status })`.
    pub fn new(status: u16, body: impl Into<String>) -> Self {
        Self {
            status,
            headers: BTreeMap::new(),
            body: body.into(),
        }
    }
}

/// Options for [`WorkflowToolContext::create_webhook`]. Unlike `createHook`, a webhook never
/// takes an explicit token: its URL is a public capability, so the token is always minted.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WebhookOptions {
    /// Response each inbound request receives; `None` answers `202 Accepted` with no body.
    pub respond_with: Option<WebhookResponse>,
}

/// One inbound request delivered to a webhook (the `Request` the workflow SDK resumes with).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WebhookRequest {
    pub method: String,
    pub url: String,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    /// The request body as UTF-8 text (lossily decoded).
    #[serde(default)]
    pub body: String,
}

impl WebhookRequest {
    /// `request.text()`.
    pub fn text(&self) -> &str {
        &self.body
    }
    /// `request.json()`.
    pub fn json(&self) -> Result<JsonValue, ToolError> {
        serde_json::from_str(&self.body)
            .map_err(|error| ToolError::message(format!("Webhook body is not JSON: {error}")))
    }
}

/// A webhook opened by a workflow body.
pub trait WorkflowWebhook: Send + Sync {
    /// The minted hook token.
    fn token(&self) -> &str;
    /// The public URL that resumes this webhook.
    fn url(&self) -> &str;
    /// Resolves with `None` once the token is registered, or `Some(run_id)` when another active
    /// run owns it (`getConflict()`).
    fn get_conflict(&self) -> BoxFuture<'_, Result<Option<String>, ToolError>>;
    /// The next inbound request, in delivery order (`await webhook`).
    fn next(&self) -> BoxFuture<'_, Result<WebhookRequest, ToolError>>;
    /// Releases the token (`using` / `[Symbol.dispose]()`).
    fn dispose(&self);
}

pub type ToolExecuteFn = Arc<
    dyn Fn(JsonValue, Arc<dyn ToolContext>) -> BoxFuture<'static, Result<ToolOutcome, ToolError>>
        + Send
        + Sync,
>;
/// A durable `execute` callback: eve's transform hoists a dynamic tool's `execute` closure body
/// into a module-level function and stamps it with the JSON-serializable values its body
/// referenced (`internal/workflow-bundle/dynamic-tool-transform.ts`); adam has no equivalent
/// bundler AST pass, so an authored dynamic tool instead supplies that snapshot itself as
/// `closure` and an `execute` that only reads it (never captures anything else), which is
/// exactly what the hoisted function would have received. See [`ToolDefinition::new_durable`].
pub type DurableToolExecuteFn = Arc<
    dyn Fn(
            JsonObject,
            JsonValue,
            Arc<dyn ToolContext>,
        ) -> BoxFuture<'static, Result<ToolOutcome, ToolError>>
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

/// Session facts that can hide a selected tool without changing source composition
/// (`tools/behavior.ts`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ToolAvailabilityCondition {
    DelegatedTaskChild,
    RequiresRequestInput,
    RootSession,
}

/// Maximum time a selected inline tool may hold cancellation for completion.
pub const MAX_TOOL_COMPLETION_ON_ABORT_MS: u32 = 60_000;

/// Native behavior declared by a selected compiled tool.
///
/// Serialization is manual because eve writes the dispatch variant as `{action, kind}` while
/// every other variant leads with `kind`; the artifact must stay byte-identical.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum CompiledToolHandling {
    /// An inline executor whose completion must be observed after cancellation.
    Inline {
        #[serde(rename = "completionOnAbortMs")]
        completion_on_abort_ms: u32,
    },
    Dispatch {
        action: DispatchAction,
    },
    ProviderTool {
        provider: WebSearchProvider,
    },
    RequestInput {
        request: RequestInputKind,
    },
    WorkflowTool {
        #[serde(rename = "workflowId")]
        workflow_id: String,
    },
}

impl Serialize for CompiledToolHandling {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut map = serializer.serialize_map(Some(2))?;
        match self {
            Self::Inline {
                completion_on_abort_ms,
            } => {
                map.serialize_entry("kind", "inline")?;
                map.serialize_entry("completionOnAbortMs", completion_on_abort_ms)?;
            }
            Self::Dispatch { action } => {
                map.serialize_entry("action", action)?;
                map.serialize_entry("kind", "dispatch")?;
            }
            Self::ProviderTool { provider } => {
                map.serialize_entry("kind", "provider-tool")?;
                map.serialize_entry("provider", provider)?;
            }
            Self::RequestInput { request } => {
                map.serialize_entry("kind", "request-input")?;
                map.serialize_entry("request", request)?;
            }
            Self::WorkflowTool { workflow_id } => {
                map.serialize_entry("kind", "workflow-tool")?;
                map.serialize_entry("workflowId", workflow_id)?;
            }
        }
        map.end()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum DispatchAction {
    SelfAgent,
    TaskCancel,
    TaskWait,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RequestInputKind {
    Question,
}

/// Closed, serializable execution shape carried by one selected compiled tool.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ToolExecutionShape {
    pub lifetime: ToolLifetime,
    pub suspend: ToolSuspend,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ToolLifetime {
    Step,
    Task,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ToolSuspend {
    None,
    Workflow,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ToolPresentation {
    LoadSkill,
}

/// Closed, serializable behavior carried by one selected compiled tool (`CompiledToolBehavior`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompiledToolBehavior {
    pub availability: Vec<ToolAvailabilityCondition>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handling: Option<CompiledToolHandling>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub presentation: Option<ToolPresentation>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shape: Option<ToolExecutionShape>,
}

/// Limits for the generated-program workflow factory (`tools/workflow-program-input.ts`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowProgramOptions {
    pub max_subagents: u32,
}

/// How a tool executes.
#[derive(Clone)]
pub enum ToolExecution {
    /// Runs inline inside the harness step.
    Inline(ToolExecuteFn),
    /// Runs as a blocking durable workflow; the turn waits for its result. `workflow_id` is the
    /// stable durable workflow identity (`workflow//<crate>/<slot>//execute`).
    Workflow {
        workflow_id: String,
        execute: WorkflowToolExecuteFn,
    },
    /// Runs as a background durable task; the model receives a [`TaskReceipt`] immediately.
    Background {
        workflow_id: String,
        execute: WorkflowToolExecuteFn,
    },
    /// A framework-native tool with no executor: the harness handles it through
    /// [`CompiledToolBehavior::handling`] (`ask_question`, `task_cancel`).
    Native,
    /// A dispatch-handled background tool that still carries an inline executor (`agent`).
    BackgroundInline(ToolExecuteFn),
}

impl ToolExecution {
    pub fn is_workflow(&self) -> bool {
        matches!(
            self,
            ToolExecution::Workflow { .. } | ToolExecution::Background { .. }
        )
    }
    pub fn is_background(&self) -> bool {
        matches!(
            self,
            ToolExecution::Background { .. } | ToolExecution::BackgroundInline(_)
        )
    }
    pub fn has_execute(&self) -> bool {
        !matches!(self, ToolExecution::Native)
    }
    pub fn workflow_id(&self) -> Option<&str> {
        match self {
            ToolExecution::Workflow { workflow_id, .. }
            | ToolExecution::Background { workflow_id, .. } => Some(workflow_id),
            _ => None,
        }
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
    /// Projects an agent policy onto the resource inside a framework wrapper.
    pub approval_target: Option<crate::approval::ApprovalTarget>,
    /// Derives the input-scoped key recorded when this tool is approved.
    pub approval_key: Option<ApprovalKeyFn>,
    pub execution: ToolExecution,
    /// Projection controlling what the model sees as the tool result.
    pub to_model_output: Option<ToModelOutputFn>,
    /// Framework-attached native behavior (`attachToolBehavior`); `None` for authored tools.
    pub behavior: Option<CompiledToolBehavior>,
    /// Generated-program limits read from a workflow-program tool.
    pub workflow_program: Option<WorkflowProgramOptions>,
    pub definition_key: DefinitionKey,
    /// Durable callback bindings stamped by a dynamic tool resolver
    /// (`stampDurableDynamicToolCallbacks`); `None` for static tools.
    pub durable_callbacks: Option<LiveDurableDynamicToolCallbacks>,
}

impl ToolDefinition {
    /// Builds a tool from a plain `execute` closure.
    ///
    /// This is eve's zero-free-variable fast path (`dynamic-tool-transform.ts`'s
    /// `isReference`/no-captured-identifiers branch): a callback that reads nothing but its own
    /// arguments is hoisted and stamped with an empty closure with no further authoring effort,
    /// so `new` stamps `durable_callbacks.execute` the same way — an authored dynamic tool
    /// built with this constructor is a valid resolver return, not just a static tool. A dynamic
    /// tool whose `execute` needs to carry state across replay should use
    /// [`ToolDefinition::new_durable`] instead and supply that state as `closure`.
    pub fn new(
        description: impl Into<String>,
        input_schema: JsonObject,
        execute: ToolExecuteFn,
    ) -> Self {
        let description = description.into();
        let stamped_execute: DurableToolExecuteFn = {
            let execute = execute.clone();
            Arc::new(move |_closure: JsonObject, input, ctx| execute(input, ctx))
        };
        Self {
            definition_key: DefinitionKey::tool(&description),
            description,
            input_schema,
            output_schema: None,
            available_in_subagents: None,
            label: None,
            approval: None,
            approval_target: None,
            approval_key: None,
            execution: ToolExecution::Inline(execute),
            to_model_output: None,
            behavior: None,
            workflow_program: None,
            durable_callbacks: Some(LiveDurableDynamicToolCallbacks {
                execute: Some(StampedDurableDynamicCallback::new(
                    stamped_execute,
                    JsonObject::new(),
                )),
                input_schema: None,
                output_schema: None,
                label: None,
                approval_key: None,
                approval_request: None,
                approval_response: None,
                to_model_output: None,
            }),
        }
    }

    /// Builds a tool returned from a dynamic resolver whose `execute` callback must survive
    /// replay (`stampDurableDynamicToolCallbacks` requires every dynamic tool's `execute` to
    /// carry a durable descriptor — see `adam_runtime::lifecycles::dynamic_tool_lifecycle`).
    ///
    /// `closure` is the JSON snapshot of whatever state `execute` needs (eve's bundler transform
    /// derives this automatically from the closure's free variables; adam has no such AST pass,
    /// so the author supplies it explicitly), and `execute` is re-invoked with that same
    /// snapshot on every resolve, so it must not capture anything beyond it — this is what makes
    /// the callback reconstructible without the original closure's environment.
    pub fn new_durable(
        description: impl Into<String>,
        input_schema: JsonObject,
        closure: JsonObject,
        execute: DurableToolExecuteFn,
    ) -> Self {
        let description = description.into();
        let stamped = StampedDurableDynamicCallback::new(execute.clone(), closure.clone());
        let inline_execute: ToolExecuteFn = {
            let execute = execute.clone();
            let closure = closure.clone();
            Arc::new(move |input, ctx| execute(closure.clone(), input, ctx))
        };
        Self {
            definition_key: DefinitionKey::tool(&description),
            description,
            input_schema,
            output_schema: None,
            available_in_subagents: None,
            label: None,
            approval: None,
            approval_target: None,
            approval_key: None,
            execution: ToolExecution::Inline(inline_execute),
            to_model_output: None,
            behavior: None,
            workflow_program: None,
            durable_callbacks: Some(LiveDurableDynamicToolCallbacks {
                execute: Some(stamped),
                input_schema: None,
                output_schema: None,
                label: None,
                approval_key: None,
                approval_request: None,
                approval_response: None,
                to_model_output: None,
            }),
        }
    }

    pub fn has_execute(&self) -> bool {
        self.execution.has_execute()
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

/// Marker discriminator for `disable_tool`.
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn inline_completion_uses_a_required_closed_handling_contract() {
        let handling = CompiledToolHandling::Inline {
            completion_on_abort_ms: 60000,
        };
        let value = json!({"kind":"inline","completionOnAbortMs":60000});
        assert_eq!(serde_json::to_value(&handling).unwrap(), value);
        assert_eq!(
            serde_json::from_value::<CompiledToolHandling>(value).unwrap(),
            handling
        );
        for invalid in [
            json!({"kind":"inline"}),
            json!({"kind":"inline","completionOnAbortMs":100,"extra":true}),
            json!({"kind":"future-inline","completionOnAbortMs":100}),
        ] {
            assert!(serde_json::from_value::<CompiledToolHandling>(invalid).is_err());
        }
    }

    #[test]
    fn reference_file_builder_retains_file_wire_and_inline_source_compatibility() {
        let part = ToolModelOutputPart::reference_file(
            json!({"anthropic":"file-123"}),
            "text/plain",
            Some("report.txt".into()),
        );
        let expected = json!({"type":"file","data":{"type":"reference","reference":{"anthropic":"file-123"}},"mediaType":"text/plain","filename":"report.txt"});
        assert_eq!(serde_json::to_value(&part).unwrap(), expected);
        assert_eq!(
            serde_json::from_value::<ToolModelOutputPart>(expected).unwrap(),
            part
        );
        let inline = ToolModelOutputPart::File {
            data: Base64FileData {
                kind: DataTag,
                data: "aGVsbG8=".into(),
            },
            media_type: "text/plain".into(),
            filename: None,
        };
        let old = json!({"type":"file","data":{"type":"data","data":"aGVsbG8="},"mediaType":"text/plain"});
        assert_eq!(serde_json::to_value(&inline).unwrap(), old);
        assert_eq!(
            serde_json::from_value::<ToolModelOutputPart>(old).unwrap(),
            inline
        );
    }

    /// `ToolDefinition::new` stamps `durable_callbacks.execute` with an empty closure by
    /// default — eve's zero-free-variable fast path (`dynamic-tool-transform.ts`) hoists and
    /// stamps a callback that references nothing captured with no authoring effort, so an
    /// authored dynamic tool built with the plain constructor is a valid resolver return, not
    /// just a static tool (`adam_runtime::lifecycles::dynamic_tool_lifecycle` accepts it).
    #[test]
    fn new_stamps_an_empty_closure_execute_descriptor_by_default() {
        let tool = ToolDefinition::new(
            "desc",
            JsonObject::new(),
            Arc::new(|_input, _ctx| Box::pin(async { Ok(ToolOutcome::Value(JsonValue::Null)) })),
        );
        let stamped = tool
            .durable_callbacks
            .as_ref()
            .and_then(|callbacks| callbacks.execute.as_ref())
            .expect("new stamps an execute descriptor");
        assert_eq!(stamped.closure, JsonObject::new());
    }

    /// `ToolDefinition::new_durable` is the authoring surface a dynamic resolver should use
    /// instead: it stamps `durable_callbacks.execute` with the supplied closure snapshot, so the
    /// descriptor survives being cleared and re-registered on every resolve.
    #[test]
    fn new_durable_stamps_the_execute_descriptor_with_the_given_closure() {
        let mut closure = JsonObject::new();
        closure.insert("city".into(), JsonValue::String("Paris".into()));
        let execute: DurableToolExecuteFn = Arc::new(|closure, _input, _ctx| {
            Box::pin(async move { Ok(ToolOutcome::Value(JsonValue::Object(closure))) })
        });
        let tool = ToolDefinition::new_durable("desc", JsonObject::new(), closure.clone(), execute);

        let stamped = tool
            .durable_callbacks
            .as_ref()
            .and_then(|callbacks| callbacks.execute.as_ref())
            .expect("execute callback is stamped");
        assert_eq!(stamped.closure, closure);
        // The live callback is also wired as the tool's ordinary inline executor.
        assert!(tool.has_execute());
    }
}

/// Narrow context for a channel-capable workflow step. No sandbox, credentials or workflow control.
pub trait WorkflowChannelStepContext: Send + Sync {
    fn session(&self) -> &crate::context::SessionInfo;
    fn call_id(&self) -> &str;
    fn tool_name(&self) -> &str;
    fn abort(&self) -> &CancelToken;
    fn channel(&self) -> crate::channel::ToolChannelInfo;
    fn to(
        &self,
        channel: &dyn crate::channel::ChannelExport,
        target: JsonValue,
    ) -> Result<Box<dyn crate::channel::ToolChannelTarget>, BoxError>;
}

pub type WorkflowChannelStepFn = Arc<
    dyn Fn(
            JsonValue,
            Arc<dyn WorkflowChannelStepContext>,
        ) -> BoxFuture<'static, Result<JsonValue, ToolError>>
        + Send
        + Sync,
>;
