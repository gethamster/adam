//! One model call with inline tool execution: adam's replacement for the AI SDK `ToolLoopAgent`
//! driven with `stopWhen: isStepCount(1)`.
//!
//! [`run_model_step`] streams the model, validates tool calls, runs approval gates, executes
//! approved tools in parallel while the model keeps streaming, resumes approved calls from a
//! tail approval response, and projects everything into a [`HarnessStepResult`].
//! New workflow and deferred calls wait for a completed answer before registration or approval.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use adam_context::{current_context, scoped};
use adam_definitions::approval::ApprovalStatus;
use adam_definitions::context::CancelToken;
use adam_definitions::tool::ToolError;
use adam_definitions::{BoxFuture, BoxStream};
use adam_model::{
    FinishReason, ModelRequest, ModelStreamPart, ModelUsage, SharedModel, SystemMessage, ToolSpec,
};
use adam_protocol::{
    AssistantContentPart, AssistantMessageContent, JsonObject, JsonValue, ModelMessage,
    ToolContentPart, ToolResultOutput,
};
use futures::StreamExt;
use indexmap::IndexMap;
use tokio::sync::mpsc;

use crate::error::{HarnessError, HarnessResult};
use crate::execute_tool::ToolExecuteOptions;
use crate::step_hooks::{
    HarnessStepResult, StepContentPart, StepToolCall, StepToolError, StepToolResult,
};

// Frozen provider-output inactivity interval; local inline execution is excluded.
const MODEL_OUTPUT_TIMEOUT: Duration = Duration::from_millis(600_000);

/// The normalized outcome of one wrapped tool execution.
pub enum NormalizedToolOutcome {
    Value(JsonValue),
    /// Preliminary snapshots; the last item is the final result.
    Stream(BoxStream<'static, Result<JsonValue, ToolError>>),
}

pub type WrappedExecuteFn = Arc<
    dyn Fn(
            JsonValue,
            ToolExecuteOptions,
        ) -> BoxFuture<'static, Result<NormalizedToolOutcome, ToolError>>
        + Send
        + Sync,
>;
/// Captures the exact native workflow descriptor selected for this model call.
pub type PrepareWorkflowCallFn = Arc<
    dyn Fn(&StepToolCall) -> HarnessResult<crate::workflow_admission::WorkflowCallDraft>
        + Send
        + Sync,
>;
pub type OnInputAvailableFn = Arc<dyn Fn(&str, &JsonValue) -> HarnessResult<()> + Send + Sync>;
pub type ToModelOutputFn = Arc<
    dyn Fn(JsonValue, Option<String>) -> BoxFuture<'static, HarnessResult<ToolResultOutput>>
        + Send
        + Sync,
>;
pub type ToolApprovalFn = Arc<
    dyn Fn(
            JsonValue,
            String,
            Option<CancelToken>,
        ) -> BoxFuture<'static, HarnessResult<Option<ApprovalStatus>>>
        + Send
        + Sync,
>;

struct PendingToolAdmission {
    tool: ModelTool,
    call: StepToolCall,
    execute_input: JsonValue,
}

/// One tool as the model call sees it.
#[derive(Clone)]
pub struct ModelTool {
    pub spec: ToolSpec,
    pub execute: Option<WrappedExecuteFn>,
    /// Trusted inline completion deadline after abort; absent for ordinary tools.
    pub completion_on_abort_ms: Option<u32>,
    /// Compiled background dispatch metadata, never an admission or caller capability.
    #[doc(hidden)]
    pub background_task: Option<crate::execute_tool::PreparedRuntimeWorkflowTask>,
    /// Compiled blocking workflow metadata; the actual native gate owns its clearance.
    #[doc(hidden)]
    pub blocking_workflow: Option<crate::execute_tool::PreparedRuntimeWorkflowTask>,
    pub on_input_available: Option<OnInputAvailableFn>,
    /// Workflow admission waits for a completed provider answer, including its approval gate.
    pub requires_completed_answer: bool,
    pub prepare_workflow_call: Option<PrepareWorkflowCallFn>,
    pub to_model_output: Option<ToModelOutputFn>,
    pub approval: Option<ToolApprovalFn>,
    pub output_schema: Option<JsonObject>,
}

impl ModelTool {
    pub fn client_side(
        name: impl Into<String>,
        description: Option<String>,
        input_schema: JsonObject,
    ) -> Self {
        ModelTool {
            spec: ToolSpec::function(name, description, input_schema),
            execute: None,
            completion_on_abort_ms: None,
            background_task: None,
            blocking_workflow: None,
            on_input_available: None,
            requires_completed_answer: false,
            prepare_workflow_call: None,
            to_model_output: None,
            approval: None,
            output_schema: None,
        }
    }
    pub fn provider(spec: ToolSpec) -> Self {
        ModelTool {
            spec,
            execute: None,
            completion_on_abort_ms: None,
            background_task: None,
            blocking_workflow: None,
            on_input_available: None,
            requires_completed_answer: false,
            prepare_workflow_call: None,
            to_model_output: None,
            approval: None,
            output_schema: None,
        }
    }
    pub fn with_output_schema(mut self, schema: Option<JsonObject>) -> Self {
        self.output_schema = schema;
        self
    }
    pub fn name(&self) -> &str {
        self.spec.name()
    }
    pub fn is_provider(&self) -> bool {
        matches!(self.spec, ToolSpec::Provider { .. })
    }
}

impl std::fmt::Debug for ModelTool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ModelTool")
            .field("name", &self.name())
            .field("has_execute", &self.execute.is_some())
            .finish()
    }
}

/// Ordered tool set; the last tool receives the cache breakpoint.
pub type ModelToolSet = IndexMap<String, ModelTool>;

#[doc(hidden)]
pub use crate::attempt_usage::AttemptUsage;

/// The stream the harness consumes for one step (the AI SDK `fullStream` subset).
#[derive(Debug)]
pub enum HarnessStreamPart {
    /// Provider-owned observation or replay content; it does not settle token usage.
    Custom {
        kind: String,
        provider_metadata: Option<JsonObject>,
    },
    ReasoningDelta {
        text: String,
    },
    TextDelta {
        text: String,
    },
    ToolInputStart {
        id: String,
        tool_name: String,
        provider_executed: bool,
    },
    ToolInputDelta {
        id: String,
        delta: String,
    },
    ToolInputEnd {
        id: String,
    },
    ToolCall(StepToolCall),
    /// Observational child effect; it does not add a model-visible call or tool result.
    NestedToolAction {
        parent_call_id: String,
        action: adam_context::nested_actions::NestedToolAction,
    },
    ToolResult(StepToolResult),
    ToolError(StepToolError),
    FinishStep {
        finish_reason: FinishReason,
    },
    Error(HarnessError),
    Abort {
        reason: Option<String>,
    },
}

/// Everything one model call needs beyond its messages.
#[derive(Clone)]
pub struct ModelCallSettings {
    pub model: SharedModel,
    /// Native attempt accounting; no request content or public metadata can create it.
    #[doc(hidden)]
    pub usage_observation: Option<AttemptUsage>,
    /// Session-owned capability captured before callbacks can reset temporary context.
    pub inline_completion_journal:
        Option<Arc<dyn crate::inline_completion::InlineCompletionJournal>>,
    pub instructions: Vec<SystemMessage>,
    pub tools: ModelToolSet,
    /// Exact private executors for approved call IDs; never advertised to the next model.
    pub approval_resume_tools: ModelToolSet,
    /// Framework-owned isolated caller scopes for approved calls; never model-visible.
    pub approval_resume_contexts: HashMap<String, adam_context::SharedContext>,
    pub headers: std::collections::BTreeMap<String, String>,
    pub reasoning: Option<adam_definitions::agent::Reasoning>,
    pub provider_options: Option<JsonObject>,
    pub max_output_tokens: Option<u64>,
    pub abort: CancelToken,
    /// Approval statuses resolved by the call-level approval policy (`toolApproval`).
    pub approvals_enabled: bool,
}

/// A running model step: consume `stream` to completion, then take `result`.
pub struct ModelStepRun {
    pub stream: BoxStream<'static, HarnessStreamPart>,
    result: tokio::sync::oneshot::Receiver<HarnessResult<HarnessStepResult>>,
}

/// The deferred step result of a [`ModelStepRun`] once its stream is split off.
pub struct ModelStepOutcome {
    result: tokio::sync::oneshot::Receiver<HarnessResult<HarnessStepResult>>,
}

impl ModelStepOutcome {
    /// The step result once the stream has been consumed to completion. Never resolves when the
    /// stream ended early, so surface stream errors first.
    pub async fn wait(self) -> HarnessResult<HarnessStepResult> {
        ModelStepRun::receive(self.result).await
    }
}

impl ModelStepRun {
    /// Splits the run into its stream and the deferred result.
    pub fn into_parts(self) -> (BoxStream<'static, HarnessStreamPart>, ModelStepOutcome) {
        (
            self.stream,
            ModelStepOutcome {
                result: self.result,
            },
        )
    }

    /// The step result once the stream has been consumed to completion. Never resolves when the
    /// stream ended early, so surface stream errors first.
    pub async fn result(self) -> HarnessResult<HarnessStepResult> {
        Self::receive(self.result).await
    }

    async fn receive(
        result: tokio::sync::oneshot::Receiver<HarnessResult<HarnessStepResult>>,
    ) -> HarnessResult<HarnessStepResult> {
        match result.await {
            Ok(result) => result,
            Err(_) => Err(HarnessError::Shape(crate::error::ErrorShape {
                name: Some("AI_NoOutputGeneratedError".into()),
                message: "No output generated. The model stream ended before a finish part.".into(),
                ..Default::default()
            })),
        }
    }
}

enum Executed {
    Result(StepToolResult),
    Error(StepToolError),
    Boundary {
        result: StepToolError,
        error: HarnessError,
    },
}

fn executed_boundary_error(results: &[Executed]) -> Option<&HarnessError> {
    results.iter().find_map(|item| match item {
        Executed::Boundary { error, .. } => Some(error),
        _ => None,
    })
}

#[derive(Clone)]
pub(crate) struct ResumedCall {
    pub(crate) sign_ins: Vec<crate::authorization::AuthorizationResult>,
    pub(crate) tool_call_id: String,
    pub(crate) tool_name: String,
    pub(crate) input: JsonValue,
}

fn failed_approved_resume(
    resume: &ResumedCall,
    message: String,
    applied: Option<&crate::applied_session::AppliedSession>,
    parts: &mpsc::UnboundedSender<HarnessStreamPart>,
    emit_result: bool,
) -> Executed {
    let error = StepToolError {
        tool_call_id: resume.tool_call_id.clone(),
        tool_name: resume.tool_name.clone(),
        input: resume.input.clone(),
        error: message,
        provider_executed: false,
    };
    if let Some(applied) = applied {
        applied.started(&error.tool_call_id, &error.tool_name, &error.input);
        applied.completed(
            &error.tool_call_id,
            Ok(ToolResultOutput::ErrorText {
                value: error.error.clone(),
            }),
        );
    }
    if emit_result {
        let _ = parts.send(HarnessStreamPart::ToolError(error.clone()));
    }
    Executed::Error(error)
}

/// Finds approved calls in a tail approval response that still lack a result.
pub(crate) fn find_approval_resumes(messages: &[ModelMessage]) -> Vec<ResumedCall> {
    let Some(ModelMessage::Tool { content, .. }) = messages.last() else {
        return Vec::new();
    };
    let approvals: Vec<(&str, bool)> = content
        .iter()
        .filter_map(|part| match part {
            ToolContentPart::ToolApprovalResponse {
                approval_id,
                approved,
                ..
            } => Some((approval_id.as_str(), *approved)),
            _ => None,
        })
        .collect();
    if approvals.is_empty() {
        return Vec::new();
    }
    let answered = crate::tool_loop::extract_tool_result_call_ids(messages);
    // The approval requests live on the most recent assistant message carrying them.
    let mut approval_to_call: HashMap<&str, &str> = HashMap::new();
    let mut calls: HashMap<&str, (&str, &JsonValue)> = HashMap::new();
    for message in messages.iter().rev() {
        let ModelMessage::Assistant {
            content: AssistantMessageContent::Parts(parts),
            ..
        } = message
        else {
            continue;
        };
        let mut found = false;
        for part in parts {
            match part {
                AssistantContentPart::ToolApprovalRequest {
                    approval_id,
                    tool_call_id,
                    ..
                } => {
                    approval_to_call.insert(approval_id, tool_call_id);
                    found = true;
                }
                AssistantContentPart::ToolCall {
                    tool_call_id,
                    tool_name,
                    input,
                    ..
                } => {
                    calls.insert(tool_call_id, (tool_name, input));
                }
                _ => {}
            }
        }
        if found {
            break;
        }
    }
    approvals
        .into_iter()
        .filter(|(_, approved)| *approved)
        .filter_map(|(approval_id, _)| {
            let call_id = approval_to_call.get(approval_id)?;
            if answered.contains(*call_id) {
                return None;
            }
            let (tool_name, input) = calls.get(call_id)?;
            Some(ResumedCall {
                sign_ins: Vec::new(),
                tool_call_id: (*call_id).to_string(),
                tool_name: (*tool_name).to_string(),
                input: (*input).clone(),
            })
        })
        .collect()
}

fn approval_id_for(tool_call_id: &str) -> String {
    format!("approval_{tool_call_id}")
}

/// Runs one model call with inline tool execution.
pub fn run_model_step(settings: ModelCallSettings, messages: Vec<ModelMessage>) -> ModelStepRun {
    run_driver(
        settings,
        messages,
        DriverMode::Model,
        Vec::new(),
        crate::authorization::current_completion_report(),
    )
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DriverMode {
    Model,
    AcceptedWork,
}

pub(crate) fn run_accepted_work(
    settings: ModelCallSettings,
    messages: Vec<ModelMessage>,
) -> ModelStepRun {
    run_driver(
        settings,
        messages,
        DriverMode::AcceptedWork,
        Vec::new(),
        crate::authorization::current_completion_report(),
    )
}

pub(crate) fn run_prepared_work(
    settings: ModelCallSettings,
    messages: Vec<ModelMessage>,
    calls: Vec<ResumedCall>,
    accepted_work_only: bool,
    report: Option<Arc<crate::authorization::CompletionReport>>,
) -> ModelStepRun {
    if calls.is_empty() && report.is_none() {
        return if accepted_work_only {
            run_accepted_work(settings, messages)
        } else {
            run_model_step(settings, messages)
        };
    }
    let mode = if accepted_work_only {
        DriverMode::AcceptedWork
    } else {
        DriverMode::Model
    };
    run_driver(settings, messages, mode, calls, report)
}

fn run_driver(
    settings: ModelCallSettings,
    messages: Vec<ModelMessage>,
    mode: DriverMode,
    signin_calls: Vec<ResumedCall>,
    report: Option<Arc<crate::authorization::CompletionReport>>,
) -> ModelStepRun {
    let (result_tx, result_rx) = tokio::sync::oneshot::channel();
    let (part_tx, part_rx) = mpsc::unbounded_channel::<HarnessStreamPart>();
    let ambient = current_context();
    // Task-local values do not cross spawn: retain this invocation's handles as explicit data.
    let provider_call_ids = crate::provider_call_ids::ProviderCallIds::captured();
    let native_reference_sink = crate::usage_handoff::current_session_delivery_sink();
    let finished = CancelToken::new();
    let driver_finished = finished.clone();
    let driver = async move {
        let _finish = FinishStream(driver_finished);
        let outcome = drive(
            settings,
            messages,
            part_tx,
            mode,
            signin_calls,
            report,
            provider_call_ids,
            native_reference_sink,
        )
        .await;
        let _ = result_tx.send(outcome);
    };
    match ambient {
        Some(ctx) => {
            tokio::spawn(scoped(ctx, driver));
        }
        None => {
            tokio::spawn(driver);
        }
    }
    let stream = futures::stream::unfold((part_rx, finished), |(mut rx, finished)| async move {
        if finished.is_cancelled() {
            rx.close();
        }
        let part = tokio::select! {
            biased;
            part = rx.recv() => part,
            () = finished.cancelled() => { rx.close(); rx.recv().await },
        };
        part.map(|part| (part, (rx, finished)))
    })
    .boxed();
    ModelStepRun {
        stream,
        result: result_rx,
    }
}

struct FinishStream(CancelToken);
impl Drop for FinishStream {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

fn completion_boundary(message: &'static str) -> HarnessError {
    HarnessError::boundary_hook(HarnessError::message(message))
}

fn executed_call_id(executed: &Executed) -> &str {
    match executed {
        Executed::Result(result) => &result.tool_call_id,
        Executed::Error(result) | Executed::Boundary { result, .. } => &result.tool_call_id,
    }
}

// Cancellation only waits for tools that explicitly require completion. The independent
// stream-finished signal lets ordinary detached senders remain uncooperative without blocking it.
async fn abort_tools(
    selected: &HashMap<String, u32>,
    done: &mut mpsc::UnboundedReceiver<Executed>,
    completed: &mut Vec<Executed>,
    parts: &mpsc::UnboundedSender<HarnessStreamPart>,
) -> HarnessError {
    let now = tokio::time::Instant::now();
    let mut pending: HashMap<String, tokio::time::Instant> = selected
        .iter()
        .map(|(id, ms)| {
            (
                id.clone(),
                now + std::time::Duration::from_millis(u64::from(*ms)),
            )
        })
        .collect();
    let mut failure = None;
    while let Some(deadline) = pending.values().min().copied() {
        let result = tokio::select! {
            biased;
            () = tokio::time::sleep_until(deadline) => {
                failure = Some(completion_boundary("Inline tool cleanup did not finish after cancellation."));
                break;
            }
            result = done.recv() => result,
        };
        let Some(result) = result else {
            failure = Some(completion_boundary(
                "Inline tool completion could not be confirmed.",
            ));
            break;
        };
        pending.remove(executed_call_id(&result));
        completed.push(result);
    }
    let error = failure
        .or_else(|| executed_boundary_error(completed).cloned())
        .unwrap_or_else(|| HarnessError::from(adam_model::ModelError::Aborted));
    if error.is_boundary_hook()
        || crate::session_stream_write_error::find_session_stream_write_error(&error).is_some()
    {
        let _ = parts.send(HarnessStreamPart::Error(error.clone()));
    } else {
        let _ = parts.send(HarnessStreamPart::Abort { reason: None });
    }
    error
}

async fn abort_resumed_tools(
    selected: &HashMap<String, u32>,
    done: &mut mpsc::UnboundedReceiver<Executed>,
    completed: &mut Vec<Executed>,
    parts: &mpsc::UnboundedSender<HarnessStreamPart>,
    report: Option<&Arc<crate::authorization::CompletionReport>>,
) -> HarnessError {
    if let Err(error) = crate::authorization::check_completion_report(report) {
        let _ = parts.send(HarnessStreamPart::Error(error.clone()));
        return error;
    }
    let aborted = abort_tools(selected, done, completed, parts).await;
    match crate::authorization::check_completion_report(report) {
        Err(error) => {
            let _ = parts.send(HarnessStreamPart::Error(error.clone()));
            error
        }
        Ok(()) => aborted,
    }
}

/// `logToolExecutionError`: logs a failed tool execution with its full source chain (the model
/// later sees only the message) and returns that message.
fn log_tool_execution_error(tool_name: &str, tool_call_id: &str, error: &ToolError) -> String {
    let message = error.to_string();
    tracing::error!(
        tool_name,
        tool_call_id,
        error.message = %message,
        error.detail = %format_error_detail(error),
        error.error_id = %crate::error::create_error_id(),
        "tool execution failed"
    );
    message
}

// Only a native Rust boundary marker can stop model admission. Tool/provider text and JSON
// remain ordinary tool output, and a wrapper's private details must not become the failure.
fn trusted_tool_boundary(error: &ToolError) -> Option<HarnessError> {
    let ToolError::Other(error) = error else {
        return None;
    };
    if let Some(writer) =
        crate::session_stream_write_error::find_session_stream_write_error(error.as_ref())
    {
        return Some(HarnessError::SessionStreamWrite(writer));
    }
    let boundary = crate::error::find_boundary_hook(error.as_ref())?;
    Some(HarnessError::boundary_hook(HarnessError::message(
        boundary.to_string(),
    )))
}

fn failed_tool_execution(task: &ToolTask, error: ToolError) -> Executed {
    let boundary = trusted_tool_boundary(&error);
    let result = StepToolError {
        error: match &boundary {
            Some(error) => error.to_string(),
            None => log_tool_execution_error(&task.tool_name, &task.tool_call_id, &error),
        },
        tool_call_id: task.tool_call_id.clone(),
        tool_name: task.tool_name.clone(),
        input: task.input.clone(),
        provider_executed: false,
    };
    match boundary {
        Some(error) => Executed::Boundary { result, error },
        None => Executed::Error(result),
    }
}

/// The error with its `source()` chain, eve's `formatError` `detail`.
fn format_error_detail(error: &(dyn std::error::Error + 'static)) -> String {
    let mut detail = format!("{error:?}");
    let mut source = error.source();
    while let Some(cause) = source {
        detail.push_str(&format!("\n[cause]: {cause}"));
        source = cause.source();
    }
    detail
}

/// The agent's `onError`: a provider stream error keeps its raw dump unless it is a recognized
/// configuration failure (gateway auth, missing key), whose one-line summary the terminal
/// failure path already logs.
fn log_stream_error(error: &HarnessError) {
    if crate::semantic_errors::summarize_known_error(error)
        .is_some_and(|summary| summary.has_tag(crate::semantic_errors::SemanticErrorTag::Config))
    {
        return;
    }
    tracing::error!(
        error.message = %error,
        error.detail = %format!("{error:?}"),
        error.error_id = %crate::error::create_error_id(),
        "tool-loop stream error"
    );
}

async fn check_inline_admission(
    settings: &ModelCallSettings,
    parts: &mpsc::UnboundedSender<HarnessStreamPart>,
) -> HarnessResult<()> {
    let result = if let Some(journal) = &settings.inline_completion_journal {
        journal.check_admission().await
    } else if settings
        .tools
        .values()
        .any(|tool| tool.completion_on_abort_ms.is_some())
    {
        Err(crate::inline_completion::unavailable())
    } else {
        Ok(())
    };
    if let Err(error) = &result {
        let _ = parts.send(HarnessStreamPart::Error(error.clone()));
    }
    result
}

struct ToolTask {
    tool_call_id: String,
    tool_name: String,
    input: JsonValue,
    execute: WrappedExecuteFn,
    completion_on_abort_ms: Option<u32>,
    journal: Option<Arc<dyn crate::inline_completion::InlineCompletionJournal>>,
    project: Option<ToModelOutputFn>,
    applied: Option<crate::applied_session::AppliedSession>,
    context: Option<adam_context::SharedContext>,
    defer_result_event: bool,
    native_call: Option<crate::native_call_publication::NativeCallHandle>,
}

fn spawn_tool(
    task: ToolTask,
    mut options: ToolExecuteOptions,
    part_tx: mpsc::UnboundedSender<HarnessStreamPart>,
    done_tx: mpsc::UnboundedSender<Executed>,
) {
    let parent_context = current_context();
    let ambient = task.context.clone().or_else(|| parent_context.clone());
    if let Some(applied) = &task.applied {
        applied.started(&task.tool_call_id, &task.tool_name, &task.input);
    }
    let approval_owner = task
        .context
        .as_ref()
        .and_then(|context| {
            use adam_context::ContextReaderExt;
            context
                .lock()
                .get(&adam_context::approved_call::APPROVED_CALL_BINDING_KEY)
                .cloned()
        })
        .map(|binding| binding.start(options.abort.clone()));
    let native_abort = options.abort.clone();
    let fut = async move {
        let _approval_owner = approval_owner;
        let ToolTask {
            tool_call_id,
            tool_name,
            input,
            execute,
            ..
        } = &task;
        let lease = if task.completion_on_abort_ms.is_some() {
            match &task.journal {
                Some(journal) => {
                    journal
                        .begin(crate::inline_completion::InlineCompletionCall {
                            tool_name: tool_name.clone(),
                            tool_call_id: tool_call_id.clone(),
                        })
                        .await
                }
                None => Err(crate::inline_completion::unavailable()),
            }
            .map(Some)
        } else {
            Ok(None)
        };
        let outcome = match &lease {
            Ok(lease) => {
                options.completion_lease = lease.clone();
                if options.abort.is_cancelled() {
                    Err(ToolError::Cancelled)
                } else {
                    (execute)(input.clone(), options).await
                }
            }
            Err(error) => Err(ToolError::Other(Box::new(error.clone()))),
        };
        let mut finished = match outcome {
            Err(error) => failed_tool_execution(&task, error),
            Ok(NormalizedToolOutcome::Value(value)) => Executed::Result(StepToolResult {
                tool_call_id: tool_call_id.clone(),
                tool_name: tool_name.clone(),
                input: input.clone(),
                output: value,
                provider_executed: false,
                preliminary: false,
            }),
            Ok(NormalizedToolOutcome::Stream(mut stream)) => {
                let mut last: Option<JsonValue> = None;
                let mut failure: Option<ToolError> = None;
                while let Some(item) = stream.next().await {
                    match item {
                        Ok(value) => {
                            let _ = part_tx.send(HarnessStreamPart::ToolResult(StepToolResult {
                                tool_call_id: tool_call_id.clone(),
                                tool_name: tool_name.clone(),
                                input: input.clone(),
                                output: value.clone(),
                                provider_executed: false,
                                preliminary: true,
                            }));
                            last = Some(value);
                        }
                        Err(error) => {
                            failure = Some(error);
                            break;
                        }
                    }
                }
                match failure {
                    Some(error) => failed_tool_execution(&task, error),
                    None => Executed::Result(StepToolResult {
                        tool_call_id: tool_call_id.clone(),
                        tool_name: tool_name.clone(),
                        input: input.clone(),
                        output: last.unwrap_or(JsonValue::Null),
                        provider_executed: false,
                        preliminary: false,
                    }),
                }
            }
        };
        if let Some(parent) = parent_context.as_ref().filter(|parent| {
            task.context
                .as_ref()
                .is_some_and(|context| !Arc::ptr_eq(parent, context))
        }) && let Some(source) = &task.context
        {
            // Only this call's typed signal and its private requester snapshot cross back.
            // Public tool output and the isolated call's context/auth slots are never merged.
            crate::tool_interrupts::forward_tool_interrupt(
                &source.lock(),
                &mut parent.lock(),
                tool_call_id,
            );
        }
        // A failed completion publication is not an ordinary tool error or a settled result.
        let report_failure = crate::authorization::check_completion_report(
            crate::authorization::current_completion_report().as_ref(),
        )
        .err();
        if let Some(error) = &report_failure {
            finished = Executed::Boundary {
                result: StepToolError {
                    tool_call_id: tool_call_id.clone(),
                    tool_name: tool_name.clone(),
                    input: input.clone(),
                    error: "Authorization completion could not be reported.".into(),
                    provider_executed: false,
                },
                error: error.clone(),
            };
        }
        let writer_failed = matches!(&finished, Executed::Boundary { error, .. }
            if crate::session_stream_write_error::find_session_stream_write_error(error).is_some());
        if !writer_failed
            && report_failure.is_none()
            && let Some(applied) = &task.applied
        {
            let output = match &finished {
                Executed::Result(result) => project_output(task.project.as_ref(), result).await,
                Executed::Error(error) | Executed::Boundary { result: error, .. } => {
                    Ok(ToolResultOutput::ErrorText {
                        value: error.error.clone(),
                    })
                }
            };
            applied.completed(tool_call_id, output);
        }
        if !matches!(finished, Executed::Boundary { .. })
            && let Ok(Some(lease)) = &lease
            && lease.acknowledge().await.is_err()
        {
            finished = failed_tool_execution(
                &task,
                ToolError::Other(Box::new(completion_boundary(
                    "Inline tool completion could not be acknowledged.",
                ))),
            );
        }
        if let Some(native) = &task.native_call
            && task
                .context
                .as_ref()
                .or(parent_context.as_ref())
                .and_then(|context| {
                    crate::tool_interrupts::read_tool_interrupt(&context.lock(), tool_call_id)
                })
                .is_none()
        {
            let disposition = match &finished {
                Executed::Result(_) => {
                    Some(crate::native_call_publication::NativeCallOutcome::Completed)
                }
                Executed::Error(_) if native_abort.is_cancelled() => {
                    Some(crate::native_call_publication::NativeCallOutcome::Interrupted)
                }
                Executed::Error(_) => {
                    Some(crate::native_call_publication::NativeCallOutcome::Failed)
                }
                Executed::Boundary { .. } => None,
            };
            if let Some(disposition) = disposition
                && let Err(error) = native.settle(disposition).await
            {
                finished = Executed::Boundary {
                    result: StepToolError {
                        tool_call_id: tool_call_id.clone(),
                        tool_name: tool_name.clone(),
                        input: input.clone(),
                        error: "The native call disposition could not be confirmed.".into(),
                        provider_executed: false,
                    },
                    error,
                };
            }
        }
        for action in adam_context::nested_actions::take_nested_tool_actions(tool_call_id) {
            let _ = part_tx.send(HarnessStreamPart::NestedToolAction {
                parent_call_id: tool_call_id.clone(),
                action,
            });
        }
        match &finished {
            Executed::Result(result) if !task.defer_result_event => {
                let _ = part_tx.send(HarnessStreamPart::ToolResult(result.clone()));
            }
            Executed::Boundary { error, .. } if writer_failed || report_failure.is_some() => {
                let _ = part_tx.send(HarnessStreamPart::Error(error.clone()));
            }
            Executed::Error(error) | Executed::Boundary { result: error, .. }
                if !task.defer_result_event =>
            {
                let _ = part_tx.send(HarnessStreamPart::ToolError(error.clone()));
            }
            _ => {}
        }
        let _ = done_tx.send(finished);
    };
    match ambient {
        Some(ctx) => {
            tokio::spawn(scoped(ctx, fut));
        }
        None => {
            tokio::spawn(fut);
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "the existing SDK invocation carries its captured allocation and native source handles"
)]
async fn drive(
    settings: ModelCallSettings,
    messages: Vec<ModelMessage>,
    part_tx: mpsc::UnboundedSender<HarnessStreamPart>,
    mode: DriverMode,
    signin_calls: Vec<ResumedCall>,
    report: Option<Arc<crate::authorization::CompletionReport>>,
    provider_call_ids: Option<crate::provider_call_ids::ProviderCallIds>,
    native_reference_sink: Option<Arc<dyn crate::usage_handoff::SessionDeliveryDecisionSink>>,
) -> HarnessResult<HarnessStepResult> {
    let provider_call_ids = match provider_call_ids {
        Some(ids) => ids,
        None => crate::provider_call_ids::ProviderCallIds::new("", std::iter::empty())?,
    };
    provider_call_ids.include_messages(&messages)?;
    let applied = crate::applied_session::current();
    let (done_tx, mut done_rx) = mpsc::unbounded_channel::<Executed>();
    let mut pending_tools: usize = 0;
    let mut selected = HashMap::<String, u32>::new();
    for tool in settings
        .tools
        .values()
        .chain(settings.approval_resume_tools.values())
    {
        if tool.completion_on_abort_ms.is_some_and(|ms| {
            !(1..=adam_definitions::tool::MAX_TOOL_COMPLETION_ON_ABORT_MS).contains(&ms)
                || tool.execute.is_none()
        }) {
            return Err(HarnessError::type_error(
                "Inline completionOnAbortMs must be 1..=60000 and requires an inline executor.",
            ));
        }
    }
    let mut content: Vec<StepContentPart> = Vec::new();
    let mut response_messages: Vec<ModelMessage> = Vec::new();
    let mut prompt = messages.clone();
    // True once this call started an inline executor (an approved call it resumed, or a call
    // the model made). A provider failure after that must keep the results: see `interrupted`.
    let mut inline_work_ran = false;

    // Recovery hooks ran upstream. Pending private work blocks approved executors as well
    // as the provider call; a new journal begin is not authority to bypass an old operation.
    check_inline_admission(&settings, &part_tx).await?;

    // --- Approval resume -----------------------------------------------------------------
    let signin_ids: HashSet<_> = signin_calls
        .iter()
        .map(|call| call.tool_call_id.clone())
        .collect();
    let mut resumes = find_approval_resumes(&messages);
    if resumes
        .iter()
        .any(|call| signin_ids.contains(&call.tool_call_id))
    {
        return Err(HarnessError::type_error(
            "A call cannot resume from two pending owners.",
        ));
    }
    if !signin_calls.is_empty() {
        let message = ModelMessage::Assistant {
            content: AssistantMessageContent::Parts(
                signin_calls
                    .iter()
                    .map(crate::signin_resume::call_part)
                    .collect(),
            ),
            provider_options: None,
        };
        prompt.push(message.clone());
        response_messages.push(message);
    }
    let sign_ins: Vec<_> = signin_calls
        .iter()
        .flat_map(|call| call.sign_ins.iter().cloned())
        .collect();
    resumes.extend(signin_calls);
    let mut signin_result_events = Vec::new();
    if !resumes.is_empty() {
        let mut resumed_parts: Vec<ToolContentPart> = Vec::new();
        let mut resumed_results: Vec<Executed> = Vec::new();
        let (resume_tx, mut resume_rx) = mpsc::unbounded_channel::<Executed>();
        let mut spawned = 0;
        let mut selected_resumes = HashMap::<String, u32>::new();
        for resume in &resumes {
            let runnable = settings
                .approval_resume_tools
                .get(&resume.tool_call_id)
                .or_else(|| {
                    (!signin_ids.contains(&resume.tool_call_id))
                        .then(|| settings.tools.get(&resume.tool_name))
                        .flatten()
                })
                .and_then(|tool| tool.execute.clone().map(|execute| (tool, execute)));
            let Some((tool, execute)) = runnable else {
                resumed_results.push(failed_approved_resume(
                    resume,
                    crate::input_request_resolution::TOOL_UNAVAILABLE_MESSAGE.into(),
                    applied.as_ref(),
                    &part_tx,
                    !signin_ids.contains(&resume.tool_call_id),
                ));
                continue;
            };
            if tool.spec.input_schema().is_some_and(|schema| {
                crate::execute_tool::validate_tool_input_schema(
                    &resume.tool_name,
                    schema,
                    &resume.input,
                )
                .is_some()
            }) {
                // Keep stored arguments unchanged. A fresh model call and approval must choose new input.
                resumed_results.push(failed_approved_resume(
                    resume,
                    format!("The approved input is no longer valid for tool \"{}\". Request a new tool call and approval.", resume.tool_name),
                    applied.as_ref(),
                    &part_tx,
                    !signin_ids.contains(&resume.tool_call_id),
                ));
                continue;
            }
            let native_resume = StepToolCall {
                tool_call_id: resume.tool_call_id.clone(),
                tool_name: resume.tool_name.clone(),
                input: resume.input.clone(),
                raw_input: None,
                provider_executed: false,
                invalid: None,
                dynamic: false,
                provider_metadata: None,
            };
            if let Some(approval) = tool
                .approval
                .as_ref()
                .filter(|_| settings.approvals_enabled)
            {
                let recheck = adam_context::approval_recheck::with_approval_recheck(async {
                    approval(
                        resume.input.clone(),
                        resume.tool_call_id.clone(),
                        Some(settings.abort.clone()),
                    )
                    .await
                });
                let status = match settings.approval_resume_contexts.get(&resume.tool_call_id) {
                    Some(context) => scoped(context.clone(), recheck).await?,
                    None => recheck.await?,
                };
                let status = if signin_ids.contains(&resume.tool_call_id)
                    && matches!(
                        &status,
                        Some(
                            ApprovalStatus::UserApproval
                                | ApprovalStatus::UserApprovalWithMemory(_)
                        )
                    )
                    && !settings
                        .approval_resume_contexts
                        .get(&resume.tool_call_id)
                        .is_some_and(|context| {
                            use adam_context::ContextReaderExt;
                            context
                                .lock()
                                .get(&adam_context::approved_call::APPROVED_CALL_BINDING_KEY)
                                .is_some_and(|binding| {
                                    binding.call_id == resume.tool_call_id && binding.is_pending()
                                })
                        }) {
                    Some(ApprovalStatus::Denied {
                        reason: Some("The tool now requires a new approval.".into()),
                    })
                } else {
                    status
                };
                if let Some(ApprovalStatus::Denied { reason }) = status {
                    crate::native_call_publication::reject(
                        native_reference_sink.as_ref(),
                        tool,
                        &native_resume,
                    )
                    .await?;
                    let error = StepToolError {
                        tool_call_id: resume.tool_call_id.clone(),
                        tool_name: resume.tool_name.clone(),
                        input: resume.input.clone(),
                        error: reason
                            .clone()
                            .unwrap_or_else(|| "Tool execution was denied.".into()),
                        provider_executed: false,
                    };
                    content.push(StepContentPart::ToolError(error.clone()));
                    if signin_ids.contains(&resume.tool_call_id) {
                        signin_result_events.push(HarnessStreamPart::ToolError(error));
                    } else {
                        let _ = part_tx.send(HarnessStreamPart::ToolError(error));
                    }
                    resumed_parts.push(ToolContentPart::ToolResult {
                        tool_call_id: resume.tool_call_id.clone(),
                        tool_name: resume.tool_name.clone(),
                        output: ToolResultOutput::ExecutionDenied { reason },
                        provider_options: None,
                    });
                    continue;
                }
            }
            if settings.abort.is_cancelled() {
                drop(resume_tx);
                return Err(abort_resumed_tools(
                    &selected_resumes,
                    &mut resume_rx,
                    &mut resumed_results,
                    &part_tx,
                    report.as_ref(),
                )
                .await);
            }
            let native_call = crate::native_call_publication::start(
                native_reference_sink.as_ref(),
                tool,
                &native_resume,
                crate::native_call_publication::NativeCallClearance::AcceptedResponse,
            )
            .await?;
            spawned += 1;
            inline_work_ran = true;
            if let Some(ms) = tool.completion_on_abort_ms {
                selected_resumes.insert(resume.tool_call_id.clone(), ms);
            }
            spawn_tool(
                ToolTask {
                    defer_result_event: signin_ids.contains(&resume.tool_call_id),
                    native_call,
                    tool_call_id: resume.tool_call_id.clone(),
                    tool_name: resume.tool_name.clone(),
                    input: resume.input.clone(),
                    execute,
                    completion_on_abort_ms: tool.completion_on_abort_ms,
                    journal: settings.inline_completion_journal.clone(),
                    project: tool.to_model_output.clone(),
                    applied: applied.clone(),
                    context: settings
                        .approval_resume_contexts
                        .get(&resume.tool_call_id)
                        .cloned(),
                },
                ToolExecuteOptions {
                    completion_lease: None,
                    tool_call_id: resume.tool_call_id.clone(),
                    abort: settings.abort.clone(),
                    messages: messages.clone(),
                },
                part_tx.clone(),
                resume_tx.clone(),
            );
            if signin_ids.contains(&resume.tool_call_id) {
                let executed = tokio::select! {
                    biased;
                    () = settings.abort.cancelled() => return Err(abort_resumed_tools(&selected_resumes, &mut resume_rx, &mut resumed_results, &part_tx, report.as_ref()).await),
                    executed = resume_rx.recv() => executed,
                };
                let executed = executed.ok_or_else(|| {
                    completion_boundary("The resumed sign-in call did not settle.")
                })?;
                selected_resumes.remove(executed_call_id(&executed));
                spawned -= 1;
                resumed_results.push(executed);
                crate::authorization::check_completion_report(report.as_ref())?;
                if let Some(error) = executed_boundary_error(&resumed_results) {
                    return Err(error.clone());
                }
            }
        }
        drop(resume_tx);
        while spawned > 0 {
            let executed = tokio::select! {
                biased;
                () = settings.abort.cancelled() => return Err(abort_resumed_tools(&selected_resumes, &mut resume_rx, &mut resumed_results, &part_tx, report.as_ref()).await),
                executed = resume_rx.recv() => executed,
            };
            let Some(executed) = executed else {
                break;
            };
            selected_resumes.remove(executed_call_id(&executed));
            spawned -= 1;
            resumed_results.push(executed);
        }
        if !selected_resumes.is_empty() {
            let error = completion_boundary("Inline tool completion could not be confirmed.");
            let _ = part_tx.send(HarnessStreamPart::Error(error.clone()));
            return Err(error);
        }
        if let Some(error) = executed_boundary_error(&resumed_results) {
            let _ = part_tx.send(HarnessStreamPart::Error(error.clone()));
            return Err(error.clone());
        }
        for executed in &resumed_results {
            if signin_ids.contains(executed_call_id(executed)) {
                match executed {
                    Executed::Result(result) => {
                        signin_result_events.push(HarnessStreamPart::ToolResult(result.clone()))
                    }
                    Executed::Error(error) => {
                        signin_result_events.push(HarnessStreamPart::ToolError(error.clone()))
                    }
                    Executed::Boundary { error, .. } => return Err(error.clone()),
                }
            }
            let part = match executed {
                Executed::Boundary { error, .. } => return Err(error.clone()),
                Executed::Result(result) => {
                    let output = project_model_output(
                        settings
                            .approval_resume_tools
                            .get(&result.tool_call_id)
                            .or_else(|| settings.tools.get(&result.tool_name)),
                        result,
                        applied.as_ref(),
                    )
                    .await?;
                    content.push(StepContentPart::ToolResult(result.clone()));
                    ToolContentPart::ToolResult {
                        tool_call_id: result.tool_call_id.clone(),
                        tool_name: result.tool_name.clone(),
                        output,
                        provider_options: None,
                    }
                }
                Executed::Error(error) => {
                    content.push(StepContentPart::ToolError(error.clone()));
                    ToolContentPart::ToolResult {
                        tool_call_id: error.tool_call_id.clone(),
                        tool_name: error.tool_name.clone(),
                        output: ToolResultOutput::ErrorText {
                            value: error.error.clone(),
                        },
                        provider_options: None,
                    }
                }
            };
            resumed_parts.push(part);
        }
        if !resumed_parts.is_empty() {
            let message = ModelMessage::Tool {
                content: resumed_parts,
                provider_options: None,
            };
            prompt.push(message.clone());
            response_messages.push(message);
        }
    }

    for sign_in in sign_ins {
        // Successful/rejected actual completion already settled its shared attempt. Only a
        // call refused before reaching its strategy is left to report as failed here.
        crate::authorization::report_completion_to(
            report.as_ref(),
            sign_in,
            Err(adam_definitions::connection::ConnectionAuthError::Other(
                "The interrupted call could not complete authorization.".into(),
            )),
        )
        .await?;
    }
    crate::authorization::check_completion_report(report.as_ref())?;
    for event in signin_result_events {
        let _ = part_tx.send(event);
    }
    check_inline_admission(&settings, &part_tx).await?;

    if mode == DriverMode::AcceptedWork {
        let tool_results = content
            .iter()
            .filter_map(|part| match part {
                StepContentPart::ToolResult(result) => Some(result.clone()),
                _ => None,
            })
            .collect();
        return Ok(HarnessStepResult {
            content,
            response_messages,
            tool_results,
            finish_reason: adam_model::FinishReason::ToolCalls,
            ..Default::default()
        });
    }

    // --- Model call ----------------------------------------------------------------------
    let mut request = ModelRequest::new(prompt.clone());
    request.system = settings.instructions.clone();
    request.tools = settings
        .tools
        .values()
        .map(|tool| tool.spec.clone())
        .collect();
    request.headers = settings.headers.clone();
    request.reasoning = settings.reasoning;
    request.provider_options = settings.provider_options.clone();
    request.max_output_tokens = settings.max_output_tokens;
    let provider_abort = CancelToken::any([settings.abort.clone()]);
    request.abort = Some(provider_abort.clone());
    if settings.abort.is_cancelled() {
        return Err(HarnessError::from(adam_model::ModelError::Aborted));
    }
    // The start of the call is saved before the provider sees it. That save always finishes: an
    // interrupt that dropped it halfway would leave its outcome unknown and end the session.
    let admitted = match &settings.usage_observation {
        Some(observation) => observation.admit_provider().await,
        None => Ok(()),
    };
    let mut output_deadline = tokio::time::Instant::now() + MODEL_OUTPUT_TIMEOUT;

    // The call is abandoned as soon as its signal fires (turn cancellation or a steering
    // correction), whether or not the provider observes `request.abort` itself: the AI SDK's
    // `streamText` rejects on `abortSignal` the same way. Dropping the pending call drops
    // whatever it was waiting on (an HTTP response, a scripted mock's hold-open delay).
    let opened = match admitted {
        Err(error) => Err(error),
        Ok(()) => tokio::select! {
            biased;
            () = settings.abort.cancelled() => {
                return Err(HarnessError::from(adam_model::ModelError::Aborted));
            }
            opened = settings.model.stream(request) => opened.map_err(HarnessError::from),
            () = tokio::time::sleep_until(output_deadline) => {
                provider_abort.cancel();
                Err(HarnessError::ModelStreamStalled)
            },
        },
    };
    let mut stream = match opened {
        Ok(stream) => provider_call_ids.normalize_with_native_history(
            stream,
            &messages,
            native_reference_sink.clone(),
        ),
        // The approved calls this call resumed already ran. Their results are this step's
        // output, so a new model call reads them and does not run the tools again.
        Err(error) if inline_work_ran => {
            let tool_results = content
                .iter()
                .filter_map(|part| match part {
                    StepContentPart::ToolResult(result) => Some(result.clone()),
                    _ => None,
                })
                .collect();
            let _ = part_tx.send(HarnessStreamPart::FinishStep {
                finish_reason: FinishReason::ToolCalls,
            });
            return Ok(HarnessStepResult {
                content,
                response_messages,
                tool_results,
                finish_reason: FinishReason::ToolCalls,
                interrupted: Some(crate::step_hooks::InterruptedModelCall(error)),
                ..Default::default()
            });
        }
        Err(error) => return Err(error),
    };

    let mut text_blocks: IndexMap<String, (String, Option<JsonObject>)> = IndexMap::new();
    let mut reasoning_blocks: IndexMap<String, (String, Option<JsonObject>)> = IndexMap::new();
    // (kind, id, position): `position` counts atomic tool/custom parts before the block, so the
    // projected assistant message keeps the stream's text/tool interleaving (the AI SDK's
    // `toResponseMessages` preserves content order).
    let mut ordered_ids: Vec<(String, String, usize)> = Vec::new();
    let mut assistant_parts: Vec<AssistantContentPart> = Vec::new();
    let mut tool_calls: Vec<StepToolCall> = Vec::new();
    let mut finish: Option<(FinishReason, ModelUsage, Option<JsonObject>)> = None;
    let mut stream_error: Option<HarnessError> = None;
    let mut approval_requests: Vec<(String, String, bool)> = Vec::new(); // (approval_id, call_id, automatic)
    let mut denied: Vec<(String, StepToolCall, Option<String>)> = Vec::new();
    let mut executed: Vec<Executed> = Vec::new();
    let mut ready = VecDeque::<PendingToolAdmission>::new();
    let mut withheld = Vec::<PendingToolAdmission>::new();
    let mut admitted_workflow_tasks = Vec::new();
    let mut pending_workflow_calls = std::collections::BTreeMap::new();
    let mut stream_done = false;

    let flush_text = |blocks: &IndexMap<String, (String, Option<JsonObject>)>,
                      reasoning: &IndexMap<String, (String, Option<JsonObject>)>,
                      ordered: &[(String, String, usize)],
                      parts: &mut Vec<(usize, AssistantContentPart)>,
                      content: &mut Vec<StepContentPart>| {
        for (kind, id, position) in ordered {
            match kind.as_str() {
                "text" => {
                    if let Some((text, metadata)) = blocks.get(id)
                        && !(text.is_empty()
                            && metadata.as_ref().is_some_and(|metadata| {
                                metadata
                                    .get("anthropic")
                                    .is_some_and(|value| value["type"] == "compaction")
                            }))
                    {
                        parts.push((
                            *position,
                            AssistantContentPart::Text {
                                text: text.clone(),
                                provider_options: metadata.clone(),
                            },
                        ));
                        content.push(StepContentPart::Text { text: text.clone() });
                    }
                }
                _ => {
                    if let Some((text, metadata)) = reasoning.get(id) {
                        parts.push((
                            *position,
                            AssistantContentPart::Reasoning {
                                text: text.clone(),
                                provider_options: metadata.clone(),
                            },
                        ));
                        content.push(StepContentPart::Reasoning { text: text.clone() });
                    }
                }
            }
        }
    };

    loop {
        if settings.abort.is_cancelled() {
            return Err(abort_tools(&selected, &mut done_rx, &mut executed, &part_tx).await);
        }
        if let Some(PendingToolAdmission {
            tool,
            call,
            execute_input,
        }) = ready.pop_front()
        {
            let StepToolCall {
                tool_call_id,
                tool_name,
                input,
                ..
            } = call.clone();
            crate::native_call_publication::introduce(
                native_reference_sink.as_ref(),
                settings.usage_observation.as_ref(),
                &tool,
                &call,
            )
            .await?;
            let status = match (&tool.approval, settings.approvals_enabled) {
                (Some(approval), true) => {
                    approval(
                        input.clone(),
                        tool_call_id.clone(),
                        Some(settings.abort.clone()),
                    )
                    .await?
                }
                _ => None,
            };
            match status {
                None
                | Some(ApprovalStatus::NotApplicable)
                | Some(ApprovalStatus::Approved { .. }) => {
                    if settings.abort.is_cancelled() {
                        return Err(
                            abort_tools(&selected, &mut done_rx, &mut executed, &part_tx).await,
                        );
                    }
                    if let Some(prepare) = &tool.prepare_workflow_call {
                        let draft = prepare(&call)?;
                        crate::native_call_publication::clear_workflow(
                            native_reference_sink.as_ref(),
                            &draft.task,
                            if matches!(&status, Some(ApprovalStatus::Approved { .. })) {
                                crate::native_call_publication::NativeCallClearance::RequestPolicy
                            } else {
                                crate::native_call_publication::NativeCallClearance::Unrestricted
                            },
                        )
                        .await?;
                        admitted_workflow_tasks.push(draft.task.admitted());
                    }
                    if let Some(execute) = tool.execute.clone() {
                        let clearance = if matches!(&status, Some(ApprovalStatus::Approved { .. }))
                        {
                            crate::native_call_publication::NativeCallClearance::RequestPolicy
                        } else {
                            crate::native_call_publication::NativeCallClearance::Unrestricted
                        };
                        let native_call = crate::native_call_publication::start(
                            native_reference_sink.as_ref(),
                            &tool,
                            &call,
                            clearance,
                        )
                        .await?;
                        pending_tools += 1;
                        inline_work_ran = true;
                        if let Some(ms) = tool.completion_on_abort_ms {
                            selected.insert(tool_call_id.clone(), ms);
                        }
                        spawn_tool(
                            ToolTask {
                                defer_result_event: false,
                                native_call,
                                tool_call_id: tool_call_id.clone(),
                                tool_name: tool_name.clone(),
                                input: execute_input.clone(),
                                execute,
                                completion_on_abort_ms: tool.completion_on_abort_ms,
                                journal: settings.inline_completion_journal.clone(),
                                project: tool.to_model_output.clone(),
                                applied: applied.clone(),
                                context: None,
                            },
                            ToolExecuteOptions {
                                completion_lease: None,
                                tool_call_id: tool_call_id.clone(),
                                abort: settings.abort.clone(),
                                messages: prompt.clone(),
                            },
                            part_tx.clone(),
                            done_tx.clone(),
                        );
                    }
                }
                Some(ApprovalStatus::UserApproval | ApprovalStatus::UserApprovalWithMemory(_)) => {
                    if let Some(prepare) = &tool.prepare_workflow_call {
                        pending_workflow_calls.insert(tool_call_id.clone(), prepare(&call)?);
                    }
                    let approval_id = approval_id_for(&tool_call_id);
                    assistant_parts.push(AssistantContentPart::ToolApprovalRequest {
                        approval_id: approval_id.clone(),
                        tool_call_id: tool_call_id.clone(),
                        is_automatic: None,
                    });
                    content.push(StepContentPart::ToolApprovalRequest {
                        approval_id: approval_id.clone(),
                        tool_call_id: tool_call_id.clone(),
                        is_automatic: None,
                    });
                    approval_requests.push((approval_id, tool_call_id.clone(), false));
                }
                Some(ApprovalStatus::Denied { reason }) => {
                    crate::native_call_publication::reject(
                        native_reference_sink.as_ref(),
                        &tool,
                        &call,
                    )
                    .await?;
                    let approval_id = approval_id_for(&tool_call_id);
                    assistant_parts.push(AssistantContentPart::ToolApprovalRequest {
                        approval_id: approval_id.clone(),
                        tool_call_id: tool_call_id.clone(),
                        is_automatic: Some(true),
                    });
                    content.push(StepContentPart::ToolApprovalRequest {
                        approval_id: approval_id.clone(),
                        tool_call_id: tool_call_id.clone(),
                        is_automatic: Some(true),
                    });
                    approval_requests.push((approval_id.clone(), tool_call_id.clone(), true));
                    denied.push((approval_id, call.clone(), reason));
                }
            }
            output_deadline = tokio::time::Instant::now() + MODEL_OUTPUT_TIMEOUT;
            continue;
        }
        if stream_done {
            if withheld.is_empty() {
                break;
            }
            let completed = stream_error.is_none()
                && finish.as_ref().is_some_and(|(reason, _, _)| {
                    matches!(reason, FinishReason::Stop | FinishReason::ToolCalls)
                });
            if completed {
                // Register the entire validated batch before any approval callback can yield
                // or an admitted workflow can start. Inline calls keep their streaming behavior.
                for admission in &withheld {
                    if let Some(on_input_available) = &admission.tool.on_input_available {
                        on_input_available(&admission.call.tool_call_id, &admission.call.input)?;
                    }
                }
                ready.extend(withheld.drain(..));
            } else {
                for admission in withheld.drain(..) {
                    let error = StepToolError {
                        tool_call_id: admission.call.tool_call_id,
                        tool_name: admission.call.tool_name,
                        input: admission.call.input,
                        error: "The model answer did not complete. This workflow call was not run."
                            .into(),
                        provider_executed: false,
                    };
                    let _ = part_tx.send(HarnessStreamPart::ToolError(error.clone()));
                    executed.push(Executed::Error(error));
                }
            }
            continue;
        }
        // Only provider output is timed. Tool completions must be consumed here as well:
        // otherwise pending_tools would stay nonzero forever while the provider is silent.
        enum Next {
            Part(Option<adam_model::ModelResult<ModelStreamPart>>),
            Tool(Executed),
            Stalled,
            Cancelled,
        }
        let next = tokio::select! {
            biased;
            () = settings.abort.cancelled() => Next::Cancelled,
            Some(result) = done_rx.recv(), if pending_tools > 0 => Next::Tool(result),
            part = stream.next() => Next::Part(part),
            () = tokio::time::sleep_until(output_deadline), if pending_tools == 0 => Next::Stalled,
        };
        let part = match next {
            Next::Part(Some(part)) => {
                output_deadline = tokio::time::Instant::now() + MODEL_OUTPUT_TIMEOUT;
                part
            }
            Next::Part(None) => {
                stream_done = true;
                continue;
            }
            Next::Tool(result) => {
                selected.remove(executed_call_id(&result));
                pending_tools -= 1;
                if let Executed::Boundary { error, .. } = &result {
                    provider_abort.cancel();
                    stream_error = Some(error.clone());
                    stream_done = true;
                }
                executed.push(result);
                output_deadline = tokio::time::Instant::now() + MODEL_OUTPUT_TIMEOUT;
                continue;
            }
            Next::Stalled => {
                provider_abort.cancel();
                // A previously reported provider refusal keeps its own recovery meaning.
                if stream_error.is_none() {
                    stream_error = Some(HarnessError::ModelStreamStalled);
                }
                stream_done = true;
                continue;
            }
            Next::Cancelled => {
                return Err(abort_tools(&selected, &mut done_rx, &mut executed, &part_tx).await);
            }
        };
        if settings.abort.is_cancelled() {
            return Err(abort_tools(&selected, &mut done_rx, &mut executed, &part_tx).await);
        }
        let part = match part {
            Ok(part) => part,
            Err(error) => {
                // The error part is sent once the started tools have finished: it ends the
                // emitted stream, and their results must still be emitted and kept.
                let error = HarnessError::from(error);
                log_stream_error(&error);
                stream_error = Some(error);
                stream_done = true;
                continue;
            }
        };
        match part {
            ModelStreamPart::Custom {
                kind,
                provider_metadata,
            } => {
                assistant_parts.push(AssistantContentPart::Custom {
                    kind: kind.clone(),
                    provider_options: provider_metadata.clone(),
                });
                let _ = part_tx.send(HarnessStreamPart::Custom {
                    kind,
                    provider_metadata,
                });
            }
            ModelStreamPart::StreamStart { .. }
            | ModelStreamPart::ResponseMetadata(_)
            | ModelStreamPart::Source { .. } => {}
            ModelStreamPart::TextStart {
                id,
                provider_metadata,
            } => {
                ordered_ids.push(("text".into(), id.clone(), assistant_parts.len()));
                text_blocks
                    .entry(id)
                    .or_insert((String::new(), provider_metadata));
            }
            ModelStreamPart::TextDelta { id, delta } => {
                if !text_blocks.contains_key(&id) {
                    ordered_ids.push(("text".into(), id.clone(), assistant_parts.len()));
                }
                text_blocks.entry(id).or_default().0.push_str(&delta);
                let _ = part_tx.send(HarnessStreamPart::TextDelta { text: delta });
            }
            ModelStreamPart::TextEnd {
                id,
                provider_metadata,
            } => {
                if let Some(block) = text_blocks.get_mut(&id)
                    && provider_metadata.is_some()
                {
                    block.1 = provider_metadata;
                }
            }
            ModelStreamPart::ReasoningStart {
                id,
                provider_metadata,
            } => {
                ordered_ids.push(("reasoning".into(), id.clone(), assistant_parts.len()));
                reasoning_blocks
                    .entry(id)
                    .or_insert((String::new(), provider_metadata));
            }
            ModelStreamPart::ReasoningDelta { id, delta } => {
                if !reasoning_blocks.contains_key(&id) {
                    ordered_ids.push(("reasoning".into(), id.clone(), assistant_parts.len()));
                }
                reasoning_blocks
                    .entry(id)
                    .or_insert((String::new(), None))
                    .0
                    .push_str(&delta);
                let _ = part_tx.send(HarnessStreamPart::ReasoningDelta { text: delta });
            }
            ModelStreamPart::ReasoningEnd {
                id,
                provider_metadata,
            } => {
                if let Some(block) = reasoning_blocks.get_mut(&id)
                    && provider_metadata.is_some()
                {
                    block.1 = provider_metadata;
                }
            }
            ModelStreamPart::ToolInputStart {
                id,
                tool_name,
                provider_executed,
            } => {
                let _ = part_tx.send(HarnessStreamPart::ToolInputStart {
                    id,
                    tool_name,
                    provider_executed,
                });
            }
            ModelStreamPart::ToolInputDelta { id, delta } => {
                let _ = part_tx.send(HarnessStreamPart::ToolInputDelta { id, delta });
            }
            ModelStreamPart::ToolInputEnd { id } => {
                let _ = part_tx.send(HarnessStreamPart::ToolInputEnd { id });
            }
            ModelStreamPart::ToolCall {
                tool_call_id,
                tool_name,
                input,
                raw_input,
                provider_executed,
                invalid,
                provider_metadata,
            } => {
                // The model layer marks a call `invalid` itself only when its argument text is not
                // JSON; every later rejection (schema, non-object) has parsed input, which the AI
                // SDK keeps on the invalid call instead of the raw text.
                let parse_failed = invalid.is_some();
                let tool = settings.tools.get(&tool_name).cloned();
                // AI SDK `parseToolCall` order: unknown tool (`NoSuchToolError`), then argument
                // text that is not JSON (`InvalidToolInputError` / `JSONParseError`), then the
                // tool's input schema (`InvalidToolInputError` / `TypeValidationError`); eve's
                // harness then rejects parsed input that is not a JSON object
                // (`getInvalidToolCallInputError` → `resolveToolCallInputObject`).
                let mut execute_input = input.clone();
                let invalid = if provider_executed {
                    invalid
                } else if tool.is_none() {
                    Some(crate::execute_tool::no_such_tool_message(
                        &tool_name,
                        settings.tools.keys().map(String::as_str),
                    ))
                } else if let Some(parse_error) = invalid {
                    Some(crate::execute_tool::invalid_tool_input_json_message(
                        &tool_name,
                        &raw_input,
                        &parse_error,
                    ))
                } else if let Some(message) = tool
                    .as_ref()
                    .and_then(|tool| tool.spec.input_schema())
                    .and_then(|schema| {
                        crate::execute_tool::validate_tool_input_schema(&tool_name, schema, &input)
                    })
                {
                    Some(message)
                } else {
                    match crate::coordination::resolve_tool_call_input_object(
                        &input,
                        &tool_call_id,
                        &tool_name,
                    ) {
                        Ok(object) => {
                            execute_input = JsonValue::Object(object);
                            None
                        }
                        Err(error) => Some(error.error_message()),
                    }
                };
                let call = StepToolCall {
                    tool_call_id: tool_call_id.clone(),
                    tool_name: tool_name.clone(),
                    input: input.clone(),
                    raw_input: Some(raw_input.clone()),
                    provider_executed,
                    invalid,
                    dynamic: false,
                    provider_metadata: provider_metadata.clone(),
                };
                assistant_parts.push(AssistantContentPart::ToolCall {
                    tool_call_id: tool_call_id.clone(),
                    tool_name: tool_name.clone(),
                    input: if parse_failed {
                        JsonValue::String(raw_input.clone())
                    } else if call.invalid.is_some()
                        && !(input.is_object() || input.is_array() || input.is_null())
                    {
                        // AI SDK `toResponseMessages`: an invalid call whose parsed input is
                        // not an object replays as `{}`.
                        JsonValue::Object(JsonObject::new())
                    } else {
                        input.clone()
                    },
                    provider_executed: provider_executed.then_some(true),
                    provider_options: provider_metadata.clone(),
                });
                content.push(StepContentPart::ToolCall(call.clone()));
                tool_calls.push(call.clone());
                let _ = part_tx.send(HarnessStreamPart::ToolCall(call.clone()));
                if provider_executed {
                    continue;
                }
                if let Some(message) = &call.invalid {
                    // The SDK synthesizes a tool error the model sees on the next step.
                    let error = StepToolError {
                        tool_call_id: tool_call_id.clone(),
                        tool_name: tool_name.clone(),
                        input: if parse_failed {
                            JsonValue::String(raw_input.clone())
                        } else {
                            input.clone()
                        },
                        error: message.clone(),
                        provider_executed: false,
                    };
                    content.push(StepContentPart::ToolError(error.clone()));
                    executed.push(Executed::Error(error));
                    continue;
                }
                let Some(tool) = tool else { continue };
                let admission = PendingToolAdmission {
                    tool,
                    call,
                    execute_input,
                };
                if admission.tool.requires_completed_answer {
                    withheld.push(admission);
                } else {
                    if let Some(on_input_available) = &admission.tool.on_input_available {
                        on_input_available(&admission.call.tool_call_id, &admission.call.input)?;
                    }
                    ready.push_back(admission);
                }
            }
            ModelStreamPart::ToolResult {
                tool_call_id,
                tool_name,
                result,
                is_error,
            } => {
                let input = tool_calls
                    .iter()
                    .find(|call| call.tool_call_id == tool_call_id)
                    .map(|call| call.input.clone())
                    .unwrap_or(JsonValue::Null);
                assistant_parts.push(AssistantContentPart::ToolResult {
                    tool_call_id: tool_call_id.clone(),
                    tool_name: tool_name.clone(),
                    output: if is_error {
                        ToolResultOutput::ErrorJson {
                            value: result.clone(),
                        }
                    } else {
                        ToolResultOutput::Json {
                            value: result.clone(),
                        }
                    },
                    provider_executed: Some(true),
                    provider_options: None,
                });
                if is_error {
                    let error = StepToolError {
                        tool_call_id: tool_call_id.clone(),
                        tool_name: tool_name.clone(),
                        input,
                        error: match &result {
                            JsonValue::String(text) => text.clone(),
                            other => serde_json::to_string(other).unwrap_or_default(),
                        },
                        provider_executed: true,
                    };
                    content.push(StepContentPart::ToolError(error.clone()));
                    let _ = part_tx.send(HarnessStreamPart::ToolError(error));
                } else {
                    let step_result = StepToolResult {
                        tool_call_id,
                        tool_name,
                        input,
                        output: result,
                        provider_executed: true,
                        preliminary: false,
                    };
                    content.push(StepContentPart::ToolResult(step_result.clone()));
                    executed.push(Executed::Result(step_result.clone()));
                    let _ = part_tx.send(HarnessStreamPart::ToolResult(step_result));
                }
            }
            ModelStreamPart::Finish {
                finish_reason,
                usage,
                provider_metadata,
            } => {
                if let Some(observation) = &settings.usage_observation {
                    observation.observe(&usage, provider_metadata.as_ref());
                    observation.checkpoint_usage().await?;
                }
                finish = Some((finish_reason, usage, provider_metadata));
            }
            ModelStreamPart::Error {
                message,
                error_type,
            } => {
                let error = HarnessError::Shape(crate::error::ErrorShape {
                    message,
                    error_type,
                    ..Default::default()
                });
                log_stream_error(&error);
                stream_error = Some(error);
            }
        }
    }
    drop(stream);
    drop(done_tx);

    // Wait for inline tools.
    while pending_tools > 0 {
        let result = tokio::select! {
            biased;
            () = settings.abort.cancelled() => return Err(abort_tools(&selected, &mut done_rx, &mut executed, &part_tx).await),
            result = done_rx.recv() => result,
        };
        let Some(result) = result else {
            break;
        };
        selected.remove(executed_call_id(&result));
        pending_tools -= 1;
        executed.push(result);
    }

    if !selected.is_empty() {
        let error = completion_boundary("Inline tool completion could not be confirmed.");
        let _ = part_tx.send(HarnessStreamPart::Error(error.clone()));
        return Err(error);
    }

    // Finish every started tool before settling the turn. A cleanup boundary takes priority
    // over a provider failure, which could otherwise enter model retry/recovery.
    if let Some(error) = executed_boundary_error(&executed) {
        let _ = part_tx.send(HarnessStreamPart::Error(error.clone()));
        return Err(error.clone());
    }
    // A native watchdog must not discard a provider tool result that actually completed.
    // Unanswered provider calls, text/JSON lookalikes and other failures keep their handling.
    let keep_completed_work = inline_work_ran
        || (stream_error
            .as_ref()
            .is_some_and(HarnessError::is_model_stream_stalled)
            && executed.iter().any(
                |result| matches!(result, Executed::Result(result) if result.provider_executed),
            ));
    let failure = match (stream_error, &finish) {
        (Some(error), _) => {
            if !keep_completed_work {
                let _ = part_tx.send(HarnessStreamPart::Error(error.clone()));
            }
            Some(error)
        }
        (None, None) => Some(HarnessError::Shape(crate::error::ErrorShape {
            name: Some("AI_NoOutputGeneratedError".into()),
            message: "No output generated. The model stream ended before a finish part.".into(),
            ..Default::default()
        })),
        (None, Some((FinishReason::ContentFilter, _, metadata))) if inline_work_ran => {
            Some(HarnessError::ContentFiltered {
                generation_id: adam_model::read_gateway_generation_id(metadata.as_ref()),
            })
        }
        (None, Some(_)) => None,
    };
    let (finish_reason, usage, provider_metadata, interrupted) = match (failure, finish) {
        (None, Some((finish_reason, usage, provider_metadata))) => {
            (finish_reason, Some(usage), provider_metadata, None)
        }
        (Some(error), _) if !keep_completed_work => return Err(error),
        // The call failed after completed work. Returning the failure alone would lose
        // their results, and the next model call would ask for the same tools again. The step
        // keeps what the provider completed instead, and reports the failure beside it.
        (Some(error), finish) => {
            if error.is_content_filtered() {
                ordered_ids.clear();
                text_blocks.clear();
                reasoning_blocks.clear();
                assistant_parts.retain(|part| {
                    !matches!(
                        part,
                        AssistantContentPart::Text { .. } | AssistantContentPart::Reasoning { .. }
                    )
                });
            }
            // Text or reasoning after the last tool part may be cut short.
            let complete = assistant_parts.len();
            ordered_ids.retain(|(_, _, position)| *position < complete);
            text_blocks.retain(|id, _| ordered_ids.iter().any(|(_, kept, _)| kept == id));
            reasoning_blocks.retain(|id, _| ordered_ids.iter().any(|(_, kept, _)| kept == id));
            // A provider tool call without its result cannot be sent back to the provider.
            let answered: HashSet<String> = assistant_parts
                .iter()
                .filter_map(|part| match part {
                    AssistantContentPart::ToolResult { tool_call_id, .. } => {
                        Some(tool_call_id.clone())
                    }
                    _ => None,
                })
                .collect();
            assistant_parts.retain(|part| {
                !matches!(part, AssistantContentPart::ToolCall { tool_call_id, provider_executed: Some(true), .. } if !answered.contains(tool_call_id))
            });
            tool_calls
                .retain(|call| !call.provider_executed || answered.contains(&call.tool_call_id));
            content.retain(|part| {
                !matches!(part, StepContentPart::ToolCall(call) if call.provider_executed && !answered.contains(&call.tool_call_id))
            });
            let (usage, metadata) = finish
                .map(|(_, usage, metadata)| (Some(usage), metadata))
                .unwrap_or_default();
            (
                FinishReason::ToolCalls,
                usage,
                metadata,
                Some(crate::step_hooks::InterruptedModelCall(error)),
            )
        }
        (None, None) => unreachable!("a stream without a finish part is a failure"),
    };
    let emitted_finish_reason = if interrupted
        .as_ref()
        .is_some_and(|failure| failure.0.is_content_filtered())
    {
        FinishReason::ContentFilter
    } else {
        finish_reason
    };
    let _ = part_tx.send(HarnessStreamPart::FinishStep {
        finish_reason: emitted_finish_reason,
    });

    // --- Projection ------------------------------------------------------------------------
    let mut positioned: Vec<(usize, AssistantContentPart)> = Vec::new();
    let mut ordered_content: Vec<StepContentPart> = Vec::new();
    flush_text(
        &text_blocks,
        &reasoning_blocks,
        &ordered_ids,
        &mut positioned,
        &mut ordered_content,
    );
    // Interleave text/reasoning blocks with the tool parts in stream order.
    let mut parts: Vec<AssistantContentPart> = Vec::new();
    let mut positioned = positioned.into_iter().peekable();
    for (index, part) in assistant_parts.into_iter().enumerate() {
        while let Some((_, block)) = positioned.next_if(|(position, _)| *position <= index) {
            parts.push(block);
        }
        parts.push(part);
    }
    parts.extend(positioned.map(|(_, block)| block));
    let mut final_content = ordered_content;
    final_content.extend(content);
    let text: String = text_blocks
        .values()
        .map(|(text, _)| text.as_str())
        .collect();
    if !parts.is_empty() {
        response_messages.push(ModelMessage::Assistant {
            content: AssistantMessageContent::Parts(parts),
            provider_options: None,
        });
    }
    let mut tool_message: Vec<ToolContentPart> = Vec::new();
    for (approval_id, call, reason) in &denied {
        tool_message.push(ToolContentPart::ToolApprovalResponse {
            approval_id: approval_id.clone(),
            approved: false,
            reason: reason.clone(),
        });
        tool_message.push(ToolContentPart::ToolResult {
            tool_call_id: call.tool_call_id.clone(),
            tool_name: call.tool_name.clone(),
            output: ToolResultOutput::ExecutionDenied {
                reason: reason.clone(),
            },
            provider_options: None,
        });
        final_content.push(StepContentPart::ToolError(StepToolError {
            tool_call_id: call.tool_call_id.clone(),
            tool_name: call.tool_name.clone(),
            input: call.input.clone(),
            error: reason
                .clone()
                .unwrap_or_else(|| "Tool execution was denied.".into()),
            provider_executed: false,
        }));
    }
    let mut tool_results: Vec<StepToolResult> = Vec::new();
    for item in &executed {
        match item {
            Executed::Boundary { error, .. } => return Err(error.clone()),
            Executed::Result(result) => {
                if result.provider_executed {
                    tool_results.push(result.clone());
                    continue;
                }
                let output = project_model_output(
                    settings.tools.get(&result.tool_name),
                    result,
                    applied.as_ref(),
                )
                .await?;
                tool_message.push(ToolContentPart::ToolResult {
                    tool_call_id: result.tool_call_id.clone(),
                    tool_name: result.tool_name.clone(),
                    output,
                    provider_options: None,
                });
                final_content.push(StepContentPart::ToolResult(result.clone()));
                tool_results.push(result.clone());
            }
            Executed::Error(error) => {
                if !final_content.iter().any(|part| matches!(part, StepContentPart::ToolError(e) if e.tool_call_id == error.tool_call_id)) {
                    final_content.push(StepContentPart::ToolError(error.clone()));
                }
                tool_message.push(ToolContentPart::ToolResult {
                    tool_call_id: error.tool_call_id.clone(),
                    tool_name: error.tool_name.clone(),
                    output: ToolResultOutput::ErrorText {
                        value: error.error.clone(),
                    },
                    provider_options: None,
                });
            }
        }
    }
    // Resumed results were already recorded on the leading tool message.
    for item in &executed {
        if let Executed::Result(result) = item
            && result.provider_executed
        {
            let _ = result;
        }
    }
    if !tool_message.is_empty() {
        response_messages.push(ModelMessage::Tool {
            content: tool_message,
            provider_options: None,
        });
    }
    // Resumed approval results count as this step's results too.
    for part in &final_content {
        if let StepContentPart::ToolResult(result) = part
            && !tool_results
                .iter()
                .any(|r| r.tool_call_id == result.tool_call_id)
        {
            tool_results.push(result.clone());
        }
    }
    let invalid_input_tool_call_ids: HashSet<String> = tool_calls
        .iter()
        .filter(|call| call.invalid.is_some())
        .map(|call| call.tool_call_id.clone())
        .collect();
    let _ = approval_requests;
    Ok(HarnessStepResult {
        content: final_content,
        finish_reason,
        provider_metadata,
        response_messages,
        text,
        tool_calls,
        tool_results,
        usage,
        invalid_input_tool_call_ids,
        interrupted,
        admitted_workflow_tasks,
        pending_workflow_calls,
    })
}

async fn project_model_output(
    tool: Option<&ModelTool>,
    result: &StepToolResult,
    applied: Option<&crate::applied_session::AppliedSession>,
) -> HarnessResult<ToolResultOutput> {
    if let Some(output) = applied.and_then(|applied| applied.output(&result.tool_call_id)) {
        return output;
    }
    project_output(tool.and_then(|tool| tool.to_model_output.as_ref()), result).await
}

async fn project_output(
    project: Option<&ToModelOutputFn>,
    result: &StepToolResult,
) -> HarnessResult<ToolResultOutput> {
    match project {
        Some(project) => project(result.output.clone(), Some(result.tool_call_id.clone())).await,
        None => Ok(match &result.output {
            JsonValue::String(text) => ToolResultOutput::Text {
                value: text.clone(),
            },
            other => ToolResultOutput::Json {
                value: other.clone(),
            },
        }),
    }
}

/// Lays out the system blocks for one model call so the stable base prompt is a cacheable prefix.
///
/// Without a cache marker, everything is merged into one block, base prompt first. With the
/// Anthropic-direct marker, the base prompt is its own block carrying the marker, and every entry
/// that can change between requests (a retry note, turn-scoped dynamic instructions, pending
/// approvals) is merged into a second, unmarked block after it. That second block is still
/// covered by the conversation breakpoints, so the per-request breakpoints stay at four: last
/// tool, base system block, last message, previous assistant message. With no base prompt the
/// merged block takes the marker instead.
pub fn layout_system_instructions(
    base: Option<SystemMessage>,
    dynamic: &[SystemMessage],
    marker: Option<&JsonObject>,
) -> Vec<SystemMessage> {
    let Some(marker) = marker else {
        let all: Vec<SystemMessage> = base.into_iter().chain(dynamic.iter().cloned()).collect();
        return merge_system_instructions(&all).into_iter().collect();
    };
    let dynamic = merge_system_instructions(dynamic).map(without_cache_markers);
    match base {
        Some(base) => {
            let mut blocks = vec![base];
            adam_model::prompt_cache::apply_system_cache_breakpoint(&mut blocks, marker);
            blocks.extend(dynamic);
            blocks
        }
        None => {
            let mut blocks: Vec<SystemMessage> = dynamic.into_iter().collect();
            adam_model::prompt_cache::apply_system_cache_breakpoint(&mut blocks, marker);
            blocks
        }
    }
}

/// Drops cache markers from the per-request block so it can never add a fifth breakpoint or a
/// shorter-lived entry ahead of the conversation breakpoints. Other provider options survive.
fn without_cache_markers(message: SystemMessage) -> SystemMessage {
    let provider_options = message.provider_options.and_then(|options| {
        let stripped: JsonObject = options
            .into_iter()
            .filter_map(|(namespace, value)| match (namespace.as_str(), value) {
                ("anthropic", JsonValue::Object(mut inner)) => {
                    inner.remove("cacheControl");
                    (!inner.is_empty()).then(|| (namespace, JsonValue::Object(inner)))
                }
                ("bedrock", JsonValue::Object(mut inner)) => {
                    inner.remove("cachePoint");
                    (!inner.is_empty()).then(|| (namespace, JsonValue::Object(inner)))
                }
                (_, value) => Some((namespace, value)),
            })
            .collect();
        (!stripped.is_empty()).then_some(stripped)
    });
    SystemMessage {
        provider_options,
        ..message
    }
}

/// Merges system instruction blocks into one (`mergeSystemInstructions`).
pub fn merge_system_instructions(instructions: &[SystemMessage]) -> Option<SystemMessage> {
    match instructions {
        [] => None,
        [single] => Some(single.clone()),
        many => {
            let mut provider_options: Option<JsonObject> = None;
            for instruction in many {
                if let Some(options) = &instruction.provider_options {
                    let mut merged = provider_options.take().unwrap_or_default();
                    for (key, value) in options {
                        merged.insert(key.clone(), value.clone());
                    }
                    provider_options = Some(merged);
                }
            }
            Some(SystemMessage {
                content: many
                    .iter()
                    .map(|i| i.content.as_str())
                    .collect::<Vec<_>>()
                    .join("\n\n"),
                provider_options,
            })
        }
    }
}

#[cfg(test)]
#[path = "model_output_watchdog_tests.rs"]
mod watchdog_tests;

#[cfg(test)]
mod tests {
    //! Covers `run_model_step`, the inline-execution half of eve's AI SDK `ToolLoopAgent`
    //! (`harness/model-call.ts` plus the SDK behavior eve relies on in `tool-loop.test.ts`).

    use super::*;
    use adam_definitions::tool::ToolError;
    use adam_model::mock::{MockModel, MockModelResponse, MockModelToolCall};
    use adam_model::types::ToolSpec;
    use adam_protocol::JsonValue;
    use futures::StreamExt;
    use serde_json::json;

    fn object(value: serde_json::Value) -> JsonObject {
        match value {
            serde_json::Value::Object(map) => map.into_iter().collect(),
            other => panic!("expected an object, got {other}"),
        }
    }

    pub(super) fn settings(model: MockModel, tools: ModelToolSet) -> ModelCallSettings {
        ModelCallSettings {
            usage_observation: None,
            approval_resume_tools: Default::default(),
            approval_resume_contexts: Default::default(),
            model: Arc::new(model),
            inline_completion_journal: crate::inline_completion::current_journal(),
            instructions: Vec::new(),
            tools,
            headers: std::collections::BTreeMap::new(),
            reasoning: None,
            provider_options: None,
            max_output_tokens: None,
            abort: CancelToken::new(),
            approvals_enabled: false,
        }
    }

    pub(super) fn user(text: &str) -> ModelMessage {
        ModelMessage::user_text(text)
    }

    /// Drains the stream and returns (parts, step result).
    pub(super) async fn run(
        settings: ModelCallSettings,
        messages: Vec<ModelMessage>,
    ) -> (Vec<HarnessStreamPart>, HarnessResult<HarnessStepResult>) {
        let (stream, outcome) = run_model_step(settings, messages).into_parts();
        let parts: Vec<HarnessStreamPart> = stream.collect().await;
        (parts, outcome.wait().await)
    }

    fn part_kinds(parts: &[HarnessStreamPart]) -> Vec<&'static str> {
        parts
            .iter()
            .map(|part| match part {
                HarnessStreamPart::Custom { .. } => "custom",
                HarnessStreamPart::ReasoningDelta { .. } => "reasoning-delta",
                HarnessStreamPart::TextDelta { .. } => "text-delta",
                HarnessStreamPart::ToolInputStart { .. } => "tool-input-start",
                HarnessStreamPart::ToolInputDelta { .. } => "tool-input-delta",
                HarnessStreamPart::ToolInputEnd { .. } => "tool-input-end",
                HarnessStreamPart::ToolCall(_) => "tool-call",
                HarnessStreamPart::NestedToolAction { .. } => "nested-tool-action",
                HarnessStreamPart::ToolResult(_) => "tool-result",
                HarnessStreamPart::ToolError(_) => "tool-error",
                HarnessStreamPart::FinishStep { .. } => "finish-step",
                HarnessStreamPart::Error(_) => "error",
                HarnessStreamPart::Abort { .. } => "abort",
            })
            .collect()
    }

    /// A model that answers like `inner` but replaces every tool call's argument text with
    /// `raw_input`, marking it unparsable the way provider adapters do
    /// (`adam_model::providers::convert::parse_tool_input`).
    struct UnparsableToolInputModel {
        inner: MockModel,
        raw_input: String,
    }

    impl adam_model::LanguageModel for UnparsableToolInputModel {
        fn provider(&self) -> &str {
            self.inner.provider()
        }
        fn model_id(&self) -> &str {
            self.inner.model_id()
        }
        fn stream(
            &self,
            request: ModelRequest,
        ) -> BoxFuture<'_, adam_model::ModelResult<adam_model::ModelStream>> {
            Box::pin(async move {
                let parts: Vec<_> = self.inner.stream(request).await?.collect().await;
                let raw = self.raw_input.clone();
                let parts = parts.into_iter().map(move |part| {
                    part.map(|part| match part {
                        ModelStreamPart::ToolCall {
                            tool_call_id,
                            tool_name,
                            provider_executed,
                            provider_metadata,
                            ..
                        } => ModelStreamPart::ToolCall {
                            tool_call_id,
                            tool_name,
                            input: JsonValue::Null,
                            invalid: serde_json::from_str::<JsonValue>(&raw)
                                .err()
                                .map(|error| error.to_string()),
                            raw_input: raw.clone(),
                            provider_executed,
                            provider_metadata,
                        },
                        other => other,
                    })
                });
                Ok(Box::pin(futures::stream::iter(parts)) as adam_model::ModelStream)
            })
        }
    }

    /// The synthesized `error-text` result of the step's only tool message.
    fn only_error_text(result: &HarnessStepResult) -> &str {
        let Some(ModelMessage::Tool { content, .. }) = result.response_messages.get(1) else {
            panic!("expected a tool message: {:?}", result.response_messages);
        };
        let [
            ToolContentPart::ToolResult {
                output: ToolResultOutput::ErrorText { value },
                ..
            },
        ] = content.as_slice()
        else {
            panic!("expected one error-text tool result: {content:?}");
        };
        value
    }

    fn single_call_model(name: &str, input: JsonValue, id: &str) -> MockModel {
        let (name, id) = (name.to_string(), id.to_string());
        MockModel::respond(move |_request| MockModelResponse {
            text: None,
            tool_calls: vec![MockModelToolCall {
                name: name.clone(),
                input: Some(input.clone()),
                id: Some(id.clone()),
            }],
            usage: None,
        })
    }

    #[tokio::test]
    async fn persists_opaque_chat_tool_signatures_and_replays_them_after_recovery() {
        struct SignedChat;
        impl adam_model::LanguageModel for SignedChat {
            fn provider(&self) -> &str {
                "tuara"
            }
            fn model_id(&self) -> &str {
                "google/gemini-4-argon"
            }
            fn stream(
                &self,
                _request: ModelRequest,
            ) -> BoxFuture<'_, adam_model::ModelResult<adam_model::ModelStream>> {
                Box::pin(async {
                    let data = json!({"choices":[{"delta":{"tool_calls":[{"index":0,"id":"signed","extra_content":{"google":{"thought_signature":"opaque+/=","future":[0,false,null]}},"function":{"name":"lookup","arguments":"{}"}}]},"finish_reason":"tool_calls"}]}).to_string();
                    Ok(adam_model::providers::openai_chat::parse_chat_stream(
                        "tuara",
                        futures::stream::iter(vec![
                            Ok(adam_model::sse::SseEvent {
                                data,
                                ..Default::default()
                            }),
                            Ok(adam_model::sse::SseEvent {
                                data: "[DONE]".into(),
                                ..Default::default()
                            }),
                        ]),
                        None,
                    ))
                })
            }
        }
        let mut tools = ModelToolSet::new();
        tools.insert(
            "lookup".into(),
            inline_tool("lookup", json!({"found":true})),
        );
        let mut config = settings(MockModel::text("unused"), tools);
        config.model = Arc::new(SignedChat);
        let (_, result) = run(config, vec![user("lookup")]).await;
        let result = result.unwrap();
        let expected = json!({"google":{"thought_signature":"opaque+/=","future":[0,false,null]}});
        assert_eq!(
            result.tool_calls[0].provider_metadata.as_ref().unwrap()["openaiChat"]["extraContent"],
            expected
        );
        // response_messages is the durable model-visible projection used on the next step.
        let saved = serde_json::to_vec(&result.response_messages).unwrap();
        let restored: Vec<ModelMessage> = serde_json::from_slice(&saved).unwrap();
        let model = adam_model::providers::OpenAiChatModel::new("google/gemini-4-argon", "fixture");
        let body = model.build_body(&ModelRequest::new(restored)).unwrap();
        assert_eq!(
            body["messages"][0]["tool_calls"][0]["extra_content"],
            expected
        );
        assert_eq!(body["messages"][1]["tool_call_id"], "signed");
        assert_eq!(body["messages"][1]["content"], "{\"found\":true}");
    }

    /// AI SDK `doParseToolCall` → `NoSuchToolError({ availableTools: Object.keys(tools) })`.
    /// A model call that has not produced its stream yet is abandoned the moment its signal
    /// fires (a steering correction or a cancelled turn), like the AI SDK rejecting `streamText`
    /// on `abortSignal`, instead of waiting for a provider that ignores the signal.
    #[tokio::test]
    async fn a_pending_model_call_is_abandoned_when_its_signal_fires() {
        let model = MockModel::respond_async(|_| Box::pin(futures::future::pending()));
        let settings = settings(model, ModelToolSet::new());
        let abort = settings.abort.clone();
        let cancel = tokio::spawn(async move {
            tokio::task::yield_now().await;
            abort.cancel();
        });

        let (_parts, result) = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            run(settings, vec![user("go")]),
        )
        .await
        .expect("the pending call is abandoned");
        cancel.await.unwrap();
        assert!(
            matches!(
                &result,
                Err(HarnessError::Model(error))
                    if matches!(**error, adam_model::ModelError::Aborted)
            ),
            "{result:?}"
        );
    }

    #[tokio::test]
    async fn an_unknown_tool_is_answered_with_the_ai_sdk_no_such_tool_error() {
        let mut tools = ModelToolSet::new();
        tools.insert("search".into(), inline_tool("search", json!("found")));
        tools.insert("read_file".into(), inline_tool("read_file", json!("read")));
        let model = single_call_model("missing", json!({ "q": "x" }), "call-missing");

        let (_parts, result) = run(settings(model, tools), vec![user("go")]).await;
        let result = result.unwrap();

        assert!(result.invalid_input_tool_call_ids.contains("call-missing"));
        assert!(result.tool_results.is_empty());
        assert_eq!(
            only_error_text(&result),
            "AI_NoSuchToolError: Model tried to call unavailable tool 'missing'. \
             Available tools: search, read_file."
        );
    }

    /// AI SDK `doParseToolCall` → `safeParseJSON` failure → `InvalidToolInputError` wrapping
    /// `JSONParseError` wrapping V8's `SyntaxError`; the raw text is replayed as the input.
    #[tokio::test]
    async fn unparsable_tool_input_is_answered_with_the_ai_sdk_json_parse_error() {
        let executed = Arc::new(parking_lot::Mutex::new(false));
        let flag = Arc::clone(&executed);
        let mut tool = inline_tool("search", json!("found"));
        tool.execute = Some(Arc::new(move |_input, _options| {
            let flag = Arc::clone(&flag);
            Box::pin(async move {
                *flag.lock() = true;
                Ok(NormalizedToolOutcome::Value(json!("found")))
            })
        }));
        let mut tools = ModelToolSet::new();
        tools.insert("search".into(), tool);
        let raw_input = r#"{"query": "hello", oops}"#;
        let mut settings = settings(MockModel::text(""), tools);
        settings.model = Arc::new(UnparsableToolInputModel {
            inner: single_call_model("search", json!({}), "call-unparsable"),
            raw_input: raw_input.to_string(),
        });

        let (_parts, result) = run(settings, vec![user("go")]).await;
        let result = result.unwrap();

        assert!(!*executed.lock(), "an unparsable call must not execute");
        assert!(
            result
                .invalid_input_tool_call_ids
                .contains("call-unparsable")
        );
        assert_eq!(
            only_error_text(&result),
            "AI_InvalidToolInputError: Invalid input for tool search: AI_JSONParseError: \
             JSON parsing failed: Text: {\"query\": \"hello\", oops}.\n\
             Error message: SyntaxError: Expected double-quoted property name in JSON at \
             position 19 (line 1 column 20)"
        );
        let ModelMessage::Assistant {
            content: AssistantMessageContent::Parts(parts),
            ..
        } = &result.response_messages[0]
        else {
            panic!(
                "expected an assistant message: {:?}",
                result.response_messages
            );
        };
        assert!(parts.iter().any(|part| matches!(
            part,
            AssistantContentPart::ToolCall { input, .. } if *input == json!(raw_input)
        )));
    }

    /// An unknown tool wins over unparsable input, as in `doParseToolCall`.
    #[tokio::test]
    async fn an_unknown_tool_with_unparsable_input_is_a_no_such_tool_error() {
        let mut settings = settings(MockModel::text(""), ModelToolSet::new());
        settings.model = Arc::new(UnparsableToolInputModel {
            inner: single_call_model("missing", json!({}), "call-missing"),
            raw_input: "{".to_string(),
        });

        let (_parts, result) = run(settings, vec![user("go")]).await;
        let result = result.unwrap();

        assert_eq!(
            only_error_text(&result),
            "AI_NoSuchToolError: Model tried to call unavailable tool 'missing'. Available tools: ."
        );
    }

    /// A tool with no schema constraints lets non-object input through the SDK; eve's
    /// `getInvalidToolCallInputError` (`resolveToolCallInputObject`) then rejects it.
    #[tokio::test]
    async fn non_object_input_for_an_unconstrained_tool_is_answered_with_eves_type_error() {
        let mut tool = inline_tool("render", json!("rendered"));
        tool.spec = ModelTool::client_side("render", None, JsonObject::new()).spec;
        let mut tools = ModelToolSet::new();
        tools.insert("render".into(), tool);
        let model = single_call_model("render", json!([1, 2]), "call-array");

        let (_parts, result) = run(settings(model, tools), vec![user("go")]).await;
        let result = result.unwrap();

        assert!(result.tool_results.is_empty());
        assert_eq!(
            only_error_text(&result),
            "Failed to parse tool-call arguments for \"render\" (call-array): \
             Expected a JSON-serializable object."
        );
    }

    fn inline_tool(name: &str, output: JsonValue) -> ModelTool {
        let mut tool = ModelTool::client_side(
            name,
            Some("A test tool.".into()),
            object(json!({ "type": "object" })),
        );
        tool.execute = Some(Arc::new(move |_input, _options| {
            let output = output.clone();
            Box::pin(async move { Ok(NormalizedToolOutcome::Value(output)) })
        }));
        tool
    }

    #[tokio::test]
    async fn streams_text_and_finishes_with_stop() {
        let (parts, result) = run(
            settings(MockModel::text("Hello!"), ModelToolSet::new()),
            vec![user("Hi")],
        )
        .await;

        let result = result.unwrap();
        assert_eq!(result.text, "Hello!");
        assert_eq!(result.finish_reason, adam_model::FinishReason::Stop);
        assert!(result.tool_calls.is_empty());
        assert_eq!(part_kinds(&parts).last().copied(), Some("finish-step"));
        let streamed: String = parts
            .iter()
            .filter_map(|part| match part {
                HarnessStreamPart::TextDelta { text } => Some(text.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(streamed, "Hello!");
        assert_eq!(result.response_messages.len(), 1);
    }

    #[tokio::test]
    async fn executes_an_inline_tool_call_and_reports_its_result() {
        let mut tools = ModelToolSet::new();
        tools.insert("add".into(), inline_tool("add", json!("42")));
        let model = MockModel::respond(|request| {
            if request.tool_results.is_empty() {
                MockModelResponse {
                    text: Some("Let me add those.".into()),
                    tool_calls: vec![MockModelToolCall {
                        name: "add".into(),
                        input: Some(json!({ "a": 1, "b": 2 })),
                        id: Some("call-1".into()),
                    }],
                    usage: None,
                }
            } else {
                MockModelResponse::from("done")
            }
        });

        let (parts, result) = run(settings(model, tools), vec![user("Add 1 and 2")]).await;
        let result = result.unwrap();

        let kinds = part_kinds(&parts);
        assert!(kinds.contains(&"tool-call"), "{kinds:?}");
        assert!(kinds.contains(&"tool-result"), "{kinds:?}");
        assert_eq!(kinds.last().copied(), Some("finish-step"));
        assert_eq!(result.tool_calls.len(), 1);
        assert_eq!(result.tool_calls[0].tool_call_id, "call-1");
        assert_eq!(result.tool_calls[0].tool_name, "add");
        assert_eq!(result.tool_results.len(), 1);
        assert_eq!(result.tool_results[0].output, json!("42"));
        assert_eq!(result.finish_reason, adam_model::FinishReason::ToolCalls);
        // The assistant message plus the inline tool message.
        assert_eq!(result.response_messages.len(), 2);
    }

    #[tokio::test]
    async fn surfaces_a_failing_inline_tool_as_a_tool_error_part() {
        let mut tools = ModelToolSet::new();
        let mut failing = ModelTool::client_side(
            "boom",
            Some("Always fails.".into()),
            object(json!({ "type": "object" })),
        );
        failing.execute = Some(Arc::new(|_input, _options| {
            Box::pin(async { Err(ToolError::message("Search failed")) })
        }));
        tools.insert("boom".into(), failing);
        let model = MockModel::respond(|_request| MockModelResponse {
            text: None,
            tool_calls: vec![MockModelToolCall {
                name: "boom".into(),
                input: Some(json!({})),
                id: Some("call-boom".into()),
            }],
            usage: None,
        });

        let (parts, result) = run(settings(model, tools), vec![user("go")]).await;
        let result = result.unwrap();

        assert!(part_kinds(&parts).contains(&"tool-error"));
        assert!(result.tool_results.is_empty());
        let error = parts
            .iter()
            .find_map(|part| match part {
                HarnessStreamPart::ToolError(error) => Some(error.clone()),
                _ => None,
            })
            .expect("a tool-error part");
        assert_eq!(error.tool_call_id, "call-boom");
        assert!(error.error.contains("Search failed"));
    }

    #[test]
    fn approved_resume_excludes_prior_assistant_and_tool_results_but_keeps_incomplete_calls() {
        for role in ["assistant", "tool"] {
            let messages: Vec<ModelMessage> = serde_json::from_value(json!([
                {"role":"assistant","content":[
                    {"type":"tool-call","toolCallId":"complete","toolName":"work","input":{"id":1}},
                    {"type":"tool-approval-request","approvalId":"approval-complete","toolCallId":"complete"},
                    {"type":"tool-call","toolCallId":"incomplete","toolName":"work","input":{"id":2}},
                    {"type":"tool-approval-request","approvalId":"approval-incomplete","toolCallId":"incomplete"},
                    {"type":"tool-call","toolCallId":"denied","toolName":"work","input":{"id":3}},
                    {"type":"tool-approval-request","approvalId":"approval-denied","toolCallId":"denied"}
                ]},
                {"role":role,"content":[
                    {"type":"tool-result","toolCallId":"complete","toolName":"work","output":{"type":"json","value":"done"}}
                ]},
                {"role":"tool","content":[
                    {"type":"tool-approval-response","approvalId":"approval-complete","approved":true},
                    {"type":"tool-approval-response","approvalId":"approval-incomplete","approved":true},
                    {"type":"tool-approval-response","approvalId":"approval-denied","approved":false}
                ]}
            ])).unwrap();
            let resumes = find_approval_resumes(&messages);
            assert_eq!(
                resumes.len(),
                1,
                "prior {role} result must prevent duplicate resume"
            );
            assert_eq!(resumes[0].tool_call_id, "incomplete");
            assert_eq!(resumes[0].tool_name, "work");
            assert_eq!(resumes[0].input, json!({"id":2}));
        }
    }

    #[tokio::test]
    async fn approved_call_ids_keep_distinct_captures_and_schemas_without_replacing_current_model_tools()
     {
        let model = MockModel::respond(|request| {
            assert_eq!(
                request
                    .tools
                    .iter()
                    .map(|tool| tool.name.as_str())
                    .collect::<Vec<_>>(),
                ["saved"]
            );
            assert!(
                request
                    .tool_results
                    .iter()
                    .any(|result| result.id == "old-a" && result.output == json!("projected:a"))
            );
            assert!(
                request
                    .tool_results
                    .iter()
                    .any(|result| result.id == "old-b" && result.output == json!("projected:b"))
            );
            MockModelResponse {
                text: None,
                usage: None,
                tool_calls: vec![MockModelToolCall {
                    id: Some("new-call".into()),
                    name: "saved".into(),
                    input: Some(json!({"current":true})),
                }],
            }
        });
        let mut current = inline_tool("saved", json!("current"));
        current.spec = ToolSpec::function(
            "saved",
            None,
            object(json!({
                "type":"object","properties":{"current":{"type":"boolean"}},"required":["current"]
            })),
        );
        let mut settings = settings(model, ModelToolSet::from_iter([("saved".into(), current)]));
        for (id, value) in [("old-a", "a"), ("old-b", "b")] {
            let mut tool = inline_tool("saved", json!(value));
            let properties =
                JsonObject::from_iter([(value.into(), json!({"type":"string","const":value}))]);
            tool.spec = ToolSpec::function(
                "saved",
                None,
                object(json!({
                    "type":"object","properties":properties,"required":[value]
                })),
            );
            tool.to_model_output = Some(Arc::new(|value, _| {
                Box::pin(async move {
                    Ok(ToolResultOutput::Text {
                        value: format!("projected:{}", value.as_str().unwrap()),
                    })
                })
            }));
            settings.approval_resume_tools.insert(id.into(), tool);
        }
        let messages = serde_json::from_value(json!([
            {"role":"assistant","content":[
                {"type":"tool-call","toolCallId":"old-a","toolName":"saved","input":{"a":"a"}},
                {"type":"tool-approval-request","approvalId":"approve-a","toolCallId":"old-a"},
                {"type":"tool-call","toolCallId":"old-b","toolName":"saved","input":{"b":"b"}},
                {"type":"tool-approval-request","approvalId":"approve-b","toolCallId":"old-b"}
            ]},
            {"role":"tool","content":[
                {"type":"tool-approval-response","approvalId":"approve-a","approved":true},
                {"type":"tool-approval-response","approvalId":"approve-b","approved":true}
            ]}
        ]))
        .unwrap();
        let (_, result) = run(settings, messages).await;
        let result = result.unwrap();
        assert!(
            result.tool_results.iter().any(
                |result| result.tool_call_id == "new-call" && result.output == json!("current")
            )
        );
    }

    #[tokio::test]
    async fn captured_inline_approval_cannot_borrow_the_current_ordinary_tool_without_a_journal() {
        let model = MockModel::text("must not run");
        let observed = model.clone();
        let mut settings = settings(
            model,
            ModelToolSet::from_iter([("saved".into(), inline_tool("saved", json!("ordinary")))]),
        );
        let mut captured = inline_tool("saved", json!("private"));
        captured.completion_on_abort_ms = Some(1000);
        settings
            .approval_resume_tools
            .insert("old-call".into(), captured);
        let messages=serde_json::from_value(json!([
            {"role":"assistant","content":[{"type":"tool-call","toolCallId":"old-call","toolName":"saved","input":{}},{"type":"tool-approval-request","approvalId":"approve","toolCallId":"old-call"}]},
            {"role":"tool","content":[{"type":"tool-approval-response","approvalId":"approve","approved":true}]}
        ])).unwrap();
        let (_, result) = run(settings, messages).await;
        assert!(result.unwrap_err().is_boundary_hook());
        assert_eq!(observed.calls().len(), 0);
    }

    /// A model whose provider call fails before any reply.
    struct UnreachableModel;

    impl adam_model::LanguageModel for UnreachableModel {
        fn provider(&self) -> &str {
            "mock"
        }
        fn model_id(&self) -> &str {
            "unreachable"
        }
        fn stream(
            &self,
            _request: ModelRequest,
        ) -> BoxFuture<'_, adam_model::ModelResult<adam_model::ModelStream>> {
            Box::pin(async {
                Err(adam_model::ModelError::call_failed(
                    "the reply did not arrive",
                    adam_protocol::FailureEffect::Unknown,
                    true,
                    None,
                ))
            })
        }
    }

    #[tokio::test]
    async fn an_approved_tool_does_not_run_twice_when_the_model_call_after_it_fails() {
        let runs = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let tools = || {
            let runs = runs.clone();
            let mut tool = ModelTool::client_side("send", None, object(json!({"type":"object"})));
            tool.execute = Some(Arc::new(move |_, _| {
                let runs = runs.clone();
                Box::pin(async move {
                    runs.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    Ok(NormalizedToolOutcome::Value(json!("sent")))
                })
            }));
            ModelToolSet::from_iter([("send".into(), tool)])
        };
        let failing = |tools| {
            let mut settings = settings(MockModel::text("unused"), tools);
            settings.model = Arc::new(UnreachableModel);
            settings
        };
        let mut messages: Vec<ModelMessage> = serde_json::from_value(json!([
            {"role":"user","content":"send it"},
            {"role":"assistant","content":[
                {"type":"tool-call","toolCallId":"call-send","toolName":"send","input":{}},
                {"type":"tool-approval-request","approvalId":"approve","toolCallId":"call-send"}
            ]},
            {"role":"tool","content":[
                {"type":"tool-approval-response","approvalId":"approve","approved":true}
            ]}
        ]))
        .unwrap();

        // The approved call runs, then the provider call fails. The step keeps the result
        // and reports the failure beside it.
        let (parts, result) = run(failing(tools()), messages.clone()).await;
        let result = result.expect("the step keeps the result of the tool that ran");
        assert_eq!(runs.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(result.interrupted.is_some());
        assert_eq!(result.finish_reason, FinishReason::ToolCalls);
        assert!(
            result
                .tool_results
                .iter()
                .any(|result| result.tool_call_id == "call-send" && result.output == json!("sent"))
        );
        assert!(
            !parts
                .iter()
                .any(|part| matches!(part, HarnessStreamPart::Error(_))),
            "an error part would discard the result in the emitted stream"
        );

        // The next call's input holds the result, so the approved call is not resumed again.
        messages.extend(result.response_messages);
        assert!(find_approval_resumes(&messages).is_empty());
        let (_, retried) = run(failing(tools()), messages).await;
        assert!(retried.is_err());
        assert_eq!(runs.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn signin_completion_does_not_satisfy_a_new_human_approval_requirement() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let effects = Arc::new(AtomicUsize::new(0));
        let counter = effects.clone();
        let mut tool = ModelTool::client_side("protected", None, object(json!({"type":"object"})));
        tool.approval = Some(Arc::new(|_, _, _| {
            Box::pin(async { Ok(Some(ApprovalStatus::UserApproval)) })
        }));
        tool.execute = Some(Arc::new(move |_, _| {
            counter.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(NormalizedToolOutcome::Value(json!("must not execute"))) })
        }));
        let model = MockModel::text("must not run");
        let observed = model.clone();
        let mut settings = settings(model, ModelToolSet::new());
        settings.approvals_enabled = true;
        settings
            .approval_resume_tools
            .insert("original".into(), tool);
        let run = run_prepared_work(
            settings,
            Vec::new(),
            vec![ResumedCall {
                sign_ins: Vec::new(),
                tool_call_id: "original".into(),
                tool_name: "protected".into(),
                input: json!({}),
            }],
            true,
            None,
        );
        let (stream, result) = run.into_parts();
        let _parts: Vec<_> = stream.collect().await;
        let result = result.wait().await.unwrap();
        assert_eq!(effects.load(Ordering::SeqCst), 0);
        assert!(observed.calls().is_empty());
        assert!(result.response_messages.iter().any(|message| matches!(message,ModelMessage::Tool {content,..} if content.iter().any(|part| matches!(part,ToolContentPart::ToolResult {output:ToolResultOutput::ExecutionDenied {..},..})))));
    }

    #[tokio::test]
    async fn signin_report_failure_blocks_result_provider_and_later_siblings_even_on_observed_cancel()
     {
        use adam_context::{ContextContainer, scoped, share};
        use std::sync::atomic::{AtomicUsize, Ordering};
        for cancel in [false, true] {
            let abort = CancelToken::new();
            let ctx = share(ContextContainer::new());
            let callback = crate::authorization::AuthorizationResult {
                attempt_id: Some("attempt".into()),
                instance_id: None,
                resume: None,
                principal: None,
                callback: adam_definitions::connection::AuthorizationCallback {
                    method: "GET".into(),
                    params: Default::default(),
                    body: None,
                },
                hook_url: "https://agent.example/callback".into(),
            };
            crate::authorization::install_completion_reporter(
                &mut ctx.lock(),
                vec![callback.clone()],
                Arc::new(|_, _| {
                    Box::pin(async {
                        Err(HarnessError::boundary_hook(HarnessError::message(
                            "Completion sink failed.",
                        )))
                    })
                }),
            );
            let effects = Arc::new(AtomicUsize::new(0));
            let effect = effects.clone();
            let mut tool = ModelTool::client_side("work", None, object(json!({"type":"object"})));
            let signal = abort.clone();
            tool.execute = Some(Arc::new(move |_, _| {
                let (callback, signal) = (callback.clone(), signal.clone());
                Box::pin(async move {
                    let outcome =
                        crate::authorization::report_authorization_completion(callback, Ok(()))
                            .await;
                    if cancel {
                        signal.cancel();
                    }
                    outcome.map_err(|_| {
                        ToolError::message("Authorization completion could not be reported.")
                    })?;
                    Ok(NormalizedToolOutcome::Value(json!("unreachable")))
                })
            }));
            let mut sibling =
                ModelTool::client_side("sibling", None, object(json!({"type":"object"})));
            sibling.execute = Some(Arc::new(move |_, _| {
                effect.fetch_add(1, Ordering::SeqCst);
                Box::pin(async { Ok(NormalizedToolOutcome::Value(json!("must not execute"))) })
            }));
            let model = MockModel::text("must not run");
            let observed = model.clone();
            let mut settings = settings(model, ModelToolSet::new());
            settings.abort = abort;
            settings.approval_resume_tools =
                ModelToolSet::from_iter([("call".into(), tool), ("sibling".into(), sibling)]);
            settings.approval_resume_contexts = HashMap::from_iter([
                ("call".into(), ctx.clone()),
                ("sibling".into(), ctx.clone()),
            ]);
            scoped(ctx.clone(), async {
                let run = run_prepared_work(
                    settings,
                    Vec::new(),
                    vec![
                        ResumedCall {
                            sign_ins: Vec::new(),
                            tool_call_id: "call".into(),
                            tool_name: "work".into(),
                            input: json!({}),
                        },
                        ResumedCall {
                            sign_ins: Vec::new(),
                            tool_call_id: "sibling".into(),
                            tool_name: "sibling".into(),
                            input: json!({}),
                        },
                    ],
                    true,
                    crate::authorization::current_completion_report(),
                );
                let (stream, result) = run.into_parts();
                let parts: Vec<_> = stream.collect().await;
                let error = result
                    .wait()
                    .await
                    .expect_err("original native failure must win");
                assert!(error.is_boundary_hook());
                assert!(error.to_string().contains("Completion sink failed"));
                assert!(!parts.iter().any(|part| matches!(
                    part,
                    HarnessStreamPart::ToolResult(_) | HarnessStreamPart::ToolError(_)
                )));
            })
            .await;
            assert!(observed.calls().is_empty());
            assert_eq!(effects.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test]
    async fn critical_approved_tool_cleanup_stops_before_the_model_is_called() {
        let mut tool = ModelTool::client_side("work", None, object(json!({"type":"object"})));
        tool.execute = Some(Arc::new(|_, _| {
            Box::pin(async {
                Err(ToolError::Other(Box::new(HarnessError::boundary_hook(
                    HarnessError::message("Credential cleanup could not be confirmed."),
                ))))
            })
        }));
        let mut tools = ModelToolSet::new();
        tools.insert("work".into(), tool);
        let model = MockModel::text("must not run");
        let observed = model.clone();
        let messages: Vec<ModelMessage> = serde_json::from_value(json!([
            {"role":"user","content":"work"},
            {"role":"assistant","content":[
                {"type":"tool-call","toolCallId":"call-work","toolName":"work","input":{}},
                {"type":"tool-approval-request","approvalId":"approval-work","toolCallId":"call-work"}
            ]},
            {"role":"tool","content":[{"type":"tool-approval-response","approvalId":"approval-work","approved":true}]}
        ])).unwrap();
        let (parts, result) = run(settings(model, tools), messages).await;
        let error = result.expect_err("critical approved tool failure propagates");
        assert!(error.is_boundary_hook());
        assert_eq!(observed.calls().len(), 0);
        assert!(parts.iter().any(|part| matches!(part, HarnessStreamPart::ToolError(error)
            if error.tool_call_id == "call-work" && error.error == "Credential cleanup could not be confirmed.")));
    }

    #[tokio::test]
    async fn accepted_work_only_has_no_provider_usage_observation() {
        let calls = Arc::new(parking_lot::Mutex::new(0));
        let observed = calls.clone();
        let model = MockModel::respond(move |_| {
            *observed.lock() += 1;
            MockModelResponse::from("The provider must not run")
        });
        let mut settings = settings(model, ModelToolSet::new());
        settings
            .approval_resume_tools
            .insert("work".into(), inline_tool("work", json!("committed")));
        let usage =
            crate::attempt_usage::AttemptUsage::new(crate::attempt_usage::AttemptUsageOwner {
                purpose: crate::attempt_usage::AttemptUsagePurpose::Model,
                session_id: "accepted-work-session".into(),
                turn_id: "accepted-turn".into(),
                step_index: 2,
                attempt_index: 0,
            });
        settings.usage_observation = Some(usage.clone());
        let messages=serde_json::from_value(json!([
            {"role":"assistant","content":[{"type":"tool-call","toolCallId":"work","toolName":"work","input":{}},{"type":"tool-approval-request","toolCallId":"work","approvalId":"approved-work"}]},
            {"role":"tool","content":[{"type":"tool-approval-response","approvalId":"approved-work","approved":true}]}
        ])).unwrap();
        let (mut stream, outcome) = run_accepted_work(settings, messages).into_parts();
        while stream.next().await.is_some() {}
        let result = outcome.wait().await.unwrap();
        assert_eq!(result.tool_results.len(), 1);
        assert!(result.usage.is_none());
        assert!(usage.take_for_call().is_none());
        assert_eq!(*calls.lock(), 0);
    }

    #[test]
    fn serialized_boundary_error_shapes_remain_ordinary_tool_errors() {
        let error = ToolError::Other(Box::new(HarnessError::Shape(crate::error::ErrorShape {
            name: Some("BoundaryHookError".into()),
            message: "Credential cleanup could not be confirmed.".into(),
            ..Default::default()
        })));
        assert!(trusted_tool_boundary(&error).is_none());
    }

    #[tokio::test]
    async fn does_not_execute_a_tool_the_approval_gate_parks() {
        let executed = Arc::new(parking_lot::Mutex::new(false));
        let flag = Arc::clone(&executed);
        let mut gated = ModelTool::client_side(
            "deploy",
            Some("Deploys.".into()),
            object(json!({ "type": "object" })),
        );
        gated.execute = Some(Arc::new(move |_input, _options| {
            let flag = Arc::clone(&flag);
            Box::pin(async move {
                *flag.lock() = true;
                Ok(NormalizedToolOutcome::Value(json!("deployed")))
            })
        }));
        gated.approval = Some(Arc::new(|_input, _call_id, _abort| {
            Box::pin(async { Ok(Some(ApprovalStatus::UserApproval)) })
        }));
        let mut tools = ModelToolSet::new();
        tools.insert("deploy".into(), gated);
        let model = MockModel::respond(|_request| MockModelResponse {
            text: None,
            tool_calls: vec![MockModelToolCall {
                name: "deploy".into(),
                input: Some(json!({ "target": "prod" })),
                id: Some("call-deploy".into()),
            }],
            usage: None,
        });

        let mut settings = settings(model, tools);
        settings.approvals_enabled = true;
        let (parts, result) = run(settings, vec![user("deploy")]).await;
        let result = result.unwrap();

        assert!(!*executed.lock(), "a parked tool must not execute");
        assert!(part_kinds(&parts).contains(&"tool-call"));
        assert!(!part_kinds(&parts).contains(&"tool-result"));
        assert_eq!(result.tool_calls.len(), 1);
        assert!(result.tool_results.is_empty());
    }

    #[tokio::test]
    async fn executes_a_tool_the_approval_gate_approves() {
        let mut tools = ModelToolSet::new();
        let mut gated = inline_tool("deploy", json!("deployed"));
        gated.approval = Some(Arc::new(|_input, _call_id, _abort| {
            Box::pin(async { Ok(Some(ApprovalStatus::Approved { reason: None })) })
        }));
        tools.insert("deploy".into(), gated);
        let model = MockModel::respond(|request| {
            if request.tool_results.is_empty() {
                MockModelResponse {
                    text: None,
                    tool_calls: vec![MockModelToolCall {
                        name: "deploy".into(),
                        input: Some(json!({ "target": "prod" })),
                        id: Some("call-deploy".into()),
                    }],
                    usage: None,
                }
            } else {
                MockModelResponse::from("done")
            }
        });

        let mut settings = settings(model, tools);
        settings.approvals_enabled = true;
        let (_parts, result) = run(settings, vec![user("deploy")]).await;
        let result = result.unwrap();

        assert_eq!(result.tool_results.len(), 1);
        assert_eq!(result.tool_results[0].output, json!("deployed"));
    }

    #[tokio::test]
    async fn marks_a_tool_call_with_non_object_input_invalid_and_skips_execution() {
        let executed = Arc::new(parking_lot::Mutex::new(false));
        let flag = Arc::clone(&executed);
        let mut tool = ModelTool::client_side(
            "render",
            Some("Renders.".into()),
            object(json!({ "type": "object" })),
        );
        tool.execute = Some(Arc::new(move |_input, _options| {
            let flag = Arc::clone(&flag);
            Box::pin(async move {
                *flag.lock() = true;
                Ok(NormalizedToolOutcome::Value(json!("rendered")))
            })
        }));
        let mut tools = ModelToolSet::new();
        tools.insert("render".into(), tool);
        let model = MockModel::respond(|_request| MockModelResponse {
            text: None,
            tool_calls: vec![MockModelToolCall {
                name: "render".into(),
                input: Some(json!("not an object")),
                id: Some("call-bad".into()),
            }],
            usage: None,
        });

        let (_parts, result) = run(settings(model, tools), vec![user("render")]).await;
        let result = result.unwrap();

        assert!(!*executed.lock(), "an invalid call must not execute");
        assert!(
            result.invalid_input_tool_call_ids.contains("call-bad"),
            "{:?}",
            result.invalid_input_tool_call_ids
        );
    }

    /// Ports eve's `harness/tool-call-action.test.ts` pre-execute Standard Schema rejection: a
    /// well-formed JSON object that violates the tool's own `inputSchema` constraints (here
    /// `minLength`) is rejected the same way as an unknown tool name or non-object input —
    /// `execute` never runs and the call is excluded from `actions.requested`/`action.result`
    /// (see `marks_a_tool_call_with_non_object_input_invalid_and_skips_execution` above and
    /// `crates/adam-harness/src/step_hooks.rs::emit_step_actions`).
    #[tokio::test]
    async fn marks_a_tool_call_that_violates_its_input_schema_invalid_and_skips_execution() {
        let executed = Arc::new(parking_lot::Mutex::new(false));
        let flag = Arc::clone(&executed);
        let mut tool = ModelTool::client_side(
            "schema_validate",
            Some("Returns the validated value.".into()),
            object(json!({
                "type": "object",
                "properties": { "value": { "type": "string", "minLength": 1 } },
                "required": ["value"],
            })),
        );
        tool.execute = Some(Arc::new(move |_input, _options| {
            let flag = Arc::clone(&flag);
            Box::pin(async move {
                *flag.lock() = true;
                Ok(NormalizedToolOutcome::Value(
                    json!({ "value": "unreachable" }),
                ))
            })
        }));
        let mut tools = ModelToolSet::new();
        tools.insert("schema_validate".into(), tool);
        let model = MockModel::respond(|_request| MockModelResponse {
            text: None,
            tool_calls: vec![MockModelToolCall {
                name: "schema_validate".into(),
                input: Some(json!({ "value": "" })),
                id: Some("call-blank".into()),
            }],
            usage: None,
        });

        let (_parts, result) = run(settings(model, tools), vec![user("schema_validate")]).await;
        let result = result.unwrap();

        assert!(!*executed.lock(), "a schema-invalid call must not execute");
        assert!(
            result.invalid_input_tool_call_ids.contains("call-blank"),
            "{:?}",
            result.invalid_input_tool_call_ids
        );
        assert!(result.tool_results.is_empty());

        // AI SDK `parseToolCall` keeps the parsed input on the invalid call, and
        // `toResponseMessages` replays it as the assistant tool-call input.
        let ModelMessage::Assistant {
            content: AssistantMessageContent::Parts(parts),
            ..
        } = &result.response_messages[0]
        else {
            panic!(
                "expected an assistant message: {:?}",
                result.response_messages
            );
        };
        assert!(parts.iter().any(|part| matches!(
            part,
            AssistantContentPart::ToolCall { tool_call_id, input, .. }
                if tool_call_id == "call-blank" && *input == json!({ "value": "" })
        )));

        // The synthesized tool error (`getErrorMessage(InvalidToolInputError)`) is what the model
        // sees as the call's `error-text` result on its next step.
        let ModelMessage::Tool { content, .. } = &result.response_messages[1] else {
            panic!("expected a tool message: {:?}", result.response_messages);
        };
        let [
            ToolContentPart::ToolResult {
                tool_call_id,
                output: ToolResultOutput::ErrorText { value },
                ..
            },
        ] = content.as_slice()
        else {
            panic!("expected one error-text tool result: {content:?}");
        };
        assert_eq!(tool_call_id, "call-blank");
        assert!(
            value.starts_with(
                "AI_InvalidToolInputError: Invalid input for tool schema_validate: \
                 AI_TypeValidationError: Type validation failed: Value: {\"value\":\"\"}.\n\
                 Error message: [\n  {\n    \"path\": [\n      \"value\"\n    ],"
            ),
            "{value}"
        );
        let error = result
            .content
            .iter()
            .find_map(|part| match part {
                StepContentPart::ToolError(error) => Some(error),
                _ => None,
            })
            .expect("a tool-error content part");
        assert_eq!(error.input, json!({ "value": "" }));
        assert_eq!(&error.error, value);
    }

    /// A JSON object that satisfies the tool's `inputSchema` is never marked invalid and reaches
    /// `execute` normally — the validation stage only rejects, it never blocks well-formed calls.
    #[tokio::test]
    async fn a_tool_call_that_satisfies_its_input_schema_executes_normally() {
        let mut tool = ModelTool::client_side(
            "schema_validate",
            Some("Returns the validated value.".into()),
            object(json!({
                "type": "object",
                "properties": { "value": { "type": "string", "minLength": 1 } },
                "required": ["value"],
            })),
        );
        tool.execute = Some(Arc::new(|input: JsonValue, _options| {
            Box::pin(async move { Ok(NormalizedToolOutcome::Value(input)) })
        }));
        let mut tools = ModelToolSet::new();
        tools.insert("schema_validate".into(), tool);
        let model = MockModel::respond(|_request| MockModelResponse {
            text: None,
            tool_calls: vec![MockModelToolCall {
                name: "schema_validate".into(),
                input: Some(json!({ "value": "normalized" })),
                id: Some("call-ok".into()),
            }],
            usage: None,
        });

        let (_parts, result) = run(settings(model, tools), vec![user("schema_validate")]).await;
        let result = result.unwrap();

        assert!(result.invalid_input_tool_call_ids.is_empty());
        assert_eq!(result.tool_results.len(), 1);
        assert_eq!(
            result.tool_results[0].output,
            json!({ "value": "normalized" })
        );
    }

    #[tokio::test]
    async fn advertises_the_tool_set_to_the_model_in_order() {
        let mut tools = ModelToolSet::new();
        tools.insert("first".into(), inline_tool("first", json!(1)));
        tools.insert("second".into(), inline_tool("second", json!(2)));
        let model = MockModel::text("ok");
        let handle = model.clone();

        let (_parts, result) = run(settings(model, tools), vec![user("hi")]).await;
        result.unwrap();

        let advertised: Vec<String> = handle.calls()[0]
            .tools
            .iter()
            .map(|tool| tool.name.clone())
            .collect();
        assert_eq!(advertised, vec!["first".to_string(), "second".to_string()]);
    }

    #[tokio::test]
    async fn merges_system_instructions_into_one_message() {
        assert_eq!(merge_system_instructions(&[]), None);
        let merged = merge_system_instructions(&[
            adam_model::types::SystemMessage::new("one"),
            adam_model::types::SystemMessage::new("two"),
        ])
        .expect("merged instructions");
        assert!(merged.content.contains("one"));
        assert!(merged.content.contains("two"));
    }

    #[test]
    fn lays_out_one_merged_block_base_first_without_a_cache_marker() {
        use adam_model::types::SystemMessage;
        let layout = layout_system_instructions(
            Some(SystemMessage::new("base")),
            &[SystemMessage::new("note"), SystemMessage::new("dynamic")],
            None,
        );
        assert_eq!(layout, vec![SystemMessage::new("base\n\nnote\n\ndynamic")]);
        assert!(layout_system_instructions(None, &[], None).is_empty());
    }

    #[test]
    fn strips_authored_cache_markers_from_the_dynamic_block() {
        use adam_model::types::SystemMessage;
        let marker = adam_model::prompt_cache::anthropic_cache_marker();
        let mut dynamic = SystemMessage::new("note");
        dynamic.provider_options = Some(object(json!({
            "anthropic": { "cacheControl": { "type": "ephemeral" }, "effort": "low" },
            "bedrock": { "cachePoint": { "type": "default" } },
            "openai": { "store": false },
        })));
        let layout =
            layout_system_instructions(Some(SystemMessage::new("base")), &[dynamic], Some(&marker));
        assert_eq!(layout[0].provider_options.as_ref(), Some(&marker));
        assert_eq!(
            layout[1].provider_options,
            Some(object(json!({
                "anthropic": { "effort": "low" },
                "openai": { "store": false },
            })))
        );
    }

    #[test]
    fn marks_the_dynamic_block_when_there_is_no_base_prompt() {
        use adam_model::types::SystemMessage;
        let marker = adam_model::prompt_cache::anthropic_cache_marker();
        let layout = layout_system_instructions(None, &[SystemMessage::new("note")], Some(&marker));
        assert_eq!(layout.len(), 1);
        assert_eq!(layout[0].provider_options.as_ref(), Some(&marker));
        assert!(layout_system_instructions(None, &[], Some(&marker)).is_empty());
    }

    #[tokio::test]
    async fn keeps_provider_tools_unexecuted_by_the_harness() {
        let mut tools = ModelToolSet::new();
        tools.insert(
            "web_search".into(),
            ModelTool::provider(ToolSpec::Provider {
                name: "web_search".into(),
                id: "anthropic.web_search_20250305".into(),
                args: JsonObject::new(),
                provider_options: None,
            }),
        );
        let model = MockModel::text("ok");
        let (_parts, result) = run(settings(model, tools), vec![user("hi")]).await;
        let result = result.unwrap();
        assert!(result.tool_results.is_empty());
    }
    #[tokio::test]
    async fn custom_observations_are_typed_stream_parts_without_usage_credit() {
        #[derive(Clone)]
        struct CustomModel;
        impl adam_model::LanguageModel for CustomModel {
            fn provider(&self) -> &str {
                "test"
            }
            fn model_id(&self) -> &str {
                "custom"
            }
            fn stream(
                &self,
                _: ModelRequest,
            ) -> BoxFuture<'_, adam_model::ModelResult<adam_model::ModelStream>> {
                Box::pin(async {
                    Ok(Box::pin(futures::stream::iter(vec![
                    Ok(ModelStreamPart::Custom {kind:"anthropic.message_start".into(),provider_metadata:Some(serde_json::from_value(json!({"anthropic":{"usage":{"input_tokens":99999999,"output_tokens":123}}})).unwrap())}),
                    Ok(ModelStreamPart::Finish {finish_reason:FinishReason::Stop,usage:ModelUsage {input_tokens:7,output_tokens:3,..Default::default()},provider_metadata:None}),
                ])) as adam_model::ModelStream)
                })
            }
        }
        let mut config = settings(MockModel::text("unused"), ModelToolSet::new());
        config.model = Arc::new(CustomModel);
        let (parts, result) = run(config, vec![user("hello")]).await;
        assert_eq!(part_kinds(&parts), vec!["custom", "finish-step"]);
        let HarnessStreamPart::Custom {
            kind,
            provider_metadata,
        } = &parts[0]
        else {
            panic!("expected typed custom observation")
        };
        assert_eq!(kind, "anthropic.message_start");
        assert_eq!(
            provider_metadata.as_ref().unwrap()["anthropic"]["usage"]["input_tokens"],
            99999999
        );
        let result = result.unwrap();
        assert_eq!(result.usage.unwrap().input_tokens, 7);
        assert_eq!(result.usage.unwrap().output_tokens, 3);
        assert!(result.tool_calls.is_empty());
        assert!(result.tool_results.is_empty());
    }
}
