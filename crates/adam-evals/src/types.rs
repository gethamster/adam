//! Public eval types (`evals/types.ts`).

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use adam_model::evaluate::EvaluationModel;
use adam_protocol::input::InputRequest;
use adam_protocol::message::{RuntimeIdentity, RuntimeTraceContext, StreamEvent};
use adam_protocol::{JsonObject, JsonValue};
use futures::future::BoxFuture;
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

use crate::context::EvalContext;
use crate::runner::reporters::EvalReporter;

/// Lifecycle outcome of an eval-observed tool action (`EveEvalActionStatus`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ActionStatus {
    Pending,
    Completed,
    Failed,
    Rejected,
}

impl ActionStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            ActionStatus::Pending => "pending",
            ActionStatus::Completed => "completed",
            ActionStatus::Failed => "failed",
            ActionStatus::Rejected => "rejected",
        }
    }
}

impl fmt::Display for ActionStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Task lifecycle status inferred for one subagent delegation.
///
/// eve's `EveEvalSubagentCall.status` is `TaskStatus` from `tasks/types.ts`; adam's lives in
/// `adam-protocol`, so this is that same type under the eval-facing name.
pub use adam_protocol::task::TaskStatus as SubagentStatus;

/// One tool call extracted from the captured stream, pairing the `actions.requested`
/// request with its matching `action.result` (`EveEvalToolCall`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolCall {
    /// Authored tool name (e.g. `"get_weather"`).
    pub name: String,
    /// Tool input as requested by the model.
    pub input: JsonObject,
    /// Tool output from the matching `action.result`; `None` when the call never resolved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<JsonValue>,
    /// Whether the request is unresolved, completed, failed, or user-rejected.
    pub status: ActionStatus,
    /// Zero-based index of the turn the call happened in.
    pub turn_index: usize,
    /// Owning session id, when the runner knows it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
}

/// One subagent delegation extracted from the captured stream (`EveEvalSubagentCall`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubagentCall {
    /// Runtime-action call id joining this delegation's lifecycle events, when observed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub call_id: Option<String>,
    /// Durable child session id for local and remote workflow delegations.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_session_id: Option<String>,
    pub name: String,
    /// Remote agent URL for remote delegations (`subagent.called` remote metadata).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_url: Option<String>,
    /// Output from the matching `subagent.completed`; `None` when the call never completed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<JsonValue>,
    pub status: SubagentStatus,
    pub turn_index: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
}

/// Execution facts the runner extracts from a completed session's stream (`EveEvalDerivedFacts`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DerivedFacts {
    pub tool_calls: Vec<ToolCall>,
    pub tool_call_count: usize,
    pub subagent_calls: Vec<SubagentCall>,
    pub subagent_call_count: usize,
    /// Every HITL input request raised during the run (`input.requested`).
    pub input_requests: Vec<InputRequest>,
    /// True when the run ended parked on unanswered HITL input requests.
    pub parked: bool,
    pub message_count: usize,
    pub reasoning_block_count: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_code: Option<String>,
}

/// Captured event stream and facts for one session involved in an eval (`EveEvalSessionResult`).
#[derive(Clone, Debug, PartialEq)]
pub struct EvalSessionResult {
    pub derived: DerivedFacts,
    pub events: Vec<StreamEvent>,
    pub primary: bool,
    pub session_id: Option<String>,
    pub state: Option<adam_client::types::ClientSessionState>,
    /// Distinct trace contexts observed for this session, in stream order.
    pub trace_contexts: Vec<RuntimeTraceContext>,
}

/// Trace context attributed to one session involved in an eval (`EveEvalTraceContext`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EvalTraceContext {
    pub trace_id: String,
    pub span_id: String,
    pub trace_flags: u32,
    pub primary: bool,
    pub session_id: String,
}

/// How a turn or run ended (`"completed" | "failed" | "waiting"`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EvalOutcome {
    Completed,
    Failed,
    Waiting,
}

impl EvalOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            EvalOutcome::Completed => "completed",
            EvalOutcome::Failed => "failed",
            EvalOutcome::Waiting => "waiting",
        }
    }
}

impl fmt::Display for EvalOutcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Full result of executing one eval against an adam agent (`EveEvalTaskResult`).
#[derive(Clone, Debug, PartialEq)]
pub struct EvalTaskResult {
    /// The final turn's structured data when present, otherwise its last assistant message.
    pub output: JsonValue,
    /// The agent's last assistant message, or `None` when none was produced.
    pub final_message: Option<String>,
    pub session_id: Option<String>,
    pub status: EvalOutcome,
    pub events: Vec<StreamEvent>,
    /// Lines written through `t.log` while the eval ran.
    pub logs: Vec<String>,
    pub derived: DerivedFacts,
    /// Per-session event streams captured while executing this eval.
    pub sessions: Vec<EvalSessionResult>,
    /// Runtime identity captured from the `session.started` stream event.
    pub runtime_identity: Option<RuntimeIdentity>,
    /// Distinct trace contexts observed across every captured session.
    pub trace_contexts: Vec<EvalTraceContext>,
}

impl Default for EvalTaskResult {
    fn default() -> Self {
        Self {
            output: JsonValue::Null,
            final_message: None,
            session_id: None,
            status: EvalOutcome::Completed,
            events: Vec::new(),
            logs: Vec::new(),
            derived: DerivedFacts::default(),
            sessions: Vec::new(),
            runtime_identity: None,
            trace_contexts: Vec::new(),
        }
    }
}

// ---------------------------------------------------------------------------
// Assertions
// ---------------------------------------------------------------------------

/// How a failing assertion affects the verdict (`AssertionSeverity`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AssertionSeverity {
    Gate,
    Soft,
}

impl AssertionSeverity {
    pub fn as_str(self) -> &'static str {
        match self {
            AssertionSeverity::Gate => "gate",
            AssertionSeverity::Soft => "soft",
        }
    }
}

impl fmt::Display for AssertionSeverity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A rich value-assertion evaluation (`AssertionEvaluation`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct AssertionEvaluation {
    /// Normalized 0–1 score.
    pub score: f64,
    /// Concise human-readable reason, shown when the assertion fails.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// Structured diagnostic evidence retained by artifacts and reporters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<JsonObject>,
}

impl AssertionEvaluation {
    pub fn pass() -> Self {
        Self {
            score: 1.0,
            message: None,
            metadata: None,
        }
    }

    pub fn fail(message: impl Into<String>) -> Self {
        Self {
            score: 0.0,
            message: Some(message.into()),
            metadata: None,
        }
    }

    pub fn with_metadata(mut self, metadata: JsonObject) -> Self {
        self.metadata = Some(metadata);
        self
    }
}

type ValueEvaluator =
    Arc<dyn Fn(JsonValue) -> BoxFuture<'static, AssertionEvaluation> + Send + Sync>;

/// A value-level assertion produced by the builders in [`crate::expect`] and applied to an
/// explicit value via `t.check(value, assertion)` (`Assertion`).
///
/// The chainable `gate`/`soft`/`at_least` return a new assertion with the severity or
/// threshold overridden.
#[derive(Clone)]
pub struct Assertion {
    pub name: String,
    pub severity: AssertionSeverity,
    /// Minimum passing score. `None` on a soft assertion = tracked only.
    pub threshold: Option<f64>,
    evaluator: ValueEvaluator,
}

impl fmt::Debug for Assertion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Assertion")
            .field("name", &self.name)
            .field("severity", &self.severity)
            .field("threshold", &self.threshold)
            .finish_non_exhaustive()
    }
}

impl Assertion {
    pub fn new(
        name: impl Into<String>,
        severity: AssertionSeverity,
        threshold: Option<f64>,
        evaluator: ValueEvaluator,
    ) -> Self {
        Self {
            name: name.into(),
            severity,
            threshold,
            evaluator,
        }
    }

    /// The rich evaluation used by `t.check` and `t.require`.
    pub async fn evaluate(&self, value: JsonValue) -> AssertionEvaluation {
        (self.evaluator)(value).await
    }

    /// The numeric score of [`Assertion::evaluate`].
    pub async fn score(&self, value: JsonValue) -> f64 {
        self.evaluate(value).await.score
    }

    pub fn gate(&self, threshold: Option<f64>) -> Assertion {
        Assertion {
            severity: AssertionSeverity::Gate,
            threshold,
            ..self.clone()
        }
    }

    pub fn soft(&self, threshold: Option<f64>) -> Assertion {
        Assertion {
            severity: AssertionSeverity::Soft,
            threshold,
            ..self.clone()
        }
    }

    pub fn at_least(&self, threshold: f64) -> Assertion {
        Assertion {
            severity: AssertionSeverity::Soft,
            threshold: Some(threshold),
            ..self.clone()
        }
    }
}

/// Handle to a recorded assertion, returned by every `t` assertion method
/// (`AssertionHandle`). Chain `gate`/`soft`/`at_least` to override the recorded severity or
/// threshold and `label` to distinguish repeated assertion families.
#[derive(Clone)]
pub struct AssertionHandle {
    pub(crate) collector: Arc<crate::assertions::collector::AssertionCollector>,
    pub(crate) index: usize,
}

impl fmt::Debug for AssertionHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AssertionHandle")
            .field("index", &self.index)
            .finish_non_exhaustive()
    }
}

impl AssertionHandle {
    pub fn gate(&self, threshold: Option<f64>) -> &Self {
        self.collector
            .set_severity(self.index, AssertionSeverity::Gate, threshold);
        self
    }

    pub fn soft(&self, threshold: Option<f64>) -> &Self {
        self.collector
            .set_severity(self.index, AssertionSeverity::Soft, threshold);
        self
    }

    pub fn at_least(&self, threshold: f64) -> &Self {
        self.collector
            .set_severity(self.index, AssertionSeverity::Soft, Some(threshold));
        self
    }

    /// Adds a stable human-readable label to this recorded assertion.
    pub fn label(&self, label: &str) -> &Self {
        self.collector.set_label(self.index, label);
        self
    }
}

/// The recorded outcome of one assertion (`AssertionResult`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AssertionResult {
    pub name: String,
    pub score: f64,
    pub severity: AssertionSeverity,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub threshold: Option<f64>,
    pub passed: bool,
    /// Human-readable failure detail, shown in console output and artifacts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<JsonObject>,
}

// ---------------------------------------------------------------------------
// Judge (LLM-as-judge)
// ---------------------------------------------------------------------------

/// Evaluation settings used only for scoring, independently of the agent under test
/// (`EveEvalJudgeConfig`).
#[derive(Clone, Debug, Default)]
pub struct EvalJudgeConfig {
    /// Evaluation model. Defaults to the shared evaluation default.
    pub model: Option<EvaluationModel>,
    /// Provider options forwarded to the evaluation model.
    pub model_options: Option<JsonObject>,
}

/// JSON content accepted as evaluation state, instructions, or rubric descriptions
/// (`JudgeInput`).
pub type JudgeInput = JsonValue;

/// A boolean judgment, ordered rubric, or categorical judgment with an expected option
/// (`JudgeQuestion`).
#[derive(Clone, Debug, PartialEq)]
pub enum JudgeQuestion {
    Boolean {
        instructions: JudgeInput,
        /// Descriptions of what `true` and `false` mean.
        criteria: Option<BooleanCriteria>,
    },
    Score {
        instructions: JudgeInput,
        /// Ordered rubric rungs; the score is `answer / (criteria.len() - 1)`.
        criteria: Vec<Option<JudgeInput>>,
    },
    Choice {
        instructions: JudgeInput,
        criteria: IndexMap<String, Option<JudgeInput>>,
        expected: String,
    },
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct BooleanCriteria {
    pub r#true: Option<JudgeInput>,
    pub r#false: Option<JudgeInput>,
}

impl JudgeQuestion {
    pub fn boolean(instructions: impl Into<String>) -> Self {
        JudgeQuestion::Boolean {
            instructions: JsonValue::String(instructions.into()),
            criteria: None,
        }
    }

    pub fn type_name(&self) -> &'static str {
        match self {
            JudgeQuestion::Boolean { .. } => "boolean",
            JudgeQuestion::Score { .. } => "score",
            JudgeQuestion::Choice { .. } => "choice",
        }
    }
}

/// Named judgments evaluated together against one shared state (`JudgeBatch`).
#[derive(Clone, Debug, Default)]
pub struct JudgeBatch {
    /// Replaces the default `{ input, output }` state when supplied.
    pub state: Option<JudgeInput>,
    pub questions: IndexMap<String, JudgeQuestion>,
}

/// Per-call settings that override the resolved eval/project judge settings (`JudgeOpts`).
#[derive(Clone, Debug, Default)]
pub struct JudgeOpts {
    /// JSON value to grade instead of the latest settled turn's assistant message.
    pub on: Option<JsonValue>,
    pub model: Option<EvaluationModel>,
    pub model_options: Option<JsonObject>,
}

// ---------------------------------------------------------------------------
// Target
// ---------------------------------------------------------------------------

/// `"local"` for a server the runner starts, `"remote"` for a deployed instance.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TargetKind {
    Local,
    Remote,
}

impl TargetKind {
    pub fn as_str(self) -> &'static str {
        match self {
            TargetKind::Local => "local",
            TargetKind::Remote => "remote",
        }
    }
}

impl fmt::Display for TargetKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TargetCapabilities {
    pub dev_routes: bool,
}

/// Describes the adam server an eval runs against (`EveEvalTarget`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Target {
    pub kind: TargetKind,
    /// Base HTTP URL the eval client connects to.
    pub url: String,
    pub capabilities: TargetCapabilities,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleDispatchResult {
    pub schedule_id: String,
    pub session_ids: Vec<String>,
}

// ---------------------------------------------------------------------------
// Eval definition types
// ---------------------------------------------------------------------------

/// The test body of one eval: `async fn(EvalContext) -> Result<(), EvalAbort>`.
pub type EvalTestFn =
    Arc<dyn Fn(EvalContext) -> BoxFuture<'static, Result<(), EvalAbort>> + Send + Sync>;

/// How an eval's `test(t)` body ended other than by returning `Ok(())`.
///
/// Rust has no exceptions, so eve's thrown `EvalSkipped` / `EvalRequirementFailed` / arbitrary
/// error become the three variants here; `?` on any `std::error::Error` produces
/// [`EvalAbort::Failed`], mirroring eve's "the test body threw" path.
#[derive(Debug)]
pub enum EvalAbort {
    /// `t.skip(reason)`.
    Skipped(String),
    /// A recorded `require*` gate failed; the partial run still reports.
    RequirementFailed,
    /// The test body failed (a thrown error in eve).
    Failed(String),
}

impl fmt::Display for EvalAbort {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            EvalAbort::Skipped(reason) => write!(f, "{reason}"),
            EvalAbort::RequirementFailed => f.write_str("A required eval assertion failed."),
            EvalAbort::Failed(message) => f.write_str(message),
        }
    }
}

// Deliberately NOT `impl std::error::Error for EvalAbort`: the blanket conversion below relies
// on `EvalAbort` staying outside that trait (the same trick `anyhow::Error` uses).
impl<E: std::error::Error + Send + Sync + 'static> From<E> for EvalAbort {
    fn from(error: E) -> Self {
        EvalAbort::Failed(error.to_string())
    }
}

impl EvalAbort {
    pub fn failed(message: impl Into<String>) -> Self {
        EvalAbort::Failed(message.into())
    }

    /// Converts an `anyhow::Error`, which is deliberately outside `std::error::Error` and so is
    /// not covered by the blanket conversion above.
    pub fn from_anyhow(error: anyhow::Error) -> Self {
        EvalAbort::Failed(format!("{error:#}"))
    }
}

/// Full eval input passed to [`crate::define_eval()`] (`EveEvalInput`).
///
/// Each eval file is one or more cases: an imperative `test(t)` function that drives the agent
/// and asserts on what it produced. Eval identity is derived from the file path, so authors do
/// not specify an `id` or `name`.
#[derive(Clone)]
pub struct EvalInput {
    pub description: Option<String>,
    /// Judge model for this eval's `t.judge(...)` assertions.
    pub judge: Option<EvalJudgeConfig>,
    pub timeout_ms: Option<u64>,
    /// Used by `--tag` filtering.
    pub tags: Vec<String>,
    pub metadata: JsonObject,
    pub reporters: Vec<Arc<dyn EvalReporter>>,
    /// Imperative interaction-and-assertion script.
    pub test: EvalTestFn,
}

impl fmt::Debug for EvalInput {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EvalInput")
            .field("description", &self.description)
            .field("judge", &self.judge)
            .field("timeout_ms", &self.timeout_ms)
            .field("tags", &self.tags)
            .field("metadata", &self.metadata)
            .field("reporters", &self.reporters.len())
            .finish_non_exhaustive()
    }
}

impl EvalInput {
    pub fn new(test: EvalTestFn) -> Self {
        Self {
            description: None,
            judge: None,
            timeout_ms: None,
            tags: Vec::new(),
            metadata: JsonObject::new(),
            reporters: Vec::new(),
            test,
        }
    }
}

/// The value returned by [`crate::define_eval()`]: an [`EvalInput`] that has been validated and
/// branded. Discovery stamps the path-derived id onto it to produce a full [`Eval`].
#[derive(Clone, Debug)]
pub struct EvalDefinition {
    pub input: EvalInput,
}

/// Validated eval consumed by the runner and reporters. The `id` is the path-derived slug
/// attached by discovery (`evals/weather.eval.rs` → `"weather"`); a file with several
/// `#[adam::eval]` functions derives `<file-id>/<fn name>` ids.
#[derive(Clone, Debug)]
pub struct Eval {
    pub id: String,
    pub definition: EvalDefinition,
}

impl std::ops::Deref for Eval {
    type Target = EvalInput;
    fn deref(&self) -> &Self::Target {
        &self.definition.input
    }
}

/// Per-eval outcome computed by the runner (`EveEvalVerdict`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EvalVerdict {
    /// No execution error, every gate held, every soft threshold met.
    Passed,
    /// A gate assertion failed or execution errored (timeout, transport, thrown task).
    Failed,
    /// Every gate held but a soft assertion fell below its threshold.
    Scored,
    /// The test body intentionally called `t.skip(reason)`.
    Skipped,
}

impl EvalVerdict {
    pub fn as_str(self) -> &'static str {
        match self {
            EvalVerdict::Passed => "passed",
            EvalVerdict::Failed => "failed",
            EvalVerdict::Scored => "scored",
            EvalVerdict::Skipped => "skipped",
        }
    }
}

impl fmt::Display for EvalVerdict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Result of executing and asserting one eval (`EveEvalResult`).
#[derive(Clone, Debug)]
pub struct EvalResult {
    pub id: String,
    pub result: EvalTaskResult,
    /// Every assertion recorded by the eval's `test(t)`, in record order.
    pub assertions: Vec<AssertionResult>,
    pub verdict: EvalVerdict,
    pub error: Option<String>,
    /// Why the eval intentionally skipped, present only for a `Skipped` verdict.
    pub skip_reason: Option<String>,
    pub started_at: String,
    pub completed_at: String,
}

/// Aggregated outcome of one `adam eval` run (`EveEvalRunSummary`).
#[derive(Clone, Debug)]
pub struct EvalRunSummary {
    pub target: Target,
    pub results: Vec<EvalResult>,
    pub started_at: String,
    pub completed_at: String,
    pub passed: usize,
    pub failed: usize,
    pub scored: usize,
    pub skipped: usize,
    /// The execution-error subset of `failed`.
    pub errored: usize,
}

// ---------------------------------------------------------------------------
// Eval run configuration
// ---------------------------------------------------------------------------

/// Opaque value returned by [`EvalConfigInput::setup`], shared with every eval's
/// `t.context::<T>()` and passed back to [`EvalConfigInput::teardown`] (eve's untyped
/// `context`).
pub type EvalSharedContext = Arc<dyn std::any::Any + Send + Sync>;

/// Run-wide setup callback, run once before the first eval starts
/// (`defineEvalConfig({ setup })`).
pub type EvalSetupFn =
    Arc<dyn Fn() -> BoxFuture<'static, Result<Option<EvalSharedContext>, EvalAbort>> + Send + Sync>;

/// Run-wide teardown callback, always run after the run finishes, even when `setup` or the run
/// itself failed (`defineEvalConfig({ teardown })`).
pub type EvalTeardownFn = Arc<
    dyn Fn(Option<EvalSharedContext>) -> BoxFuture<'static, Result<(), EvalAbort>> + Send + Sync,
>;

/// Wraps a plain `Fn() -> impl Future<Output = Result<V, EvalAbort>>` into an [`EvalSetupFn`],
/// boxing the resolved value as an [`EvalSharedContext`] (`adam::eval_config!`'s `setup` key).
pub fn eval_setup<F, Fut, V>(setup: F) -> EvalSetupFn
where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<V, EvalAbort>> + Send + 'static,
    V: Send + Sync + 'static,
{
    Arc::new(
        move || -> BoxFuture<'static, Result<Option<EvalSharedContext>, EvalAbort>> {
            let future = setup();
            Box::pin(async move {
                let value = future.await?;
                Ok(Some(Arc::new(value) as EvalSharedContext))
            })
        },
    )
}

/// Wraps a plain `Fn(Option<EvalSharedContext>) -> impl Future<Output = Result<(), EvalAbort>>`
/// into an [`EvalTeardownFn`] (`adam::eval_config!`'s `teardown` key).
pub fn eval_teardown<F, Fut>(teardown: F) -> EvalTeardownFn
where
    F: Fn(Option<EvalSharedContext>) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<(), EvalAbort>> + Send + 'static,
{
    Arc::new(
        move |context| -> BoxFuture<'static, Result<(), EvalAbort>> { Box::pin(teardown(context)) },
    )
}

/// Run-wide eval configuration authored in `evals/evals.config.rs` (`EveEvalConfigInput`).
#[derive(Clone, Default)]
pub struct EvalConfigInput {
    /// Default judge model for `t.judge(...)` assertions across every eval.
    pub judge: Option<EvalJudgeConfig>,
    /// Reporters that observe every eval in the run. Suppressed by `--skip-report`.
    pub reporters: Vec<Arc<dyn EvalReporter>>,
    /// Default maximum number of evals executing at once; defaults to 8.
    pub max_concurrency: Option<usize>,
    /// Default per-eval timeout in milliseconds.
    pub timeout_ms: Option<u64>,
    /// Runs once before the first eval starts; its returned value is shared with every eval
    /// through `t.context::<T>()` and passed to `teardown`.
    pub setup: Option<EvalSetupFn>,
    /// Always runs after the run finishes, even when `setup` or an eval failed.
    pub teardown: Option<EvalTeardownFn>,
}

impl fmt::Debug for EvalConfigInput {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EvalConfigInput")
            .field("judge", &self.judge)
            .field("reporters", &self.reporters.len())
            .field("max_concurrency", &self.max_concurrency)
            .field("timeout_ms", &self.timeout_ms)
            .field("has_setup", &self.setup.is_some())
            .field("has_teardown", &self.teardown.is_some())
            .finish()
    }
}

/// Validated eval run configuration returned by [`crate::define_eval_config()`].
#[derive(Clone, Debug, Default)]
pub struct EvalConfig {
    pub input: EvalConfigInput,
}

impl std::ops::Deref for EvalConfig {
    type Target = EvalConfigInput;
    fn deref(&self) -> &Self::Target {
        &self.input
    }
}

/// A JSON object builder used by the reporters and artifacts.
pub(crate) fn json_map(entries: impl IntoIterator<Item = (String, JsonValue)>) -> JsonObject {
    let mut map = JsonObject::new();
    for (key, value) in entries {
        map.insert(key, value);
    }
    map
}

/// Sorted string map used by the Datadog reporter's tag payloads.
pub(crate) type TagMap = BTreeMap<String, String>;

#[cfg(test)]
mod setup_teardown_tests {
    use super::*;

    struct Database(u32);

    #[tokio::test]
    async fn eval_setup_boxes_the_resolved_value_as_a_shared_context() {
        let setup = eval_setup(|| async { Ok::<_, EvalAbort>(Database(7)) });
        let context = setup().await.unwrap().unwrap();
        assert_eq!(context.downcast_ref::<Database>().unwrap().0, 7);
    }

    #[tokio::test]
    async fn eval_setup_forwards_a_failure() {
        let setup = eval_setup(|| async { Err::<Database, _>(EvalAbort::failed("boom")) });
        let error = setup().await.unwrap_err();
        assert_eq!(error.to_string(), "boom");
    }

    #[tokio::test]
    async fn eval_teardown_forwards_the_shared_context() {
        let teardown = eval_teardown(|context: Option<EvalSharedContext>| async move {
            let context = context.expect("context");
            assert_eq!(context.downcast_ref::<Database>().unwrap().0, 9);
            Ok(())
        });
        teardown(Some(Arc::new(Database(9)))).await.unwrap();
    }
}
