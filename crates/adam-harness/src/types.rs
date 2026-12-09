//! Harness-facing session, step and configuration types (`harness/types.ts`).

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_context::keys::RuntimeModelReference;
use adam_context::{ContextContainer, SharedContext};
use adam_definitions::agent::ModelInstance;
use adam_definitions::agent::Reasoning;
use adam_definitions::context::CancelToken;
use adam_definitions::sandbox::SandboxBackendSessionState;
use adam_definitions::{BoxError, BoxFuture};
use adam_model::SharedModel;
use adam_protocol::{
    DeliverHookPayload, JsonObject, JsonValue, ModelMessage, RunMode, RuntimeIdentity,
    RuntimeTraceContext, SessionCapabilities, StepStartedData, StreamEventBody, TokenUsage,
    TurnStartedData,
};
use serde::{Deserialize, Serialize};

use crate::emission_state::HarnessEmissionState;
use crate::error::{HarnessError, HarnessResult};
use crate::execute_tool::HarnessToolDefinition;
use crate::history_view::{HistoryViewProjector, PreparedHistoryView};
use crate::input_request_resolution::ResolvedInputBatch;

pub use adam_protocol::{AttributedInputResponse, StepInput};

/// Serializable tool definition stored on the session: schema but no execute function.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionToolDefinition {
    pub name: String,
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_schema: Option<JsonObject>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<JsonObject>,
    #[serde(flatten)]
    pub extra: JsonObject,
}

/// Authored-key → opaque-value map stored on `session.state`.
pub type SessionStateMap = JsonObject;

/// Compaction configuration stored on the session.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactionConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_known_input_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_known_prompt_message_count: Option<usize>,
    pub recent_window_size: usize,
    pub threshold: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub threshold_percent: Option<f64>,
}

impl CompactionConfig {
    /// The config without the measured-prompt fields (`replaceSessionHistory` shape).
    pub fn without_measurements(&self) -> CompactionConfig {
        CompactionConfig {
            last_known_input_tokens: None,
            last_known_prompt_message_count: None,
            recent_window_size: self.recent_window_size,
            threshold: self.threshold,
            threshold_percent: self.threshold_percent,
        }
    }
}

/// Serializable agent configuration stored on the session.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionAgent {
    /// Optional model used only for compaction summaries; the turn model otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction_model_reference: Option<RuntimeModelReference>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning: Option<Reasoning>,
    pub system: String,
    #[serde(default)]
    pub tools: Vec<SessionToolDefinition>,
    /// Concrete model selection; absent for a dynamic-only agent until a resolver selects one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_reference: Option<RuntimeModelReference>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dynamic_model: Option<bool>,
}

/// Token limits stored on one durable session.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionLimits {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_input_tokens_per_session: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_output_tokens_per_session: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_token_cost_usd_per_session: Option<f64>,
}

/// Serializable session state passed between harness and runtime.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HarnessSession {
    pub agent: SessionAgent,
    pub compaction: CompactionConfig,
    pub continuation_token: String,
    #[serde(default)]
    pub history: crate::session_history::SessionHistory,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limits: Option<SessionLimits>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<JsonObject>,
    /// Root user-facing session of the dispatch chain; absent for a top-level session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_session_id: Option<String>,
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sandbox_state: Option<SandboxBackendSessionState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<SessionStateMap>,
    /// Framework task that owns this durable session, when present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
}

impl HarnessSession {
    /// Reads one state entry.
    pub fn state_value(&self, key: &str) -> Option<&JsonValue> {
        self.state.as_ref().and_then(|state| state.get(key))
    }
    /// Returns a copy with `state` replaced; an empty map becomes `None` (eve drops the key).
    pub fn with_state(&self, state: Option<SessionStateMap>) -> HarnessSession {
        HarnessSession {
            state: normalize_state(state),
            ..self.clone()
        }
    }
    /// Returns a copy with one state entry written.
    pub fn with_state_entry(&self, key: &str, value: JsonValue) -> HarnessSession {
        let mut state = self.state.clone().unwrap_or_default();
        state.insert(key.to_string(), value);
        HarnessSession {
            state: Some(state),
            ..self.clone()
        }
    }
    /// Returns a copy with one state entry removed (no copy when absent).
    pub fn without_state_entry(&self, key: &str) -> HarnessSession {
        match &self.state {
            Some(state) if state.contains_key(key) => {
                let mut state = state.clone();
                state.remove(key);
                self.with_state(Some(state))
            }
            _ => self.clone(),
        }
    }
    pub fn with_history(
        &self,
        history: impl Into<crate::session_history::SessionHistory>,
    ) -> HarnessSession {
        HarnessSession {
            history: history.into(),
            ..self.clone()
        }
    }
}

/// Lets the framework session provider read this session's durable state map
/// (`context/providers/session.ts`).
impl adam_context::session_provider::SessionStateAccess for HarnessSession {
    fn state(&self) -> Option<&JsonObject> {
        self.state.as_ref()
    }
}

/// Lets `context/run-step.ts`'s provider engine carry the session through one step result.
impl adam_context::provider::StepResultLike<HarnessSession> for StepResult {
    fn session(&self) -> &HarnessSession {
        &self.session
    }
    fn with_session(mut self, session: HarnessSession) -> Self {
        self.session = session;
        self
    }
}

/// `Object.keys(state).length > 0 ? state : undefined`.
pub fn normalize_state(state: Option<SessionStateMap>) -> Option<SessionStateMap> {
    match state {
        Some(state) if !state.is_empty() => Some(state),
        _ => None,
    }
}

/// Reads one entry from an optional state map.
pub fn state_entry<'a>(state: Option<&'a SessionStateMap>, key: &str) -> Option<&'a JsonValue> {
    state.and_then(|state| state.get(key))
}

/// Writes one entry into an optional state map.
pub fn write_state_entry(
    state: Option<&SessionStateMap>,
    key: &str,
    value: JsonValue,
) -> SessionStateMap {
    let mut next = state.cloned().unwrap_or_default();
    next.insert(key.to_string(), value);
    next
}

/// Removes one entry from an optional state map, dropping the map when it becomes empty.
pub fn remove_state_entry(state: Option<&SessionStateMap>, key: &str) -> Option<SessionStateMap> {
    let mut next = state.cloned()?;
    next.remove(key);
    normalize_state(Some(next))
}

pub fn require_session_model_reference(
    session: &HarnessSession,
) -> HarnessResult<RuntimeModelReference> {
    session.agent.model_reference.clone().ok_or_else(|| {
        HarnessError::message("Expected a concrete model selection for the active model call.")
    })
}

/// Terminal result indicating the conversation is finished.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StepDone {
    pub output: JsonValue,
    /// Marks a terminal turn that failed (routes to a delegating parent as an error result).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_error: Option<bool>,
}

impl StepDone {
    pub fn output(output: impl Into<JsonValue>) -> Self {
        StepDone {
            output: output.into(),
            is_error: None,
        }
    }
    pub fn error(output: impl Into<JsonValue>) -> Self {
        StepDone {
            output: output.into(),
            is_error: Some(true),
        }
    }
}

/// The harness's instruction to the runtime about what to do next.
///
/// - `Continue` means "call the step again immediately" (tool loop continuation).
/// - `Park` means "wait for the next user message."
/// - `Done` means "the conversation is finished."
#[derive(Clone, Debug, PartialEq)]
pub enum StepNext {
    Continue,
    Park,
    Done(StepDone),
}

impl StepNext {
    pub fn is_park(&self) -> bool {
        matches!(self, StepNext::Park)
    }
    pub fn is_continue(&self) -> bool {
        matches!(self, StepNext::Continue)
    }
}

/// User-facing answer produced when a conversation turn settles.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SettledTurn {
    pub output: JsonValue,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_error: Option<bool>,
    /// Filled by the durable turn step before the answer crosses the park boundary.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<TokenUsage>,
    /// False for an interim settlement reported while this turn's own background tasks are
    /// still working (the caller is notified later, when they finish); omitted callers default
    /// to eve's final-settlement behaviour (`true`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notify_caller: Option<bool>,
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// A durable task started by a background tool and awaiting the parent commit barrier.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StartedBackgroundTask {
    /// A message reached a running task; it must not release the task readiness barrier again.
    #[serde(default, skip_serializing_if = "is_false")]
    pub reference: bool,
    /// Exact native receipt withheld until the parent index is committed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub receipt: Option<adam_protocol::ActionResultData>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub call_id: Option<String>,
    pub task_inbox_token: String,
    pub task_id: String,
    pub task_run_id: String,
}

/// Result returned by one harness step invocation.
#[derive(Clone, Debug, PartialEq)]
pub struct StepResult {
    model_calls: u32,
    pub steered: bool,
    /// Background-tool effects projected onto the session that entered this step.
    pub background_task_session: Option<HarnessSession>,
    pub background_tasks: Option<Vec<StartedBackgroundTask>>,
    pub next: StepNext,
    pub session: HarnessSession,
    /// Present when a conversation turn settled with a user-facing answer.
    pub settled_turn: Option<SettledTurn>,
}

impl StepResult {
    pub fn new(next: StepNext, session: HarnessSession) -> Self {
        StepResult {
            model_calls: 1,
            steered: false,
            background_task_session: None,
            background_tasks: None,
            next,
            session,
            settled_turn: None,
        }
    }
    /// Logical provider calls performed by this native invocation, excluding retries.
    pub fn model_calls(&self) -> u32 {
        self.model_calls
    }
    pub(crate) fn without_model_call(mut self) -> Self {
        self.model_calls = 0;
        self
    }
    pub fn with_session(mut self, session: HarnessSession) -> Self {
        self.session = session;
        self
    }
    pub fn park(session: HarnessSession) -> Self {
        Self::new(StepNext::Park, session)
    }
    pub fn with_settled_turn(mut self, settled: SettledTurn) -> Self {
        self.settled_turn = Some(settled);
        self
    }
}

/// Map from tool name to its harness-owned definition.
pub type HarnessToolMap = BTreeMap<String, HarnessToolDefinition>;

/// Callback that writes one event to the event stream, optionally with the model-visible
/// messages that accompany it.
pub type HarnessEmitFn = Arc<
    dyn Fn(StreamEventBody, Option<Vec<ModelMessage>>) -> BoxFuture<'static, HarnessResult<()>>
        + Send
        + Sync,
>;

/// Unified event handler: emits to the stream, then dispatches hooks and dynamic resolvers.
pub type HandleEventFn = HarnessEmitFn;

/// Input to [`ToolLoopHarnessConfig::resolve_step_dynamic_tools`].
pub struct ResolveStepDynamicToolsInput {
    pub ctx: SharedContext,
    pub event: StepStartedData,
    pub messages: Vec<ModelMessage>,
}

/// Input to [`ToolLoopHarnessConfig::dispatch_dynamic_model_event`].
pub struct DispatchDynamicModelEventInput {
    pub ctx: SharedContext,
    pub event: StreamEventBody,
    pub messages: Vec<ModelMessage>,
}

/// Runtime preparation after model selection and the committed step boundary, before tools.
pub struct PrepareDynamicDefinitionsInput {
    pub ctx: SharedContext,
    pub step: StepStartedData,
    pub messages: Vec<ModelMessage>,
}
pub type PrepareDynamicDefinitionsFn = Arc<
    dyn Fn(PrepareDynamicDefinitionsInput) -> BoxFuture<'static, HarnessResult<()>> + Send + Sync,
>;

/// Restores current runtime resources for an approval request's originating turn.
pub type PrepareApprovalTurnFn = Arc<
    dyn Fn(SharedContext, TurnStartedData) -> BoxFuture<'static, HarnessResult<()>> + Send + Sync,
>;

pub type ResolveStepDynamicToolsFn = Arc<
    dyn Fn(ResolveStepDynamicToolsInput) -> BoxFuture<'static, HarnessResult<()>> + Send + Sync,
>;
pub type DispatchDynamicModelEventFn = Arc<
    dyn Fn(DispatchDynamicModelEventInput) -> BoxFuture<'static, HarnessResult<()>> + Send + Sync,
>;
/// Resolves a runtime model reference (plus a live provider instance description when a dynamic
/// resolver returned one) to a language model.
pub type ResolveModelFn = Arc<
    dyn Fn(
            RuntimeModelReference,
            Option<ModelInstance>,
        ) -> BoxFuture<'static, HarnessResult<SharedModel>>
        + Send
        + Sync,
>;
/// Messages appended after a compaction (`onCompaction`). A failure propagates out of the step
/// as-is, never as a model failure (eve lets the callback's throw reject the step).
pub type OnCompactionFn = Arc<dyn Fn() -> HarnessResult<Vec<ModelMessage>> + Send + Sync>;
/// Builds the model-visible delegation tools for the active dynamic subagent selections
/// (`buildDynamicSubagentTools`); supplied by the session layer.
pub type DynamicSubagentToolsFn =
    Arc<dyn Fn(&ContextContainer) -> HarnessResult<Vec<HarnessToolDefinition>> + Send + Sync>;

/// Wall-clock and randomness the harness needs (approval deadlines, retry backoff).
pub trait HarnessClock: Send + Sync {
    /// Milliseconds since the Unix epoch.
    fn now_ms(&self) -> u64;
    fn sleep(&self, ms: u64) -> BoxFuture<'static, ()>;
    /// Uniform sample in `[0, 1)`.
    fn random_unit(&self) -> f64;
}

/// The process clock.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;

impl HarnessClock for SystemClock {
    fn now_ms(&self) -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0)
    }
    fn sleep(&self, ms: u64) -> BoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep(std::time::Duration::from_millis(ms)))
    }
    fn random_unit(&self) -> f64 {
        rand::random::<f64>()
    }
}

/// Instrumentation lifecycle hooks injected into each harness step (`SessionInstrumentation`).
///
/// Every method has a no-op default so a runtime without an instrumentation provider pays
/// nothing; `adam-instrumentation` supplies the OTel-backed implementation.
pub trait HarnessInstrumentation: Send + Sync {
    /// Records a failure on the active step scope.
    fn record_error(&self, _error: &HarnessError) {}
    /// Publishes the turn id once the preamble minted it.
    fn set_turn_id(&self, _turn_id: &str) {}
    /// Runs before `session.started`/`turn.started`; may return the trace context to stamp.
    fn prepare_preamble(
        &self,
        _input: PreparePreambleInput,
    ) -> BoxFuture<'_, HarnessResult<Option<RuntimeTraceContext>>> {
        Box::pin(async { Ok(None) })
    }
    /// Starts instrumentation for a raw delivery's channel-delivery metadata
    /// (`instrumentChannelDelivery`, the start branch). The caller runs this before
    /// [`Self::prepare_preamble`]'s turn trace is prepared, so the session trace boundary (which
    /// `channel.delivery.started` needs) exists first while the turn trace is still left for the
    /// tool loop to prepare on the park path.
    fn start_channel_deliveries(
        &self,
        _input: StartChannelDeliveriesInput,
    ) -> BoxFuture<'_, HarnessResult<()>> {
        Box::pin(async { Ok(()) })
    }
    /// Publishes resolved input batches.
    fn publish_input_resolutions(
        &self,
        _batch: &ResolvedInputBatch,
        _session_id: &str,
    ) -> BoxFuture<'_, HarnessResult<()>> {
        Box::pin(async { Ok(()) })
    }
    /// Opens one model-call attempt scope.
    fn prepare_attempt(&self, _input: PrepareAttemptInput) -> Option<Arc<dyn AttemptScope>> {
        None
    }
    /// Whether [`Self::resolve_runtime_context`] reads the full model input, so the harness only
    /// snapshots it when the trace captures content and a resolver can see it.
    fn captures_model_input(&self) -> bool {
        false
    }
    /// Telemetry runtime context for one model call (`resolveRuntimeContext`). A failure is
    /// warning-only: the harness logs it and runs the model call without runtime context.
    fn resolve_runtime_context(
        &self,
        _input: &RuntimeContextInput,
    ) -> Result<JsonObject, BoxError> {
        Ok(JsonObject::new())
    }
    /// Wraps the base emit function so every event is attributed to the active attempt.
    fn wrap_handle_event(&self, base: HarnessEmitFn, _turn_id: &str) -> HarnessEmitFn {
        base
    }
}

/// Input to [`HarnessInstrumentation::prepare_preamble`].
#[derive(Clone, Debug)]
pub struct PreparePreambleInput {
    pub sequence: u64,
    pub session_started: bool,
    pub turn_id: String,
}

/// Input to [`HarnessInstrumentation::start_channel_deliveries`].
#[derive(Clone, Debug)]
pub struct StartChannelDeliveriesInput {
    pub sequence: u64,
    pub turn_id: String,
    pub delivery: DeliverHookPayload,
}

/// Input to [`HarnessInstrumentation::prepare_attempt`].
#[derive(Clone, Debug)]
pub struct PrepareAttemptInput {
    pub attempt_index: u32,
    pub runtime_context: JsonObject,
    pub step_index: u64,
    pub turn_id: String,
}

/// Input to [`HarnessInstrumentation::resolve_runtime_context`].
#[derive(Clone, Debug)]
pub struct RuntimeContextInput {
    pub emission_state: HarnessEmissionState,
    pub instructions: Option<String>,
    pub message_count: usize,
    /// eve's `modelInput` (`{ instructions, messages }`), the final model input for this
    /// attempt. Built only when [`HarnessInstrumentation::captures_model_input`] says a resolver
    /// may read it.
    pub model_input: Option<JsonValue>,
    pub session_id: String,
}

/// One model-call attempt scope.
pub trait AttemptScope: Send + Sync {
    /// The native public start was accepted; default keeps existing implementors unchanged.
    fn start<'a>(&'a self, _model_id: &'a str) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }
    /// A native public writer cut the admitted model; custom scopes keep their prior policy.
    fn abandon(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
    fn complete(&self) -> BoxFuture<'_, ()>;
    fn fail(&self, error: &HarnessError) -> BoxFuture<'_, ()>;
    /// Telemetry options attached to the model call.
    fn telemetry(&self) -> Option<JsonObject> {
        None
    }
}

/// Whether ordinary text may answer or dismiss pending human input requests.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum InputTextPolicy {
    /// A root session may interpret a person's own message as a response.
    #[default]
    HumanResponses,
    /// Delegated session text is task input and cannot speak for the human.
    DelegatedMessages,
}

impl InputTextPolicy {
    pub(crate) fn allows_responses(self, input: Option<&StepInput>) -> bool {
        self.allows_turn_input(input) && !input.is_some_and(|input| input.text_responses_disabled)
    }

    pub(crate) fn allows_turn_input(self, input: Option<&StepInput>) -> bool {
        self == Self::HumanResponses
            && !input.is_some_and(|input| {
                input
                    .framework_message_kind
                    .is_some_and(|kind| kind.is_framework())
            })
    }
}

/// Whether a new message withdraws pending approvals or joins their existing wait.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ApprovalWaitMessagePolicy {
    /// Steering withdraws unanswered operations before the next model call.
    #[default]
    Withdraw,
    /// The runtime intentionally permits conversation while the same approval stays open.
    Join,
}

/// Dependencies injected into the tool-loop harness at construction time.
#[derive(Clone)]
pub struct ToolLoopHarnessConfig {
    /// Live authored session usage policy; absence uses the default uncached-input window.
    pub session_usage_limit: Option<adam_definitions::agent::SessionUsageLimit>,
    /// Live request policy inherited from the root and current agent configuration.
    pub agent_approval: Option<adam_definitions::approval::ApprovalPolicy>,
    /// Runtime-owned policy applied before text can resolve pending human input.
    pub input_text_policy: InputTextPolicy,
    /// Runtime-owned choice between steering and joining an existing approval wait.
    pub approval_wait_message_policy: ApprovalWaitMessagePolicy,
    pub steering: Option<CancelToken>,
    /// Cancellation signal for the active turn.
    pub abort: Option<CancelToken>,
    pub capabilities: Option<SessionCapabilities>,
    /// Clears model-message history without running a model turn.
    pub clear_only: bool,
    /// Forces one context-compaction pass without running a model turn.
    pub compact_only: bool,
    pub handle_event: Option<HandleEventFn>,
    /// Projects raw durable history before it crosses a message-bearing boundary.
    pub history_projector: Option<HistoryViewProjector>,
    /// Execution-prepared view of the history supplied to the first harness step.
    pub history_view: Option<PreparedHistoryView>,
    pub instrumentation: Option<Arc<dyn HarnessInstrumentation>>,
    pub mode: RunMode,
    pub tasks_enabled: Option<bool>,
    pub on_compaction: Option<OnCompactionFn>,
    /// Restores originating turn-scoped resources before an approval policy or replay.
    pub prepare_approval_turn: Option<PrepareApprovalTurnFn>,
    /// Resolves persisted step-scoped tools before an approval policy reads them.
    pub resolve_step_dynamic_tools: Option<ResolveStepDynamicToolsFn>,
    pub dispatch_dynamic_model_event: Option<DispatchDynamicModelEventFn>,
    pub prepare_dynamic_definitions: Option<PrepareDynamicDefinitionsFn>,
    pub resolve_model: ResolveModelFn,
    pub runtime_identity: Option<RuntimeIdentity>,
    pub tools: HarnessToolMap,
    /// Delegation tools for active dynamic subagent selections (`buildDynamicSubagentTools`).
    pub dynamic_subagent_tools: Option<DynamicSubagentToolsFn>,
    pub clock: Arc<dyn HarnessClock>,
    /// Environment label recorded on instrumentation (`NODE_ENV`).
    pub environment: String,
    /// Deployment host sent as the gateway `http-referer` attribution header
    /// (`VERCEL_PROJECT_PRODUCTION_URL || VERCEL_URL`); read from the process environment by
    /// [`ToolLoopHarnessConfig::new`].
    pub deployment_host: Option<String>,
}

/// The deployment host eve attributes gateway requests to: the production URL, else the
/// deployment URL; empty values count as unset.
pub fn deployment_host_from_env() -> Option<String> {
    ["VERCEL_PROJECT_PRODUCTION_URL", "VERCEL_URL"]
        .into_iter()
        .filter_map(|name| std::env::var(name).ok())
        .find(|value| !value.is_empty())
}

impl ToolLoopHarnessConfig {
    /// A config with the required fields set and every optional hook absent.
    pub fn new(mode: RunMode, tools: HarnessToolMap, resolve_model: ResolveModelFn) -> Self {
        ToolLoopHarnessConfig {
            session_usage_limit: None,
            agent_approval: None,
            input_text_policy: InputTextPolicy::HumanResponses,
            approval_wait_message_policy: ApprovalWaitMessagePolicy::Withdraw,
            steering: None,
            abort: None,
            capabilities: None,
            clear_only: false,
            compact_only: false,
            handle_event: None,
            history_projector: None,
            history_view: None,
            instrumentation: None,
            mode,
            tasks_enabled: None,
            on_compaction: None,
            prepare_approval_turn: None,
            resolve_step_dynamic_tools: None,
            dispatch_dynamic_model_event: None,
            prepare_dynamic_definitions: None,
            resolve_model,
            runtime_identity: None,
            tools,
            dynamic_subagent_tools: None,
            clock: Arc::new(SystemClock),
            environment: "unknown".into(),
            deployment_host: deployment_host_from_env(),
        }
    }
    /// Wraps a model resolver that returns boxed errors.
    pub fn resolve_model_fn<F, Fut>(f: F) -> ResolveModelFn
    where
        F: Fn(RuntimeModelReference, Option<ModelInstance>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<SharedModel, BoxError>> + Send + 'static,
    {
        Arc::new(move |reference, instance| {
            let fut = f(reference, instance);
            Box::pin(async move { fut.await.map_err(HarnessError::from_box) })
        })
    }
}

impl std::fmt::Debug for ToolLoopHarnessConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ToolLoopHarnessConfig")
            .field("mode", &self.mode)
            .field("clear_only", &self.clear_only)
            .field("compact_only", &self.compact_only)
            .field("tools", &self.tools.keys().collect::<Vec<_>>())
            .finish()
    }
}
