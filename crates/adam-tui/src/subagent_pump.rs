//! Port of eve's `cli/dev/tui/subagent-pump.ts`: the subagent child-stream subsystem.
//!
//! For every `subagent.called` on the parent stream, a parallel pump over the child session folds
//! its events into the renderer's nested subagent view ([`SubagentView`]). Extracted from the
//! runner in eve — the subsystem touches nothing but its own run state, the stream source, and the
//! [`SubagentView`] seam — and kept the same way here.
//!
//! STREAM SOURCE NOTE: eve pumps by calling `client.fetch` for one response and iterating it with
//! `readNdjsonStream`, with its own reconnect-with-backoff loop around that (100ms → 2s,
//! doubling). This port keeps exactly that structure but behind [`ChildStreamSource`]: one
//! `open()` call is one response cycle (mirroring `client.fetch` + the NDJSON iteration), and
//! [`SubagentPump`] itself owns the reconnect loop across successive calls — so a test can feed
//! canned per-call event batches (see `tests::ScriptedChildStreamSource`) the same way eve's own
//! tests script `client.fetch` with `mockResolvedValueOnce`. [`ClientChildStreamSource`] is the
//! production adapter over `adam_client::Client`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use adam_client::cancel::CancelSignal;
use adam_protocol::action_types::{RuntimeActionRequest, RuntimeActionResult};
use adam_protocol::event_dedupe::EventDeduper;
use adam_protocol::json::JsonValue;
use adam_protocol::message::{
    ActionResultData, ActionResultStatus, StreamEvent, StreamEventBody, SubagentCalledData,
};
use futures::{Stream, StreamExt};
use parking_lot::Mutex;

/// eve's `childStreamReconnectBaseDelayMs`.
const CHILD_STREAM_RECONNECT_BASE_DELAY: Duration = Duration::from_millis(100);
/// eve's `childStreamReconnectMaxDelayMs`.
const CHILD_STREAM_RECONNECT_MAX_DELAY: Duration = Duration::from_millis(2_000);

/// A boxed future returned by this module's async seams.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// The renderer's subagent surface (eve's `SubagentView`). One cohesive capability: a renderer
/// that implements it renders whole sections — header, nested steps and tools, ghost sweeps,
/// completion.
pub trait SubagentView: Send + Sync {
    /// Opens a call's section the moment its dispatch is announced.
    fn begin(&self, call_id: &str, name: &str);
    /// Keeps a receipt-returned background call mutable across parent turns.
    fn background(&self, call_id: &str);
    /// Upserts one child step (reasoning/message) section.
    fn upsert_step(&self, update: SubagentStepUpdate);
    /// Upserts one child tool row.
    fn upsert_tool(&self, update: SubagentToolUpdate);
    /// Drops a child tool row whose call never materialized.
    fn remove_tool(&self, call_id: &str, child_call_id: &str);
    /// Marks a call complete so its section collapses on `└ Done…`.
    fn complete(&self, call_id: &str, authoritative: bool);
    /// Suppresses the parent-level tool row for a child-owned call id.
    fn mark_child_tool_call_id(&self, call_id: &str);
}

/// The status a child tool call moves through (eve's `SubagentToolStatus`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SubagentToolStatus {
    /// The call is still being parsed.
    Preparing,
    /// The call needs human approval before it executes.
    ApprovalRequested,
    /// The call is executing.
    Executing,
    /// The call completed.
    Done,
    /// The call failed.
    Failed,
    /// The call was rejected.
    Rejected,
}

impl SubagentToolStatus {
    /// eve's inline `priority` table used to decide whether a later status announcement upgrades
    /// the current one.
    fn priority(self) -> u8 {
        match self {
            Self::Preparing => 0,
            Self::ApprovalRequested => 1,
            Self::Executing => 2,
            Self::Done | Self::Failed | Self::Rejected => 3,
        }
    }

    fn is_terminal(self) -> bool {
        matches!(self, Self::Done | Self::Failed | Self::Rejected)
    }
}

/// One child step (reasoning/message box) update (eve's `SubagentStepUpdate`).
#[derive(Clone, Debug, PartialEq)]
pub struct SubagentStepUpdate {
    /// The subagent call this step belongs to.
    pub call_id: String,
    /// The subagent's name, for presentation.
    pub subagent_name: String,
    /// Which section within the call this step is.
    pub section_key: u64,
    /// Accumulated reasoning text.
    pub reasoning: String,
    /// Accumulated message text.
    pub message: String,
    /// Whether the section has closed.
    pub finalized: bool,
}

/// One child tool row update (eve's `SubagentToolUpdate`).
#[derive(Clone, Debug, PartialEq)]
pub struct SubagentToolUpdate {
    /// The subagent call this tool belongs to.
    pub call_id: String,
    /// The subagent's name, for presentation.
    pub subagent_name: String,
    /// The tool call's own id, inside the child session.
    pub child_call_id: String,
    /// The tool's name.
    pub tool_name: String,
    /// The tool's input.
    pub input: JsonValue,
    /// The tool's current status.
    pub status: SubagentToolStatus,
    /// The tool's output, once it has one.
    pub output: Option<JsonValue>,
    /// The formatted failure/rejection text, once it has one.
    pub error_text: Option<String>,
}

/// What one [`ChildStreamSource::open`] response cycle can fail with.
#[derive(Clone, Debug, thiserror::Error)]
pub enum ChildStreamError {
    /// The response was not `2xx`, or had no body.
    #[error("Child stream returned {0}.")]
    Status(u16),
    /// Anything else (transport failure, malformed NDJSON, a dropped/errored body).
    #[error("{0}")]
    Other(String),
}

/// One child stream response cycle, injected so tests can feed canned events instead of driving
/// a real HTTP connection (see the module doc).
pub trait ChildStreamSource: Send + Sync {
    /// Opens (or reopens) the child stream at `path`, from `start_index`, honoring `signal`. The
    /// returned stream ends when the underlying response body closes, exactly like one
    /// `client.fetch` + NDJSON iteration in eve — [`SubagentPump`] calls this again, with a fresh
    /// `start_index`, to reconnect.
    fn open<'a>(
        &'a self,
        path: &'a str,
        start_index: i64,
        signal: CancelSignal,
    ) -> Pin<Box<dyn Stream<Item = Result<StreamEvent, ChildStreamError>> + Send + 'a>>;
}

/// eve's `streamPathAt`.
fn stream_path_at(path: &str, start_index: i64) -> String {
    if start_index == 0 {
        return path.to_string();
    }
    let separator = if path.contains('?') { '&' } else { '?' };
    format!("{path}{separator}startIndex={start_index}")
}

/// The production [`ChildStreamSource`], backed by [`adam_client::Client`].
pub struct ClientChildStreamSource {
    client: Arc<adam_client::Client>,
    sleeper: Arc<dyn adam_client::clock::Sleeper>,
}

impl ClientChildStreamSource {
    /// Builds a source over `client`, bridging `adam-tui`'s injected [`crate::env::Sleeper`] /
    /// [`crate::env::Clock`] into the `Sleeper` trait `adam_client`'s NDJSON reader expects.
    #[must_use]
    pub fn new(client: Arc<adam_client::Client>, ambient: &crate::env::Ambient) -> Self {
        Self {
            client,
            sleeper: Arc::new(SleeperAdapter {
                sleeper: ambient.sleeper.clone(),
                clock: ambient.clock.clone(),
            }),
        }
    }
}

struct SleeperAdapter {
    sleeper: Arc<dyn crate::env::Sleeper>,
    clock: Arc<dyn crate::env::Clock>,
}

#[async_trait::async_trait]
impl adam_client::clock::Sleeper for SleeperAdapter {
    async fn sleep(&self, duration: Duration) {
        self.sleeper.sleep(duration).await;
    }

    fn now_millis(&self) -> u64 {
        u64::try_from(self.clock.now_ms()).unwrap_or(0)
    }
}

impl ChildStreamSource for ClientChildStreamSource {
    fn open<'a>(
        &'a self,
        path: &'a str,
        start_index: i64,
        signal: CancelSignal,
    ) -> Pin<Box<dyn Stream<Item = Result<StreamEvent, ChildStreamError>> + Send + 'a>> {
        let path = stream_path_at(path, start_index);
        let client = self.client.clone();
        let sleeper = self.sleeper.clone();
        let opened = async move {
            let response = client
                .fetch(
                    &path,
                    adam_client::transport::Method::Get,
                    None,
                    None,
                    Some(signal.clone()),
                )
                .await
                .map_err(|error| ChildStreamError::Other(error.to_string()))?;
            if !(200..300).contains(&response.status) {
                return Err(ChildStreamError::Status(response.status));
            }
            let stream_version = adam_protocol::stream_version::read_message_stream_version(
                response.header(adam_protocol::message::EVE_STREAM_VERSION_HEADER),
            )
            .map_err(|error| ChildStreamError::Other(error.to_string()))?;
            let events = adam_client::ndjson::read_ndjson_stream(
                response.body,
                adam_client::ndjson::NdjsonOptions {
                    control_version: false,
                    idle_timeout: None,
                    stream_version,
                    signal: Some(signal),
                },
                sleeper,
            )
            .filter_map(|item| async move {
                match item {
                    Ok(adam_client::ndjson::NdjsonItem::Event(event)) => Some(Ok(event)),
                    Ok(adam_client::ndjson::NdjsonItem::LeaseEnded) => None,
                    Err(error) => Some(Err(ChildStreamError::Other(error.to_string()))),
                }
            });
            Ok::<_, ChildStreamError>(Box::pin(events)
                as Pin<Box<dyn Stream<Item = Result<StreamEvent, ChildStreamError>> + Send>>)
        };
        Box::pin(futures::stream::once(opened).flat_map(
            |result| -> Pin<Box<dyn Stream<Item = Result<StreamEvent, ChildStreamError>> + Send>> {
                match result {
                    Ok(events) => events,
                    Err(error) => Box::pin(futures::stream::once(async move {
                        Err::<StreamEvent, ChildStreamError>(error)
                    })),
                }
            },
        ))
    }
}

#[derive(Clone, Debug, Default)]
struct SubagentChildStep {
    reasoning: String,
    message: String,
    finalized: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RunStatus {
    Open,
    Provisional,
    Authoritative,
}

struct SubagentToolState {
    tool_name: String,
    input: JsonValue,
    status: SubagentToolStatus,
    output: Option<JsonValue>,
    error_text: Option<String>,
}

struct SubagentRun {
    name: String,
    child_session_id: String,
    parent_turn_id: String,
    background: bool,
    status: RunStatus,
    child_stream_path: String,
    child_stream_index: i64,
    steps: BTreeMap<u64, SubagentChildStep>,
    current_section_key: Option<u64>,
    next_section_key: u64,
    tools: BTreeMap<String, SubagentToolState>,
    seen_child_events: EventDeduper,
}

#[derive(Default)]
struct PumpState {
    task_lifecycles: HashMap<String, adam_protocol::TaskCallLifecycle>,
    runs: HashMap<String, SubagentRun>,
    pending_background_calls: HashSet<String>,
    pumps: HashMap<String, CancelSignal>,
    child_stream_indices: HashMap<String, i64>,
    active_child_calls: HashMap<String, String>,
    queued_child_calls: HashMap<String, Vec<String>>,
}

/// What `/model`-free subagent pumping is built from (eve's `SubagentPumpOptions`).
pub struct SubagentPumpOptions {
    /// Opens child stream response cycles; `None` disables pumping (state tracking, background
    /// receipts and `settleCancelledTurn` still work — only the network follower is skipped,
    /// matching eve's `client` being optional).
    pub source: Option<Arc<dyn ChildStreamSource>>,
    /// The renderer's subagent surface.
    pub view: Option<Arc<dyn SubagentView>>,
    /// Formats a failed/rejected child tool result for display.
    pub format_action_result_error: Arc<dyn Fn(&ActionResultData) -> String + Send + Sync>,
    /// Runs TUI-owned handling after a child tool result becomes visible.
    pub on_tool_completed:
        Option<Arc<dyn Fn(String, String, JsonValue) -> BoxFuture<'static, ()> + Send + Sync>>,
    /// The reconnect-loop timer.
    pub sleeper: Arc<dyn crate::env::Sleeper>,
}

/// The subagent child-stream subsystem (eve's `SubagentPump`).
pub struct SubagentPump {
    source: Option<Arc<dyn ChildStreamSource>>,
    view: Option<Arc<dyn SubagentView>>,
    format_action_result_error: Arc<dyn Fn(&ActionResultData) -> String + Send + Sync>,
    on_tool_completed:
        Option<Arc<dyn Fn(String, String, JsonValue) -> BoxFuture<'static, ()> + Send + Sync>>,
    sleeper: Arc<dyn crate::env::Sleeper>,
    state: Mutex<PumpState>,
}

/// One pending view notification, collected while a state lock is held and replayed once it is
/// released (the trait objects in [`SubagentPumpOptions`] are plain synchronous calls, but
/// calling them while holding `parking_lot::Mutex` would make a re-entrant call into the pump —
/// e.g. a view that itself calls back into `settle` — deadlock).
enum ViewCall {
    Begin(String, String),
    UpsertStep(SubagentStepUpdate),
    RemoveTool(String, String),
    MarkAndUpsertTool(String, SubagentToolUpdate),
    Complete(String, bool),
}

impl SubagentPump {
    /// Builds a pump.
    #[must_use]
    pub fn new(options: SubagentPumpOptions) -> Arc<Self> {
        Arc::new(Self {
            source: options.source,
            view: options.view,
            format_action_result_error: options.format_action_result_error,
            on_tool_completed: options.on_tool_completed,
            sleeper: options.sleeper,
            state: Mutex::new(PumpState::default()),
        })
    }

    fn dispatch(&self, calls: Vec<ViewCall>) {
        let Some(view) = &self.view else { return };
        for call in calls {
            match call {
                ViewCall::Begin(call_id, name) => view.begin(&call_id, &name),
                ViewCall::UpsertStep(update) => view.upsert_step(update),
                ViewCall::RemoveTool(call_id, child_call_id) => {
                    view.remove_tool(&call_id, &child_call_id)
                }
                ViewCall::MarkAndUpsertTool(child_call_id, update) => {
                    view.mark_child_tool_call_id(&child_call_id);
                    view.upsert_tool(update);
                }
                ViewCall::Complete(call_id, authoritative) => {
                    view.complete(&call_id, authoritative)
                }
            }
        }
    }

    /// eve's `begin`.
    pub fn begin(self: &Arc<Self>, called: &SubagentCalledData) {
        let call_id = called.call_id.clone();
        let (existed, skip_reopen) = {
            let mut state = self.state.lock();
            match state.runs.get_mut(&call_id) {
                Some(existing) => {
                    existing.name = called.name.clone();
                    (true, existing.status != RunStatus::Open)
                }
                None => {
                    let child_stream_index = state
                        .child_stream_indices
                        .get(&called.child_session_id)
                        .copied()
                        .unwrap_or(0);
                    state.runs.insert(
                        call_id.clone(),
                        SubagentRun {
                            name: called.name.clone(),
                            child_session_id: called.child_session_id.clone(),
                            parent_turn_id: called.turn_id.clone(),
                            background: false,
                            status: RunStatus::Open,
                            child_stream_path: called.child_stream_path.clone(),
                            child_stream_index,
                            steps: BTreeMap::new(),
                            current_section_key: None,
                            next_section_key: 0,
                            tools: BTreeMap::new(),
                            seen_child_events: EventDeduper::new(),
                        },
                    );
                    (false, false)
                }
            }
        };
        if let Some(view) = &self.view {
            view.mark_child_tool_call_id(&call_id);
        }
        if existed && skip_reopen {
            return;
        }
        if let Some(view) = &self.view {
            view.begin(&call_id, &called.name);
        }
        let was_pending = {
            let mut state = self.state.lock();
            state.pending_background_calls.remove(&call_id)
        };
        if was_pending {
            self.background(&call_id);
        }
        if existed {
            return;
        }
        let terminal = self.state.lock().task_lifecycles.values().any(|task| {
            task.phase == adam_protocol::TaskCallPhase::Outcome
                && task.owner_call_id == call_id
                && task.owner_turn_id == called.turn_id
                && task.session_id == called.session_id
        });
        if terminal {
            self.finalize_run(&call_id, true);
            return;
        }
        self.activate_or_queue(&call_id);
    }

    /// eve's `settle`.
    pub fn settle(self: &Arc<Self>, call_id: &str) {
        self.finalize_run(call_id, false);
    }

    /// Keeps the canonical task owner distinct from message calls that reference it.
    pub fn task_result(self: &Arc<Self>, result: &adam_protocol::ActionResultData) {
        let Some(task) = result
            .task
            .as_deref()
            .filter(|task| task.kind == "subagent" && task.matches_result(result))
        else {
            return;
        };
        {
            let mut state = self.state.lock();
            if state
                .task_lifecycles
                .get(&task.task_id)
                .is_some_and(|previous| {
                    !previous.same_task(task)
                        || previous.phase == adam_protocol::TaskCallPhase::Outcome
                        || task.phase == adam_protocol::TaskCallPhase::Receipt
                })
            {
                return;
            }
            state
                .task_lifecycles
                .insert(task.task_id.clone(), task.clone());
        }
        if task.phase == adam_protocol::TaskCallPhase::Receipt {
            self.background(&task.owner_call_id);
        } else {
            self.finalize_run(&task.owner_call_id, true);
        }
    }

    /// eve's `background`.
    pub fn background(&self, call_id: &str) {
        let mut state = self.state.lock();
        let Some(run) = state.runs.get_mut(call_id) else {
            state.pending_background_calls.insert(call_id.to_string());
            return;
        };
        run.background = true;
        if run.status == RunStatus::Authoritative {
            return;
        }
        drop(state);
        if let Some(view) = &self.view {
            view.background(call_id);
        }
    }

    /// eve's `abortAll`.
    pub fn abort_all(&self) {
        let mut state = self.state.lock();
        for signal in state.pumps.values() {
            signal.cancel();
        }
        state.pumps.clear();
        state.runs.clear();
        state.pending_background_calls.clear();
        state.task_lifecycles.clear();
        state.child_stream_indices.clear();
        state.active_child_calls.clear();
        state.queued_child_calls.clear();
    }

    /// eve's `settleCancelledTurn`.
    pub fn settle_cancelled_turn(self: &Arc<Self>, turn_id: &str) {
        let call_ids: Vec<String> = {
            let state = self.state.lock();
            state
                .runs
                .iter()
                .filter(|(_, run)| run.parent_turn_id == turn_id && !run.background)
                .map(|(call_id, _)| call_id.clone())
                .collect()
        };
        for call_id in call_ids {
            self.finalize_run(&call_id, true);
            let mut state = self.state.lock();
            if let Some(signal) = state.pumps.remove(&call_id) {
                signal.cancel();
            }
        }
    }

    fn activate_or_queue(self: &Arc<Self>, call_id: &str) {
        let should_start = {
            let mut state = self.state.lock();
            let Some(run) = state.runs.get(call_id) else {
                return;
            };
            if run.status == RunStatus::Authoritative {
                return;
            }
            let child_session_id = run.child_session_id.clone();
            match state.active_child_calls.get(&child_session_id).cloned() {
                None => {
                    let index = state
                        .child_stream_indices
                        .get(&child_session_id)
                        .copied()
                        .unwrap_or(0);
                    if let Some(run) = state.runs.get_mut(call_id) {
                        run.child_stream_index = index;
                    }
                    state
                        .active_child_calls
                        .insert(child_session_id, call_id.to_string());
                    true
                }
                Some(active) if active == call_id => false,
                Some(_) => {
                    let queue = state
                        .queued_child_calls
                        .entry(child_session_id)
                        .or_default();
                    if !queue.iter().any(|queued| queued == call_id) {
                        queue.push(call_id.to_string());
                    }
                    false
                }
            }
        };
        if should_start {
            self.start_pump(call_id.to_string());
        }
    }

    fn start_pump(self: &Arc<Self>, call_id: String) {
        if self.source.is_none() {
            return;
        }
        let signal = {
            let mut state = self.state.lock();
            if state.pumps.contains_key(&call_id) {
                return;
            }
            match state.runs.get(&call_id) {
                Some(run) if run.status != RunStatus::Authoritative => {}
                _ => return,
            }
            let signal = CancelSignal::new();
            state.pumps.insert(call_id.clone(), signal.clone());
            signal
        };
        let pump = self.clone();
        // eve's `#startPump` opens the child stream synchronously from `begin`: a runner that
        // exits right after the parent turn must still have a stream to abort.
        crate::run_loop::spawn_eager(async move {
            pump.run_pump_loop(call_id, signal).await;
        });
    }

    /// eve's `#startPump`'s reconnect loop.
    async fn run_pump_loop(self: Arc<Self>, call_id: String, signal: CancelSignal) {
        let mut reconnect_delay = CHILD_STREAM_RECONNECT_BASE_DELAY;
        let mut boundary_reached = false;
        loop {
            if signal.is_cancelled() {
                break;
            }
            let (child_stream_path, mut child_stream_index, child_session_id) = {
                let state = self.state.lock();
                match state.runs.get(&call_id) {
                    Some(run) if run.status != RunStatus::Authoritative => (
                        run.child_stream_path.clone(),
                        run.child_stream_index,
                        run.child_session_id.clone(),
                    ),
                    _ => break,
                }
            };

            let Some(source) = &self.source else { break };
            let path = stream_path_at(&child_stream_path, child_stream_index);
            let mut events = source.open(&path, child_stream_index, signal.clone());
            let mut delivered_event = false;
            loop {
                if signal.is_cancelled() {
                    return;
                }
                let Some(item) = events.next().await else {
                    break;
                };
                if signal.is_cancelled() {
                    return;
                }
                let Ok(event) = item else { break };
                delivered_event = true;
                child_stream_index += 1;
                {
                    let mut state = self.state.lock();
                    if let Some(run) = state.runs.get_mut(&call_id) {
                        run.child_stream_index = child_stream_index;
                    }
                    state
                        .child_stream_indices
                        .insert(child_session_id.clone(), child_stream_index);
                }
                self.apply_child_event(&call_id, &event).await;
                if event.is_current_turn_boundary_event() {
                    let skip_finalize = matches!(event.body, StreamEventBody::SessionWaiting(_))
                        && self.has_pending_child_approval(&call_id);
                    if skip_finalize {
                        continue;
                    }
                    self.finalize_run(&call_id, true);
                    boundary_reached = true;
                    break;
                }
            }
            if boundary_reached || signal.is_cancelled() {
                break;
            }
            reconnect_delay = if delivered_event {
                CHILD_STREAM_RECONNECT_BASE_DELAY
            } else {
                (reconnect_delay * 2).min(CHILD_STREAM_RECONNECT_MAX_DELAY)
            };
            // eve's `abortableDelay`: the reconnect backoff, cut short by cancellation.
            let sleep = self.sleeper.sleep(reconnect_delay);
            let wait_signal = signal.clone();
            let cancelled: Pin<Box<dyn Future<Output = ()> + Send>> = Box::pin(async move {
                wait_signal.cancelled().await;
            });
            futures::future::select(sleep, cancelled).await;
        }

        signal.cancel();
        let mut state = self.state.lock();
        state.pumps.remove(&call_id);
    }

    fn has_pending_child_approval(&self, call_id: &str) -> bool {
        let state = self.state.lock();
        state.runs.get(call_id).is_some_and(|run| {
            run.tools
                .values()
                .any(|tool| tool.status == SubagentToolStatus::ApprovalRequested)
        })
    }

    /// eve's `#finalizeRun`.
    fn finalize_run(self: &Arc<Self>, call_id: &str, authoritative: bool) {
        let mut calls = Vec::new();
        let mut child_session_to_release = None;
        {
            let mut state = self.state.lock();
            let Some(run) = state.runs.get_mut(call_id) else {
                return;
            };
            if run.status == RunStatus::Authoritative {
                return;
            }
            if !authoritative && run.status == RunStatus::Provisional {
                return;
            }
            run.status = if authoritative {
                RunStatus::Authoritative
            } else {
                RunStatus::Provisional
            };
            let subagent_name = run.name.clone();
            for (key, step) in &mut run.steps {
                if !step.finalized {
                    step.finalized = true;
                    calls.push(ViewCall::UpsertStep(SubagentStepUpdate {
                        call_id: call_id.to_string(),
                        subagent_name: subagent_name.clone(),
                        section_key: *key,
                        reasoning: step.reasoning.clone(),
                        message: step.message.clone(),
                        finalized: true,
                    }));
                }
            }
            run.current_section_key = None;
            for child_call_id in sweep_preparing(run) {
                calls.push(ViewCall::RemoveTool(call_id.to_string(), child_call_id));
            }
            calls.push(ViewCall::Complete(call_id.to_string(), authoritative));
            if authoritative {
                child_session_to_release = Some(run.child_session_id.clone());
            }
        }
        self.dispatch(calls);
        if let Some(child_session_id) = child_session_to_release {
            self.release_child_session(call_id, &child_session_id);
        }
    }

    /// eve's `#releaseChildSession`.
    fn release_child_session(self: &Arc<Self>, call_id: &str, child_session_id: &str) {
        let next_to_start = {
            let mut state = self.state.lock();
            let queued = state
                .queued_child_calls
                .get(child_session_id)
                .cloned()
                .unwrap_or_default();
            let mut remaining: Vec<String> =
                queued.into_iter().filter(|id| id != call_id).collect();
            if state
                .active_child_calls
                .get(child_session_id)
                .map(String::as_str)
                != Some(call_id)
            {
                if remaining.is_empty() {
                    state.queued_child_calls.remove(child_session_id);
                } else {
                    state
                        .queued_child_calls
                        .insert(child_session_id.to_string(), remaining);
                }
                return;
            }
            state.active_child_calls.remove(child_session_id);
            let mut next = None;
            while !remaining.is_empty() {
                let next_call_id = remaining.remove(0);
                let authoritative = state
                    .runs
                    .get(&next_call_id)
                    .map(|run| run.status == RunStatus::Authoritative);
                match authoritative {
                    None | Some(true) => continue,
                    Some(false) => {
                        if remaining.is_empty() {
                            state.queued_child_calls.remove(child_session_id);
                        } else {
                            state
                                .queued_child_calls
                                .insert(child_session_id.to_string(), remaining.clone());
                        }
                        let index = state
                            .child_stream_indices
                            .get(child_session_id)
                            .copied()
                            .unwrap_or(0);
                        if let Some(run) = state.runs.get_mut(&next_call_id) {
                            run.child_stream_index = index;
                        }
                        state
                            .active_child_calls
                            .insert(child_session_id.to_string(), next_call_id.clone());
                        next = Some(next_call_id);
                        break;
                    }
                }
            }
            if next.is_none() {
                state.queued_child_calls.remove(child_session_id);
            }
            next
        };
        if let Some(next_call_id) = next_to_start {
            self.start_pump(next_call_id);
        }
    }

    /// eve's `#applyChildEvent`.
    async fn apply_child_event(&self, call_id: &str, event: &StreamEvent) {
        let mut calls = Vec::new();
        let mut on_tool_completed_args: Option<(String, String, JsonValue)> = None;
        {
            let mut state = self.state.lock();
            let Some(run) = state.runs.get_mut(call_id) else {
                return;
            };
            if !run.seen_child_events.admit(event) {
                return;
            }
            if run.status == RunStatus::Provisional {
                run.status = RunStatus::Open;
                calls.push(ViewCall::Begin(call_id.to_string(), run.name.clone()));
            }
            let subagent_name = run.name.clone();

            match &event.body {
                StreamEventBody::ReasoningAppended(data) => {
                    let (key, step) = open_current_section(run);
                    step.reasoning.push_str(&data.reasoning_delta);
                    calls.push(ViewCall::UpsertStep(step_update(
                        call_id,
                        &subagent_name,
                        key,
                        step,
                    )));
                }
                StreamEventBody::ReasoningCompleted(_) => {}
                StreamEventBody::MessageAppended(data) => {
                    let (key, step) = open_current_section(run);
                    step.message.push_str(&data.message_delta);
                    calls.push(ViewCall::UpsertStep(step_update(
                        call_id,
                        &subagent_name,
                        key,
                        step,
                    )));
                }
                StreamEventBody::MessageCompleted(data) => {
                    let (key, step) = open_current_section(run);
                    if let Some(message) = &data.message
                        && step.message.is_empty()
                    {
                        step.message = message.clone();
                    }
                    step.finalized = true;
                    calls.push(ViewCall::UpsertStep(step_update(
                        call_id,
                        &subagent_name,
                        key,
                        step,
                    )));
                    run.current_section_key = None;
                }
                StreamEventBody::StepCompleted(_) => {
                    finalize_current(run, call_id, &subagent_name, &mut calls);
                    for child_call_id in sweep_preparing(run) {
                        calls.push(ViewCall::RemoveTool(call_id.to_string(), child_call_id));
                    }
                }
                StreamEventBody::ActionsRequested(data) => {
                    finalize_current(run, call_id, &subagent_name, &mut calls);
                    for action in &data.actions {
                        if let RuntimeActionRequest::ToolCall {
                            parent_call_id: None,
                            call_id: child_call_id,
                            input,
                            tool_name,
                        } = action
                        {
                            register_tool(
                                run,
                                child_call_id.clone(),
                                tool_name.clone(),
                                JsonValue::Object(input.clone()),
                                SubagentToolStatus::Executing,
                                call_id,
                                &subagent_name,
                                &mut calls,
                            );
                        }
                    }
                }
                StreamEventBody::InputRequested(data) => {
                    finalize_current(run, call_id, &subagent_name, &mut calls);
                    for request in &data.requests {
                        register_tool(
                            run,
                            request.action.call_id.clone(),
                            request.action.tool_name.clone(),
                            JsonValue::Object(request.action.input.clone()),
                            SubagentToolStatus::ApprovalRequested,
                            call_id,
                            &subagent_name,
                            &mut calls,
                        );
                    }
                }
                StreamEventBody::ActionResult(data) => {
                    if let RuntimeActionResult::ToolResult(result) = &data.result
                        && result.parent_call_id.is_none()
                        && let Some(tool) = run.tools.get_mut(&result.call_id)
                    {
                        match data.status {
                            ActionResultStatus::Completed => {
                                tool.status = SubagentToolStatus::Done;
                                tool.output = Some(result.output.clone());
                            }
                            ActionResultStatus::Failed => {
                                tool.status = SubagentToolStatus::Failed;
                                tool.error_text = Some((self.format_action_result_error)(data));
                            }
                            ActionResultStatus::Rejected => {
                                tool.status = SubagentToolStatus::Rejected;
                                tool.error_text = Some((self.format_action_result_error)(data));
                            }
                        }
                        calls.push(ViewCall::MarkAndUpsertTool(
                            result.call_id.clone(),
                            SubagentToolUpdate {
                                call_id: call_id.to_string(),
                                subagent_name: subagent_name.clone(),
                                child_call_id: result.call_id.clone(),
                                tool_name: tool.tool_name.clone(),
                                input: tool.input.clone(),
                                status: tool.status,
                                output: tool.output.clone(),
                                error_text: tool.error_text.clone(),
                            },
                        ));
                        if data.status == ActionResultStatus::Completed {
                            on_tool_completed_args = Some((
                                subagent_name.clone(),
                                tool.tool_name.clone(),
                                result.output.clone(),
                            ));
                        }
                    }
                }
                _ => {
                    // Other events (session.*, turn.*, step.started, authorization.*, …) carry no
                    // visible text — ignore, matching eve's `default` branch. Connection
                    // authorization is left to the parent runner (eve's own comment on the
                    // equivalent test).
                }
            }
        }
        self.dispatch(calls);
        if let (Some((name, tool_name, output)), Some(on_tool_completed)) =
            (on_tool_completed_args, &self.on_tool_completed)
        {
            on_tool_completed(name, tool_name, output).await;
        }
    }
}

fn sweep_preparing(run: &mut SubagentRun) -> Vec<String> {
    let stale: Vec<String> = run
        .tools
        .iter()
        .filter(|(_, tool)| tool.status == SubagentToolStatus::Preparing)
        .map(|(child_call_id, _)| child_call_id.clone())
        .collect();
    for child_call_id in &stale {
        run.tools.remove(child_call_id);
    }
    stale
}

fn open_current_section(run: &mut SubagentRun) -> (u64, &mut SubagentChildStep) {
    if run.current_section_key.is_none() {
        let key = run.next_section_key;
        run.next_section_key += 1;
        run.current_section_key = Some(key);
        run.steps.insert(key, SubagentChildStep::default());
    }
    let key = run.current_section_key.expect("just set");
    (key, run.steps.get_mut(&key).expect("section just inserted"))
}

fn finalize_current(
    run: &mut SubagentRun,
    call_id: &str,
    subagent_name: &str,
    calls: &mut Vec<ViewCall>,
) {
    let Some(key) = run.current_section_key else {
        return;
    };
    if let Some(step) = run.steps.get_mut(&key) {
        step.finalized = true;
        calls.push(ViewCall::UpsertStep(SubagentStepUpdate {
            call_id: call_id.to_string(),
            subagent_name: subagent_name.to_string(),
            section_key: key,
            reasoning: step.reasoning.clone(),
            message: step.message.clone(),
            finalized: true,
        }));
    }
    run.current_section_key = None;
}

fn step_update(
    call_id: &str,
    subagent_name: &str,
    key: u64,
    step: &SubagentChildStep,
) -> SubagentStepUpdate {
    SubagentStepUpdate {
        call_id: call_id.to_string(),
        subagent_name: subagent_name.to_string(),
        section_key: key,
        reasoning: step.reasoning.clone(),
        message: step.message.clone(),
        finalized: step.finalized,
    }
}

/// eve's `#registerChildTool`.
#[allow(clippy::too_many_arguments)]
fn register_tool(
    run: &mut SubagentRun,
    child_call_id: String,
    tool_name: String,
    input: JsonValue,
    status: SubagentToolStatus,
    call_id: &str,
    subagent_name: &str,
    calls: &mut Vec<ViewCall>,
) {
    match run.tools.get_mut(&child_call_id) {
        Some(existing) => {
            let terminal = existing.status.is_terminal();
            // Some providers announce the action before eve parks it for approval; a later
            // `approval-requested` on a non-terminal call is the live state, not a demotion, so
            // it upgrades even though its own priority tier is below `executing`. Every other
            // status only upgrades forward through the priority table.
            let is_late_approval_request =
                status == SubagentToolStatus::ApprovalRequested && !terminal;
            if is_late_approval_request || status.priority() > existing.status.priority() {
                existing.status = status;
            }
            existing.input = input;
        }
        None => {
            run.tools.insert(
                child_call_id.clone(),
                SubagentToolState {
                    tool_name,
                    input,
                    status,
                    output: None,
                    error_text: None,
                },
            );
        }
    }
    let tool = run.tools.get(&child_call_id).expect("just registered");
    calls.push(ViewCall::MarkAndUpsertTool(
        child_call_id.clone(),
        SubagentToolUpdate {
            call_id: call_id.to_string(),
            subagent_name: subagent_name.to_string(),
            child_call_id,
            tool_name: tool.tool_name.clone(),
            input: tool.input.clone(),
            status: tool.status,
            output: tool.output.clone(),
            error_text: tool.error_text.clone(),
        },
    ));
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::message::{
        ActionsRequestedData, AuthorizationCompletedData, AuthorizationOutcome,
        AuthorizationRequiredData, ReasoningAppendedData, SessionFailedData, SessionWaitingData,
        SubagentRemoteInfo, stamp_test_event,
    };
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicU64, Ordering};
    use tokio::sync::mpsc;

    fn called(call_id: &str, turn_id: &str) -> SubagentCalledData {
        SubagentCalledData {
            agent_id: None,
            call_id: call_id.to_string(),
            child_session_id: format!("child_{call_id}"),
            child_stream_path: format!("/eve/v1/children/{call_id}/stream"),
            session_id: "parent".to_string(),
            sequence: 1,
            name: "researcher".to_string(),
            remote: None,
            tool_name: "task".to_string(),
            turn_id: turn_id.to_string(),
            workflow_id: "workflow".to_string(),
        }
    }

    fn event(body: StreamEventBody, index: usize) -> StreamEvent {
        stamp_test_event(body, index)
    }

    fn reasoning(delta: &str, index: usize) -> StreamEvent {
        event(
            StreamEventBody::ReasoningAppended(ReasoningAppendedData {
                reasoning_delta: delta.to_string(),
                sequence: 1,
                step_index: 0,
                turn_id: "child-turn".to_string(),
            }),
            index,
        )
    }

    fn boundary(index: usize) -> StreamEvent {
        event(
            StreamEventBody::SessionWaiting(SessionWaitingData {
                continuation_token: "session-id".to_string(),
                wait: adam_protocol::message::NextUserMessageWait,
            }),
            index,
        )
    }

    fn failed_boundary(index: usize) -> StreamEvent {
        event(
            StreamEventBody::SessionFailed(SessionFailedData {
                code: "SESSION_FAILED".to_string(),
                details: None,
                message: "child failed".to_string(),
                session_id: "child".to_string(),
            }),
            index,
        )
    }

    fn session_completed(index: usize) -> StreamEvent {
        event(StreamEventBody::SessionCompleted, index)
    }

    async fn settle_async_work() {
        for _ in 0..12 {
            tokio::task::yield_now().await;
        }
    }

    #[derive(Default)]
    struct RecordingView {
        begin: Mutex<Vec<(String, String)>>,
        background: Mutex<Vec<String>>,
        upsert_step: Mutex<Vec<SubagentStepUpdate>>,
        upsert_tool: Mutex<Vec<SubagentToolUpdate>>,
        remove_tool: Mutex<Vec<(String, String)>>,
        complete: Mutex<Vec<(String, bool)>>,
    }
    impl SubagentView for RecordingView {
        fn begin(&self, call_id: &str, name: &str) {
            self.begin
                .lock()
                .push((call_id.to_string(), name.to_string()));
        }
        fn background(&self, call_id: &str) {
            self.background.lock().push(call_id.to_string());
        }
        fn upsert_step(&self, update: SubagentStepUpdate) {
            self.upsert_step.lock().push(update);
        }
        fn upsert_tool(&self, update: SubagentToolUpdate) {
            self.upsert_tool.lock().push(update);
        }
        fn remove_tool(&self, call_id: &str, child_call_id: &str) {
            self.remove_tool
                .lock()
                .push((call_id.to_string(), child_call_id.to_string()));
        }
        fn complete(&self, call_id: &str, authoritative: bool) {
            self.complete
                .lock()
                .push((call_id.to_string(), authoritative));
        }
        fn mark_child_tool_call_id(&self, _call_id: &str) {}
    }

    /// A [`ChildStreamSource`] fed one scripted event batch per expected `open()` call, matching
    /// eve's `mockResolvedValueOnce` chaining. A batch that never reaches a turn boundary blocks
    /// forever (mirroring an open `ReadableStream`) so `settleCancelledTurn`/`abort_all` tests can
    /// observe the signal firing instead of the stream simply ending.
    #[derive(Default)]
    struct ScriptedChildStreamSource {
        batches: Mutex<VecDeque<Vec<StreamEvent>>>,
        opened_paths: Mutex<Vec<String>>,
        opened: AtomicU64,
        signals: Mutex<Vec<CancelSignal>>,
    }
    impl ScriptedChildStreamSource {
        fn push_batch(&self, events: Vec<StreamEvent>) {
            self.batches.lock().push_back(events);
        }

        /// The `CancelSignal` passed to the most recent `open()` call, so a test can assert it is
        /// cancelled once its boundary event has been processed (eve's "aborts a cloned open
        /// child stream" cases: [`SubagentPump::run_pump_loop`] cancels this same signal whenever
        /// it exits, and [`ClientChildStreamSource`] threads it straight into the production
        /// fetch/NDJSON-read, so cancelling it here is the production-equivalent effect of eve
        /// aborting the underlying transport).
        fn last_signal(&self) -> Option<CancelSignal> {
            self.signals.lock().last().cloned()
        }
    }
    impl ChildStreamSource for ScriptedChildStreamSource {
        fn open<'a>(
            &'a self,
            path: &'a str,
            _start_index: i64,
            signal: CancelSignal,
        ) -> Pin<Box<dyn Stream<Item = Result<StreamEvent, ChildStreamError>> + Send + 'a>>
        {
            self.opened_paths.lock().push(path.to_string());
            self.opened.fetch_add(1, Ordering::SeqCst);
            self.signals.lock().push(signal.clone());
            let batch = self.batches.lock().pop_front();
            match batch {
                Some(events) => Box::pin(futures::stream::iter(
                    events.into_iter().map(Ok::<_, ChildStreamError>),
                )),
                // No scripted batch left: behave like a still-open, never-ending response —
                // resolved only by cancellation, the same role eve's `pushableChildStream` plays.
                None => Box::pin(futures::stream::once(async move {
                    signal.cancelled().await;
                    Err::<StreamEvent, ChildStreamError>(ChildStreamError::Other(
                        "aborted".to_string(),
                    ))
                })),
            }
        }
    }

    /// One connection handed back by [`PushableChildStreamSource::register`] (eve's return value
    /// from `pushableChildStream()`): a test pushes events into it independent of when `open()`
    /// is actually called, since an unbounded channel buffers sends made before a receiver exists.
    struct PushableChildStream {
        sender: mpsc::UnboundedSender<StreamEvent>,
        receiver: Mutex<Option<mpsc::UnboundedReceiver<StreamEvent>>>,
    }

    impl PushableChildStream {
        fn new() -> Arc<Self> {
            let (sender, receiver) = mpsc::unbounded_channel();
            Arc::new(Self {
                sender,
                receiver: Mutex::new(Some(receiver)),
            })
        }

        /// Delivers `event`; a no-op once the stream has ended (cancelled, or its receiver was
        /// never taken because `open()` was never called for this path).
        fn push(&self, event: StreamEvent) {
            let _ = self.sender.send(event);
        }
    }

    /// A live per-path connection a test can push into after `open()` has been called — eve's
    /// `pushableChildStream()`. Unlike [`ScriptedChildStreamSource`], the stream does not end when
    /// a scripted batch runs out: it stays "open" (mirroring an unresolved `ReadableStream`) until
    /// the test drops its sender or the `CancelSignal` passed to `open()` cancels. Needed wherever
    /// a test must observe pump state *between* `begin()` and the child stream's first event —
    /// with `ScriptedChildStreamSource`, a fully-queued batch is available the instant `open()` is
    /// called, so [`crate::run_loop::spawn_eager`]'s eager first poll would run the whole batch to
    /// completion synchronously, before the test's own next line executes; a channel that starts
    /// empty gives that first poll a genuine suspension point, matching eve's `fetch` being
    /// asynchronous.
    #[derive(Default)]
    struct PushableChildStreamSource {
        streams: Mutex<HashMap<String, Arc<PushableChildStream>>>,
        opened_paths: Mutex<Vec<String>>,
    }

    impl PushableChildStreamSource {
        /// Registers a stream at `path` a test can push events into.
        fn register(&self, path: &str) -> Arc<PushableChildStream> {
            let stream = PushableChildStream::new();
            self.streams.lock().insert(path.to_string(), stream.clone());
            stream
        }

        fn opened_paths(&self) -> Vec<String> {
            self.opened_paths.lock().clone()
        }
    }

    impl ChildStreamSource for PushableChildStreamSource {
        fn open<'a>(
            &'a self,
            path: &'a str,
            _start_index: i64,
            signal: CancelSignal,
        ) -> Pin<Box<dyn Stream<Item = Result<StreamEvent, ChildStreamError>> + Send + 'a>>
        {
            self.opened_paths.lock().push(path.to_string());
            let Some(stream) = self.streams.lock().get(path).cloned() else {
                return Box::pin(futures::stream::once(async move {
                    Err::<StreamEvent, ChildStreamError>(ChildStreamError::Other(format!(
                        "no pushable stream registered for {path}"
                    )))
                }));
            };
            let Some(receiver) = stream.receiver.lock().take() else {
                return Box::pin(futures::stream::once(async move {
                    Err::<StreamEvent, ChildStreamError>(ChildStreamError::Other(format!(
                        "stream at {path} is already open"
                    )))
                }));
            };
            Box::pin(futures::stream::unfold(
                (receiver, signal),
                |(mut receiver, signal)| async move {
                    tokio::select! {
                        biased;
                        () = signal.cancelled() => None,
                        item = receiver.recv() => item.map(|event| (Ok(event), (receiver, signal))),
                    }
                },
            ))
        }
    }

    /// A [`crate::env::Sleeper`] whose sleeps never resolve, so a reconnect-backoff wait can only
    /// end through cancellation — never through the delay itself elapsing. Needed because
    /// [`crate::env::ManualSleeper`] resolves instantly: paired with an empty-batch source, an
    /// instant sleeper lets the reconnect loop spin through a second `open()` call inside
    /// [`crate::run_loop::spawn_eager`]'s single synchronous poll, which is not what eve's
    /// fake-timer test models (`fetch` called exactly once, then never again once `abortAll()`
    /// lands). `NeverSleeper` reproduces the genuine suspension point after the first fetch that
    /// `spawn_eager` needs in order to hand off to `tokio::spawn`.
    #[derive(Debug, Clone, Copy, Default)]
    struct NeverSleeper;

    impl crate::env::Sleeper for NeverSleeper {
        fn sleep(&self, _duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
            Box::pin(futures::future::pending())
        }
    }

    fn pump(source: Arc<ScriptedChildStreamSource>, view: Arc<RecordingView>) -> Arc<SubagentPump> {
        SubagentPump::new(SubagentPumpOptions {
            source: Some(source),
            view: Some(view),
            format_action_result_error: Arc::new(|_| "failed".to_string()),
            on_tool_completed: None,
            sleeper: Arc::new(crate::env::ManualSleeper),
        })
    }

    #[tokio::test]
    async fn folds_reasoning_and_closes_the_section_on_a_boundary() {
        let source = Arc::new(ScriptedChildStreamSource::default());
        source.push_batch(vec![
            reasoning("Searching for current events", 0),
            boundary(1),
        ]);
        let view = Arc::new(RecordingView::default());
        let pump = pump(source, view.clone());

        pump.begin(&called("call-1", "turn-1"));
        settle_async_work().await;

        assert!(
            view.upsert_step
                .lock()
                .iter()
                .any(|update| update.call_id == "call-1" && !update.finalized)
        );
        assert_eq!(
            view.complete.lock().as_slice(),
            &[("call-1".to_string(), true)]
        );
        let last_step = view.upsert_step.lock().last().unwrap().clone();
        assert!(last_step.finalized);
        assert_eq!(last_step.reasoning, "Searching for current events");
    }

    #[tokio::test]
    async fn treats_a_child_failure_boundary_as_authoritative_completion() {
        let source = Arc::new(ScriptedChildStreamSource::default());
        source.push_batch(vec![failed_boundary(0)]);
        let view = Arc::new(RecordingView::default());
        let pump = pump(source, view.clone());

        pump.begin(&called("call-1", "turn-1"));
        settle_async_work().await;

        assert_eq!(
            view.complete.lock().as_slice(),
            &[("call-1".to_string(), true)]
        );
    }

    #[tokio::test]
    async fn retains_a_background_receipt_that_arrives_before_dispatch() {
        let source = Arc::new(ScriptedChildStreamSource::default());
        let view = Arc::new(RecordingView::default());
        let pump = pump(source, view.clone());

        pump.background("call-1");
        pump.begin(&called("call-1", "turn-1"));
        settle_async_work().await;

        assert_eq!(view.background.lock().as_slice(), &["call-1".to_string()]);
    }

    #[tokio::test]
    async fn cancels_only_foreground_descendants_of_the_cancelled_turn() {
        let source = Arc::new(ScriptedChildStreamSource::default());
        let view = Arc::new(RecordingView::default());
        let pump = pump(source, view.clone());

        pump.begin(&called("background-a", "turn-a"));
        pump.background("background-a");
        pump.begin(&called("background-b", "turn-b"));
        pump.background("background-b");
        pump.begin(&called("foreground-b", "turn-b"));
        settle_async_work().await;

        pump.settle_cancelled_turn("turn-b");
        settle_async_work().await;

        assert_eq!(
            view.complete.lock().as_slice(),
            &[("foreground-b".to_string(), true)]
        );
        pump.abort_all();
    }

    #[tokio::test]
    async fn resumes_from_the_prior_cursor_on_a_repeated_call() {
        let source = Arc::new(ScriptedChildStreamSource::default());
        source.push_batch(vec![boundary(0)]);
        source.push_batch(vec![
            event(
                StreamEventBody::ActionsRequested(ActionsRequestedData {
                    actions: vec![RuntimeActionRequest::ToolCall {
                        parent_call_id: None,
                        call_id: "registry-add".to_string(),
                        input: adam_protocol::json::JsonObject::new(),
                        tool_name: "registry_add".to_string(),
                    }],
                    presentation: None,
                    sequence: 1,
                    step_index: 0,
                    turn_id: "child-turn-2".to_string(),
                }),
                1,
            ),
            event(
                StreamEventBody::ActionResult(ActionResultData {
                    task: None,
                    error: None,
                    presentation: None,
                    result: RuntimeActionResult::ToolResult(
                        adam_protocol::action_types::ToolResultActionResult {
                            parent_call_id: None,
                            call_id: "registry-add".to_string(),
                            is_error: None,
                            kind: adam_protocol::action_types::ToolResultKind,
                            output: serde_json::json!({
                                "status": "needs-terminal",
                                "address": "channel/slack",
                            }),
                            tool_name: "registry_add".to_string(),
                        },
                    ),
                    sequence: 2,
                    status: ActionResultStatus::Completed,
                    step_index: 0,
                    turn_id: "child-turn-2".to_string(),
                }),
                2,
            ),
            session_completed(3),
        ]);
        let view = Arc::new(RecordingView::default());
        let called_back: Arc<Mutex<Vec<(String, String, JsonValue)>>> =
            Arc::new(Mutex::new(Vec::new()));
        let called_back_writer = called_back.clone();
        let pump = SubagentPump::new(SubagentPumpOptions {
            source: Some(source.clone()),
            view: Some(view.clone()),
            format_action_result_error: Arc::new(|_| "failed".to_string()),
            on_tool_completed: Some(Arc::new(move |name, tool, output| {
                let called_back_writer = called_back_writer.clone();
                Box::pin(async move {
                    called_back_writer.lock().push((name, tool, output));
                })
            })),
            sleeper: Arc::new(crate::env::ManualSleeper),
        });

        let mut first = called("call-1", "turn-1");
        first.child_session_id = "conversation-child".to_string();
        first.name = "self-modification__agent".to_string();
        pump.begin(&first);
        settle_async_work().await;
        assert_eq!(
            view.complete.lock().as_slice(),
            &[("call-1".to_string(), true)]
        );

        let mut second = called("call-2", "turn-2");
        second.child_session_id = "conversation-child".to_string();
        second.name = "self-modification__agent".to_string();
        pump.begin(&second);
        settle_async_work().await;

        let paths = source.opened_paths.lock().clone();
        assert_eq!(paths[0], "/eve/v1/children/call-1/stream");
        assert_eq!(paths[1], "/eve/v1/children/call-2/stream?startIndex=1");
        assert_eq!(
            called_back.lock().as_slice(),
            &[(
                "self-modification__agent".to_string(),
                "registry_add".to_string(),
                serde_json::json!({"status": "needs-terminal", "address": "channel/slack"}),
            )]
        );
    }

    #[tokio::test]
    async fn registers_a_child_tool_call_and_folds_its_result() {
        let source = Arc::new(ScriptedChildStreamSource::default());
        source.push_batch(vec![
            event(
                StreamEventBody::ActionsRequested(ActionsRequestedData {
                    actions: vec![RuntimeActionRequest::ToolCall {
                        parent_call_id: None,
                        call_id: "registry-add".to_string(),
                        input: adam_protocol::json::JsonObject::new(),
                        tool_name: "registry_add".to_string(),
                    }],
                    presentation: None,
                    sequence: 1,
                    step_index: 0,
                    turn_id: "child-turn".to_string(),
                }),
                0,
            ),
            event(
                StreamEventBody::ActionResult(ActionResultData {
                    task: None,
                    error: None,
                    presentation: None,
                    result: RuntimeActionResult::ToolResult(
                        adam_protocol::action_types::ToolResultActionResult {
                            parent_call_id: None,
                            call_id: "registry-add".to_string(),
                            is_error: None,
                            kind: adam_protocol::action_types::ToolResultKind,
                            output: JsonValue::String("needs-terminal".to_string()),
                            tool_name: "registry_add".to_string(),
                        },
                    ),
                    sequence: 2,
                    status: ActionResultStatus::Completed,
                    step_index: 0,
                    turn_id: "child-turn".to_string(),
                }),
                1,
            ),
            boundary(2),
        ]);
        let view = Arc::new(RecordingView::default());
        let called_back: Arc<Mutex<Vec<(String, String, JsonValue)>>> =
            Arc::new(Mutex::new(Vec::new()));
        let called_back_writer = called_back.clone();
        let pump = SubagentPump::new(SubagentPumpOptions {
            source: Some(source),
            view: Some(view.clone()),
            format_action_result_error: Arc::new(|_| "failed".to_string()),
            on_tool_completed: Some(Arc::new(move |name, tool, output| {
                let called_back_writer = called_back_writer.clone();
                Box::pin(async move {
                    called_back_writer.lock().push((name, tool, output));
                })
            })),
            sleeper: Arc::new(crate::env::ManualSleeper),
        });

        pump.begin(&called("call-1", "turn-1"));
        settle_async_work().await;

        let tool_updates = view.upsert_tool.lock().clone();
        assert!(
            tool_updates
                .iter()
                .any(|update| update.status == SubagentToolStatus::Done)
        );
        assert_eq!(
            called_back.lock().as_slice(),
            &[(
                "researcher".to_string(),
                "registry_add".to_string(),
                JsonValue::String("needs-terminal".to_string())
            )]
        );
    }

    /// eve's "closes live sections and stops stale child output after cancellation".
    #[tokio::test]
    async fn closes_live_sections_and_stops_stale_child_output_after_cancellation() {
        let source = Arc::new(PushableChildStreamSource::default());
        let stream = source.register("/eve/v1/children/call-1/stream");
        let view = Arc::new(RecordingView::default());
        let pump = SubagentPump::new(SubagentPumpOptions {
            source: Some(source),
            view: Some(view.clone()),
            format_action_result_error: Arc::new(|_| "failed".to_string()),
            on_tool_completed: None,
            sleeper: Arc::new(crate::env::ManualSleeper),
        });

        pump.begin(&called("call-1", "turn-1"));
        stream.push(reasoning("**Searching for current events**", 0));
        settle_async_work().await;
        assert!(
            view.upsert_step
                .lock()
                .iter()
                .any(|update| update.call_id == "call-1" && !update.finalized)
        );

        // The parent turn is cancelled: sections settle and the stream stops.
        pump.settle_cancelled_turn("turn-1");
        assert_eq!(
            view.complete.lock().as_slice(),
            &[("call-1".to_string(), true)]
        );
        assert!(
            view.upsert_step
                .lock()
                .iter()
                .any(|update| update.call_id == "call-1" && update.finalized)
        );

        // A child still flushing output after the cancel paints nothing.
        let updates_after_settle = view.upsert_step.lock().len();
        stream.push(reasoning("stale output", 1));
        settle_async_work().await;
        assert_eq!(view.upsert_step.lock().len(), updates_after_settle);

        // The parent's late `subagent.completed` fallback settles as a no-op.
        let completions = view.complete.lock().len();
        pump.settle("call-1");
        assert_eq!(view.complete.lock().len(), completions);
    }

    /// eve's "keeps the section open until the child stream reaches its own boundary".
    #[tokio::test]
    async fn keeps_the_section_open_until_the_child_stream_reaches_its_own_boundary() {
        let source = Arc::new(PushableChildStreamSource::default());
        let stream = source.register("/eve/v1/children/call-1/stream");
        let view = Arc::new(RecordingView::default());
        let pump = SubagentPump::new(SubagentPumpOptions {
            source: Some(source),
            view: Some(view.clone()),
            format_action_result_error: Arc::new(|_| "failed".to_string()),
            on_tool_completed: None,
            sleeper: Arc::new(crate::env::ManualSleeper),
        });

        pump.begin(&called("call-1", "turn-1"));
        pump.background("call-1");

        assert_eq!(view.background.lock().as_slice(), &["call-1".to_string()]);
        assert!(view.complete.lock().is_empty());

        stream.push(reasoning("still working", 0));
        stream.push(boundary(1));
        settle_async_work().await;

        assert!(
            view.upsert_step
                .lock()
                .iter()
                .any(|update| update.call_id == "call-1" && update.reasoning == "still working")
        );
        assert_eq!(
            view.complete.lock().as_slice(),
            &[("call-1".to_string(), true)]
        );
    }

    /// eve's "reopens after parent completion and upgrades at the child boundary".
    #[tokio::test]
    async fn reopens_after_parent_completion_and_upgrades_at_the_child_boundary() {
        let source = Arc::new(PushableChildStreamSource::default());
        let stream = source.register("/eve/v1/children/call-1/stream");
        let view = Arc::new(RecordingView::default());
        let pump = SubagentPump::new(SubagentPumpOptions {
            source: Some(source),
            view: Some(view.clone()),
            format_action_result_error: Arc::new(|_| "failed".to_string()),
            on_tool_completed: None,
            sleeper: Arc::new(crate::env::ManualSleeper),
        });

        pump.begin(&called("call-1", "turn-1"));
        pump.settle("call-1");
        assert_eq!(
            view.complete.lock().as_slice(),
            &[("call-1".to_string(), false)]
        );
        pump.begin(&called("call-1", "turn-1"));
        assert_eq!(view.begin.lock().len(), 1);

        stream.push(reasoning("delayed output", 0));
        stream.push(boundary(1));
        settle_async_work().await;

        assert_eq!(view.begin.lock().len(), 2);
        assert!(
            view.upsert_step
                .lock()
                .iter()
                .any(|update| update.call_id == "call-1" && update.reasoning == "delayed output")
        );
        assert_eq!(
            view.complete.lock().last(),
            Some(&("call-1".to_string(), true))
        );
    }

    /// eve's `it.each` "aborts a cloned open child stream at $type", run once per boundary type.
    async fn assert_aborts_open_child_stream_at_boundary(boundary_event: StreamEvent) {
        let source = Arc::new(ScriptedChildStreamSource::default());
        source.push_batch(vec![boundary_event]);
        let view = Arc::new(RecordingView::default());
        let pump = pump(source.clone(), view.clone());

        pump.begin(&called("call-1", "turn-1"));
        settle_async_work().await;

        assert_eq!(
            view.complete.lock().as_slice(),
            &[("call-1".to_string(), true)]
        );
        assert_eq!(source.opened.load(Ordering::SeqCst), 1);
        let signal = source.last_signal().expect("open() captured a signal");
        assert!(signal.is_cancelled());
    }

    #[tokio::test]
    async fn aborts_a_cloned_open_child_stream_at_session_waiting() {
        assert_aborts_open_child_stream_at_boundary(boundary(0)).await;
    }

    #[tokio::test]
    async fn aborts_a_cloned_open_child_stream_at_session_completed() {
        assert_aborts_open_child_stream_at_boundary(session_completed(0)).await;
    }

    #[tokio::test]
    async fn aborts_a_cloned_open_child_stream_at_session_failed() {
        assert_aborts_open_child_stream_at_boundary(failed_boundary(0)).await;
    }

    /// eve's "does not let a repeated call consume the previous call's trailing boundary".
    #[tokio::test]
    async fn does_not_let_a_repeated_call_consume_the_previous_calls_trailing_boundary() {
        let source = Arc::new(PushableChildStreamSource::default());
        let first_stream = source.register("/eve/v1/children/call-1/stream");
        let second_stream = source.register("/eve/v1/children/call-2/stream?startIndex=1");
        let view = Arc::new(RecordingView::default());
        let pump = SubagentPump::new(SubagentPumpOptions {
            source: Some(source.clone()),
            view: Some(view.clone()),
            format_action_result_error: Arc::new(|_| "failed".to_string()),
            on_tool_completed: None,
            sleeper: Arc::new(crate::env::ManualSleeper),
        });

        let mut first = called("call-1", "turn-1");
        first.child_session_id = "conversation-child".to_string();
        let mut second = called("call-2", "turn-2");
        second.child_session_id = "conversation-child".to_string();

        pump.begin(&first);
        settle_async_work().await;
        pump.settle("call-1");
        pump.begin(&second);
        settle_async_work().await;

        assert_eq!(source.opened_paths().len(), 1);

        second_stream.push(reasoning("second turn", 1));
        second_stream.push(session_completed(2));
        first_stream.push(boundary(0));
        settle_async_work().await;
        settle_async_work().await;

        assert_eq!(source.opened_paths().len(), 2);
        assert!(
            view.upsert_step
                .lock()
                .iter()
                .any(|update| update.call_id == "call-2" && update.reasoning == "second turn")
        );
        assert_eq!(
            source.opened_paths()[1],
            "/eve/v1/children/call-2/stream?startIndex=1"
        );
    }

    /// eve's "leaves connection authorization events to the parent runner".
    #[tokio::test]
    async fn leaves_connection_authorization_events_to_the_parent_runner() {
        let source = Arc::new(ScriptedChildStreamSource::default());
        source.push_batch(vec![
            event(
                StreamEventBody::AuthorizationRequired(AuthorizationRequiredData {
                    principal_identity: None,
                    principal_id: None,
                    attempt_id: None,
                    authorization: None,
                    candidate_id: None,
                    description: "Authorize stub-mcp".to_string(),
                    name: "stub-mcp".to_string(),
                    sequence: 1,
                    step_index: 0,
                    turn_id: "child-turn".to_string(),
                    webhook_url: None,
                }),
                0,
            ),
            event(
                StreamEventBody::AuthorizationCompleted(AuthorizationCompletedData {
                    attempt_id: None,
                    authorization: None,
                    candidate_id: None,
                    name: "stub-mcp".to_string(),
                    outcome: AuthorizationOutcome::Authorized,
                    reason: None,
                    sequence: 2,
                    step_index: 0,
                    turn_id: "child-turn".to_string(),
                }),
                1,
            ),
            boundary(2),
        ]);
        let view = Arc::new(RecordingView::default());
        let pump = pump(source, view.clone());

        pump.begin(&called("call-1", "turn-1"));
        settle_async_work().await;

        assert_eq!(
            view.complete.lock().as_slice(),
            &[("call-1".to_string(), true)]
        );
        assert!(view.upsert_step.lock().is_empty());
        assert!(view.upsert_tool.lock().is_empty());
    }

    /// eve's "reopens an exhausted source at its cursor without replaying output".
    #[tokio::test]
    async fn reopens_an_exhausted_source_at_its_cursor_without_replaying_output() {
        let source = Arc::new(ScriptedChildStreamSource::default());
        let first = reasoning("looked up ", 0);
        let second = reasoning("the forecast", 1);
        source.push_batch(vec![first.clone()]);
        source.push_batch(vec![first, second, boundary(2)]);
        let view = Arc::new(RecordingView::default());
        let pump = pump(source.clone(), view.clone());

        pump.begin(&called("call-1", "turn-1"));
        settle_async_work().await;
        settle_async_work().await;

        assert_eq!(
            source.opened_paths.lock().as_slice(),
            &[
                "/eve/v1/children/call-1/stream".to_string(),
                "/eve/v1/children/call-1/stream?startIndex=1".to_string(),
            ]
        );
        assert_eq!(
            view.upsert_step.lock().last().unwrap().reasoning,
            "looked up the forecast"
        );
        assert_eq!(
            view.complete.lock().as_slice(),
            &[("call-1".to_string(), true)]
        );
    }

    /// eve's "uses the parent-authored child path and never the remote URL".
    #[tokio::test]
    async fn uses_the_parent_authored_child_path_and_never_the_remote_url() {
        let source = Arc::new(ScriptedChildStreamSource::default());
        source.push_batch(vec![boundary(0)]);
        let pump = pump(source.clone(), Arc::new(RecordingView::default()));

        let mut remote_call = called("remote-call", "turn-1");
        remote_call.child_stream_path =
            "/eve/v1/session/parent/subagents/remote-call/child/stream".to_string();
        remote_call.remote = Some(SubagentRemoteInfo {
            resolver_id: None,
            url: "https://remote.example/private".to_string(),
        });

        pump.begin(&remote_call);
        settle_async_work().await;

        let paths = source.opened_paths.lock().clone();
        assert_eq!(
            paths,
            vec!["/eve/v1/session/parent/subagents/remote-call/child/stream".to_string()]
        );
        assert!(paths.iter().all(|path| !path.contains("remote.example")));
    }

    /// eve's "does not reopen after abortAll".
    #[tokio::test]
    async fn does_not_reopen_after_abort_all() {
        let source = Arc::new(ScriptedChildStreamSource::default());
        source.push_batch(vec![]);
        let view = Arc::new(RecordingView::default());
        let pump = SubagentPump::new(SubagentPumpOptions {
            source: Some(source.clone()),
            view: Some(view),
            format_action_result_error: Arc::new(|_| "failed".to_string()),
            on_tool_completed: None,
            sleeper: Arc::new(NeverSleeper),
        });

        pump.begin(&called("call-1", "turn-1"));
        settle_async_work().await;
        pump.abort_all();
        settle_async_work().await;

        assert_eq!(source.opened.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn stream_path_at_appends_start_index_once_non_zero() {
        assert_eq!(stream_path_at("/a", 0), "/a");
        assert_eq!(stream_path_at("/a", 3), "/a?startIndex=3");
        assert_eq!(stream_path_at("/a?x=1", 3), "/a?x=1&startIndex=3");
    }

    #[test]
    fn tool_status_priority_only_upgrades_forward_except_a_late_approval_request() {
        assert!(
            SubagentToolStatus::Executing.priority() > SubagentToolStatus::Preparing.priority()
        );
        assert!(SubagentToolStatus::Done.is_terminal());
        assert!(SubagentToolStatus::Failed.is_terminal());
        assert!(!SubagentToolStatus::Preparing.is_terminal());
    }
    #[tokio::test]
    async fn definitive_native_task_outcome_cannot_reopen_from_a_late_receipt_or_start() {
        for before_start in [false, true] {
            let pump = SubagentPump::new(SubagentPumpOptions {
                source: None,
                view: Some(Arc::new(RecordingView::default())),
                format_action_result_error: Arc::new(|_| "failed".into()),
                on_tool_completed: None,
                sleeper: Arc::new(crate::env::ManualSleeper),
            });
            let receipt:adam_protocol::ActionResultData=serde_json::from_value(serde_json::json!({
                "task":{"kind":"subagent","sessionId":"parent","turnId":"turn","callId":"call","taskId":"task","ownerTurnId":"turn","ownerCallId":"call","phase":"receipt"},
                "result":{"kind":"tool-result","callId":"call","toolName":"researcher","output":null},
                "turnId":"turn","stepIndex":0,"sequence":1,"status":"completed"
            })).unwrap();
            if !before_start {
                pump.begin(&called("call", "turn"));
            }
            pump.task_result(&receipt);
            let mut outcome = receipt.clone();
            outcome.task.as_mut().unwrap().phase = adam_protocol::TaskCallPhase::Outcome;
            outcome.status = adam_protocol::ActionResultStatus::Failed;
            pump.task_result(&outcome);
            if before_start {
                pump.begin(&called("call", "turn"));
            }
            assert!(matches!(
                pump.state.lock().runs["call"].status,
                RunStatus::Authoritative
            ));
            pump.task_result(&receipt);
            let mut foreign = receipt.clone();
            foreign.task.as_mut().unwrap().owner_turn_id = "foreign".into();
            pump.task_result(&foreign);
            pump.begin(&called("call", "turn"));
            assert!(matches!(
                pump.state.lock().runs["call"].status,
                RunStatus::Authoritative
            ));
            pump.abort_all();
        }
    }
}
