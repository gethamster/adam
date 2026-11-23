//! The live [`TurnSource`]: eve's runner session plumbing (`cli/dev/tui/runner.ts`
//! `#streamTurn`, `#createTUIStreamResult`, `#requestTurnCancellation`, `#recoverFailedSession`,
//! `#resetCurrentSession`) and its wire translator (`eveEventsToTUIStream`,
//! `toAgentTUIInputQuestion`, `toAgentTUIToolApprovalRequest`).
//!
//! [`ClientTurnSource`] owns one `adam-client` [`ClientSession`] at a time. The first prompt
//! creates the session (`client.sessions.create`), later prompts `send` with
//! `turnPolicy: "queue"`, and answers to parked approvals/questions go through `respond`. Every
//! turn's accepted response stream is wrapped in a [`SteeringStream`] (so mid-turn messages are
//! admitted with `turnPolicy: "steer"`) and folded by [`EveStreamTranslator`] into the
//! renderer's [`AgentTUIStreamEvent`] vocabulary, recording what the turn parked on for
//! [`TurnSource::pending_input`]. A session that fails terminally (`session.failed`, a dispatch
//! failure, or a user abort) is replaced by a fresh one on the next prompt. A definitive
//! `session_stranded` rejection instead retains the identity and pending inputs until the user
//! explicitly starts a new session.
//!
//! Against `adam dev`, the client talks to the dev supervisor's public proxy URL, which stays
//! fixed across rebuild/swap: the durable session lives in the shared store, so a structural
//! rebuild swaps the worker behind the proxy and the next send or stream reconnect lands on the
//! new generation without the TUI noticing (eve's runtime-artifact refresh has no counterpart —
//! the supervisor owns rebuilds).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use adam_client::cancel::CancelSignal;
use adam_client::client_error::ClientError;
use adam_client::open_stream::OpenStreamError;
use adam_client::session::ClientSession;
use adam_client::types::{ClientOptions, HeadersValue, SendTurnOptions, TurnPolicy};
use adam_client::{Client, ClientSessions};
use adam_protocol::action_types::{RuntimeActionRequest, RuntimeActionResult};
use adam_protocol::command_results::CancelTurnResult;
use adam_protocol::event_dedupe::EventDeduper;
use adam_protocol::input::{
    InputDisplay, InputOptionStyle, InputRequest, InputRequestKind, InputResponse,
};
use adam_protocol::message::{
    ActionResultData, ActionResultStatus, ApprovalCandidateOutcome, AuthorizationCompletedData,
    AuthorizationRequiredData, StepUsage, StreamEvent, StreamEventBody, SubagentCalledData,
};
use adam_protocol::user_content::UserContent;
use futures::StreamExt;
use parking_lot::Mutex;
use tokio::sync::Notify;

use crate::env::Sleeper;
use crate::errors::{
    FailureStreamEvent, TuiError, TuiResult, failure_key, format_failure_detail,
    format_failure_hint, format_failure_message, local_failure_hint,
};
use crate::remote_connection_probe::RemoteProbeError;
use crate::runner::{
    AgentTUIEventStream, AgentTUIInputDisplay, AgentTUIInputOption, AgentTUIInputOptionStyle,
    AgentTUIInputQuestion, AgentTUIInputResponse, AgentTUIStreamEvent, AgentTUIStreamResult,
    AgentTUIStreamUsage, AgentTUIToolApprovalRequest, PendingTurnInput, RendererFuture,
    SessionCommandStatus, TurnBoundaryEvent, TurnEndState, TurnSource,
};
use crate::steering_stream::{EventStream as SteeringEventStream, SteeringSession, SteeringStream};

/// eve's `turnCancelRetryDelayMs`.
const TURN_CANCEL_RETRY_DELAY: Duration = Duration::from_millis(250);
/// eve's `turnCancelAttempts`.
const TURN_CANCEL_ATTEMPTS: usize = 8;

/// End an identity wait when observation finishes or its stream is dropped.
struct TurnObservation(CancelSignal);

impl Drop for TurnObservation {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

/// eve's `AgentTUITurnState`: what one streamed turn observed, read by the runner once the
/// stream ends.
#[derive(Clone, Debug, Default)]
pub struct TurnState {
    /// The turn the stream is watching, once `turn.started` named it.
    pub turn_id: Option<String>,
    /// The boundary event that closed the stream, if one did.
    pub boundary_event: Option<TurnBoundaryEvent>,
    /// Whether the user abandoned the stream.
    pub aborted: bool,
    /// Whether a `session.failed` arrived.
    pub saw_session_failure: bool,
    /// Whether a cooperative cancel loop is running for this turn.
    pub cancel_in_flight: bool,
    /// Tool approvals and questions the turn parked on.
    pub pending: PendingTurnInput,
    /// Why the turn never dispatched (eve's `#streamTurn` catch), for the remote connection's
    /// `reportFailure`.
    pub dispatch_failure: Option<crate::remote_connection_probe::RemoteProbeError>,
}

/// Shared per-turn state (eve mutates one `turnState` object from the translator, the cancel
/// loop and the runner).
pub type SharedTurnState = Arc<Mutex<TurnState>>;

/// The original requests belong to a session, including while a response is being authorized.
type SharedPendingInputRequests = Arc<Mutex<Vec<InputRequest>>>;

/// The runner-side callbacks eve's `eveEventsToTUIStream` takes (`onSubagentCalled`,
/// `onSubagentBackgrounded`, `onSubagentCompleted`, `onTurnCancelled`,
/// `onConnectionAuthRequired`, `onConnectionAuthCompleted`, `onRegistryHandoff`): wire events
/// with no block of their own in the turn stream, which the runner folds into the subagent
/// pump, the connection-authorization panels and the registry-setup queue. Every method
/// defaults to a no-op.
pub trait StreamObserver: Send + Sync {
    /// Definitive native task provenance, distinct from provisional child-stream completion.
    fn task_result(&self, _result: &ActionResultData) {}

    /// `subagent.called`: a child dispatch was announced.
    fn subagent_called(&self, _called: &SubagentCalledData) {}
    /// A dispatch returned a background receipt (a `working` action result or a
    /// `subagent.completed` carrying `backgroundTask`).
    fn subagent_backgrounded(&self, _call_id: &str) {}
    /// `subagent.completed` without a background receipt.
    fn subagent_completed(&self, _call_id: &str) {}
    /// `turn.cancelled`: settle this turn's foreground subagent sections.
    fn turn_cancelled(&self, _turn_id: &str) {}
    /// `authorization.required`.
    fn connection_auth_required(&self, _data: &AuthorizationRequiredData) {}
    /// `authorization.completed`.
    fn connection_auth_completed(&self, _data: &AuthorizationCompletedData) {}
    /// A completed tool result handed off to registry setup (see [`registry_handoff_address`]).
    fn registry_handoff(&self, _address: &str) {}
}

/// Returns the registry address carried by a packaged self-modification terminal handoff
/// (eve's `registryHandoffAddress`): a `registry_add` result from the
/// `self-modification__agent` child, or a legacy root `selfmod__registry_add` result, whose
/// output says `status: "needs-terminal"`.
#[must_use]
pub fn registry_handoff_address(
    subagent_name: Option<&str>,
    tool_name: Option<&str>,
    output: &serde_json::Value,
) -> Option<String> {
    let is_packaged_child =
        subagent_name == Some("self-modification__agent") && tool_name == Some("registry_add");
    let is_legacy_root = subagent_name.is_none() && tool_name == Some("selfmod__registry_add");
    if !is_packaged_child && !is_legacy_root {
        return None;
    }
    let output = output.as_object()?;
    if output.get("status").and_then(serde_json::Value::as_str) != Some("needs-terminal") {
        return None;
    }
    output
        .get("address")
        .and_then(serde_json::Value::as_str)
        .map(str::to_string)
}

/// eve's `toAgentTUIToolApprovalRequest`.
#[must_use]
pub fn to_tool_approval_request(request: &InputRequest) -> AgentTUIToolApprovalRequest {
    AgentTUIToolApprovalRequest {
        approval_id: request.request_id.clone(),
        tool_call_id: request.action.call_id.clone(),
        tool_name: request.action.tool_name.clone(),
        title: None,
        input: serde_json::Value::Object(request.action.input.clone()),
    }
}

/// eve's `toAgentTUIInputQuestion`.
#[must_use]
pub fn to_input_question(request: &InputRequest) -> AgentTUIInputQuestion {
    let has_options = request
        .options
        .as_ref()
        .is_some_and(|options| !options.is_empty());
    let display = match request.display {
        Some(InputDisplay::Text) => AgentTUIInputDisplay::Text,
        Some(InputDisplay::Select) => AgentTUIInputDisplay::Select,
        _ if has_options => AgentTUIInputDisplay::Select,
        _ => AgentTUIInputDisplay::Text,
    };
    AgentTUIInputQuestion {
        request_id: request.request_id.clone(),
        prompt: request.prompt.clone(),
        display,
        options: request
            .options
            .iter()
            .flatten()
            .map(|option| AgentTUIInputOption {
                id: option.id.clone(),
                label: option.label.clone(),
                description: option.description.clone(),
                style: match option.style {
                    Some(InputOptionStyle::Primary) => AgentTUIInputOptionStyle::Primary,
                    Some(InputOptionStyle::Danger) => AgentTUIInputOptionStyle::Danger,
                    Some(InputOptionStyle::Default) | None => AgentTUIInputOptionStyle::Default,
                },
            })
            .collect(),
        allow_freeform: request.allow_freeform.unwrap_or(false),
    }
}

fn usage_of(usage: &StepUsage) -> AgentTUIStreamUsage {
    AgentTUIStreamUsage {
        input_tokens: usage.input_tokens,
        output_tokens: usage.output_tokens,
    }
}

/// eve's `StreamPartState`: per-part-key accumulation for one assistant text or reasoning trace.
#[derive(Default)]
struct PartState {
    generation: u64,
    text: String,
    completed: bool,
    completed_epoch: u64,
}

/// Parts keyed by `text:<turn>:<step>` in first-seen order (eve iterates a `Map`).
#[derive(Default)]
struct Parts(Vec<(String, PartState)>);

impl Parts {
    fn state_for(&mut self, base: &str) -> &mut PartState {
        if let Some(index) = self.0.iter().position(|(key, _)| key == base) {
            return &mut self.0[index].1;
        }
        self.0.push((base.to_string(), PartState::default()));
        &mut self.0.last_mut().expect("just pushed").1
    }

    /// eve's `closeOpenParts`.
    fn close_open(&mut self, reasoning: bool, epoch: u64, out: &mut Vec<AgentTUIStreamEvent>) {
        for (base, state) in &mut self.0 {
            if state.completed || state.text.is_empty() {
                continue;
            }
            state.completed = true;
            state.completed_epoch = epoch;
            let id = part_generation_id(base, state.generation);
            out.push(if reasoning {
                AgentTUIStreamEvent::ReasoningComplete { id }
            } else {
                AgentTUIStreamEvent::AssistantComplete { id, text: None }
            });
        }
    }
}

/// eve's `partGenerationId`: generation 0 keeps the bare key.
fn part_generation_id(base: &str, generation: u64) -> String {
    if generation == 0 {
        base.to_string()
    } else {
        format!("{base}#{generation}")
    }
}

/// eve's `isPostTurnVisibleEvent`.
fn is_post_turn_visible_event(body: &StreamEventBody) -> bool {
    matches!(
        body,
        StreamEventBody::ActionsRequested(_)
            | StreamEventBody::AuthorizationCompleted(_)
            | StreamEventBody::AuthorizationRequired(_)
            | StreamEventBody::InputRequested(_)
            | StreamEventBody::MessageAppended(_)
            | StreamEventBody::MessageCompleted(_)
            | StreamEventBody::ReasoningAppended(_)
            | StreamEventBody::ReasoningCompleted(_)
            | StreamEventBody::ResultCompleted(_)
            | StreamEventBody::StepCompleted(_)
            | StreamEventBody::StepFailed(_)
            | StreamEventBody::StepStarted(_)
            | StreamEventBody::SubagentCalled(_)
            | StreamEventBody::SubagentCompleted(_)
            | StreamEventBody::SubagentEvent(_)
            | StreamEventBody::SubagentStarted(_)
            | StreamEventBody::TurnCompleted(_)
            | StreamEventBody::TurnFailed(_)
    )
}

/// eve's `formatActionResultError`.
pub fn format_action_result_error(data: &ActionResultData) -> String {
    if let Some(error) = &data.error
        && !error.message.is_empty()
    {
        return error.message.clone();
    }
    match data.result.output() {
        serde_json::Value::String(text) => text.clone(),
        other => serde_json::to_string(other).unwrap_or_else(|_| "Tool execution failed.".into()),
    }
}

/// eve's `eveEventsToTUIStream`, as a push-style state machine: feed each wire event to
/// [`EveStreamTranslator::push`], then call [`EveStreamTranslator::finish`] when the source
/// ends without a boundary.
pub struct EveStreamTranslator {
    turn_state: SharedTurnState,
    local_hints: bool,
    text_parts: Parts,
    reasoning_parts: Parts,
    seen_events: EventDeduper,
    // A fresh step or visible tool event permits another part under the same step key.
    part_epoch: u64,
    known_tool_calls: HashSet<String>,
    seen_input_request_ids: HashSet<String>,
    emitted_failures: HashSet<String>,
    sent_finish: bool,
    visible_turn_completed: bool,
    latest_step_usage: Option<AgentTUIStreamUsage>,
    /// call id → tool name, for the registry-handoff check on the call's result.
    tool_names: HashMap<String, String>,
    observer: Option<Arc<dyn StreamObserver>>,
    pending_requests: SharedPendingInputRequests,
}

impl EveStreamTranslator {
    /// Routes the wire events with no block of their own (subagents, connection authorization,
    /// registry handoffs) to `observer`.
    #[must_use]
    pub fn with_observer(mut self, observer: Option<Arc<dyn StreamObserver>>) -> Self {
        self.observer = observer;
        self
    }

    fn observe(&self, call: impl FnOnce(&dyn StreamObserver)) {
        if let Some(observer) = &self.observer {
            call(observer.as_ref());
        }
    }

    /// A translator recording into `turn_state`. `local_hints` applies eve's
    /// `localFailureHint` override (local targets only).
    #[must_use]
    pub fn new(turn_state: SharedTurnState, local_hints: bool) -> Self {
        Self {
            turn_state,
            local_hints,
            text_parts: Parts::default(),
            reasoning_parts: Parts::default(),
            seen_events: EventDeduper::new(),
            part_epoch: 0,
            known_tool_calls: HashSet::new(),
            seen_input_request_ids: HashSet::new(),
            emitted_failures: HashSet::new(),
            sent_finish: false,
            visible_turn_completed: false,
            latest_step_usage: None,
            tool_names: HashMap::new(),
            observer: None,
            pending_requests: Arc::default(),
        }
    }

    fn with_pending_requests(mut self, pending_requests: SharedPendingInputRequests) -> Self {
        let requests = pending_requests.lock().clone();
        for request in requests {
            if request.kind != InputRequestKind::SessionLimit {
                self.known_tool_calls.insert(request.action.call_id.clone());
                self.tool_names
                    .insert(request.action.call_id, request.action.tool_name);
            }
        }
        self.pending_requests = pending_requests;
        self
    }

    fn retire_input_requests(&mut self, request_ids: &HashSet<String>) {
        self.pending_requests
            .lock()
            .retain(|request| !request_ids.contains(&request.request_id));
        let mut state = self.turn_state.lock();
        state
            .pending
            .approvals
            .retain(|request| !request_ids.contains(&request.approval_id));
        state
            .pending
            .questions
            .retain(|request| !request_ids.contains(&request.request_id));
    }

    /// Whether the translator has closed the turn (a boundary arrived).
    #[must_use]
    pub fn finished(&self) -> bool {
        self.sent_finish
    }

    fn close_parts(&mut self, out: &mut Vec<AgentTUIStreamEvent>) {
        self.text_parts.close_open(false, self.part_epoch, out);
        self.reasoning_parts.close_open(true, self.part_epoch, out);
    }

    fn failure(&mut self, event: FailureStreamEvent) -> Option<AgentTUIStreamEvent> {
        if !self.emitted_failures.insert(failure_key(&event)) {
            return None;
        }
        let hint = if self.local_hints {
            local_failure_hint(&event)
        } else {
            None
        }
        .or_else(|| format_failure_hint(&event));
        Some(AgentTUIStreamEvent::Error {
            error_text: format_failure_message(&event),
            hint,
            detail: format_failure_detail(&event),
        })
    }

    fn finish_at(&mut self, boundary: TurnBoundaryEvent, out: &mut Vec<AgentTUIStreamEvent>) {
        self.turn_state.lock().boundary_event = Some(boundary);
        self.close_parts(out);
        out.push(AgentTUIStreamEvent::Finish {
            usage: self.latest_step_usage,
        });
        self.sent_finish = true;
    }

    /// Translates one wire event. Events after the boundary are ignored.
    pub fn push(&mut self, event: &StreamEvent) -> Vec<AgentTUIStreamEvent> {
        let mut out = Vec::new();
        if self.sent_finish || !self.seen_events.admit(event) {
            return out;
        }
        if self.visible_turn_completed && is_post_turn_visible_event(&event.body) {
            return out;
        }
        match &event.body {
            StreamEventBody::TurnStarted(data) => {
                let mut state = self.turn_state.lock();
                if state.turn_id.as_deref() != Some(data.turn_id.as_str()) {
                    self.visible_turn_completed = false;
                }
                state.turn_id = Some(data.turn_id.clone());
                out.push(AgentTUIStreamEvent::TurnStart {
                    turn_id: data.turn_id.clone(),
                });
            }
            StreamEventBody::StepStarted(data) => {
                self.part_epoch += 1;
                out.push(AgentTUIStreamEvent::StepStart {
                    model_id: Some(data.model_id.clone()),
                });
            }
            StreamEventBody::StepCompleted(data) => {
                let usage = data.usage.as_ref().map(usage_of);
                self.latest_step_usage = usage;
                self.close_parts(&mut out);
                out.push(AgentTUIStreamEvent::StepFinish { usage });
            }
            StreamEventBody::MessageAppended(data) => {
                let base = format!("text:{}:{}", data.turn_id, data.step_index);
                let epoch = self.part_epoch;
                let state = self.text_parts.state_for(&base);
                if state.completed {
                    if epoch <= state.completed_epoch {
                        return out;
                    }
                    state.generation += 1;
                    state.text.clear();
                    state.completed = false;
                }
                if data.message_delta.is_empty() {
                    return out;
                }
                state.text.push_str(&data.message_delta);
                out.push(AgentTUIStreamEvent::AssistantDelta {
                    id: part_generation_id(&base, state.generation),
                    delta: data.message_delta.clone(),
                });
            }
            StreamEventBody::MessageCompleted(data) => {
                let base = format!("text:{}:{}", data.turn_id, data.step_index);
                let epoch = self.part_epoch;
                let state = self.text_parts.state_for(&base);
                if state.completed {
                    let Some(message) = &data.message else {
                        return out;
                    };
                    if epoch <= state.completed_epoch {
                        return out;
                    }
                    state.generation += 1;
                    state.text = message.clone();
                    state.completed_epoch = epoch;
                    out.push(AgentTUIStreamEvent::AssistantComplete {
                        id: part_generation_id(&base, state.generation),
                        text: Some(message.clone()),
                    });
                    return out;
                }
                let id = part_generation_id(&base, state.generation);
                if let Some(message) = &data.message {
                    if state.text.is_empty() {
                        out.push(AgentTUIStreamEvent::AssistantComplete {
                            id,
                            text: Some(message.clone()),
                        });
                    } else if let Some(suffix) = message.strip_prefix(state.text.as_str()) {
                        if !suffix.is_empty() {
                            out.push(AgentTUIStreamEvent::AssistantDelta {
                                id: id.clone(),
                                delta: suffix.to_string(),
                            });
                        }
                        out.push(AgentTUIStreamEvent::AssistantComplete { id, text: None });
                    } else {
                        out.push(AgentTUIStreamEvent::AssistantComplete {
                            id,
                            text: Some(message.clone()),
                        });
                    }
                    state.text = message.clone();
                    state.completed = true;
                    state.completed_epoch = epoch;
                } else if !state.text.is_empty() {
                    state.completed = true;
                    state.completed_epoch = epoch;
                    out.push(AgentTUIStreamEvent::AssistantComplete { id, text: None });
                }
            }
            StreamEventBody::ReasoningAppended(data) => {
                let base = format!("reasoning:{}:{}", data.turn_id, data.step_index);
                let epoch = self.part_epoch;
                let state = self.reasoning_parts.state_for(&base);
                if state.completed {
                    if epoch <= state.completed_epoch {
                        return out;
                    }
                    state.generation += 1;
                    state.text.clear();
                    state.completed = false;
                }
                if data.reasoning_delta.is_empty() {
                    return out;
                }
                state.text.push_str(&data.reasoning_delta);
                out.push(AgentTUIStreamEvent::ReasoningDelta {
                    id: part_generation_id(&base, state.generation),
                    delta: data.reasoning_delta.clone(),
                });
            }
            StreamEventBody::ReasoningCompleted(data) => {
                let base = format!("reasoning:{}:{}", data.turn_id, data.step_index);
                let epoch = self.part_epoch;
                let state = self.reasoning_parts.state_for(&base);
                let next = &data.reasoning;
                if state.completed {
                    if next.is_empty() || epoch <= state.completed_epoch {
                        return out;
                    }
                    state.generation += 1;
                    state.text = next.clone();
                    state.completed_epoch = epoch;
                    let id = part_generation_id(&base, state.generation);
                    out.push(AgentTUIStreamEvent::ReasoningDelta {
                        id: id.clone(),
                        delta: next.clone(),
                    });
                    out.push(AgentTUIStreamEvent::ReasoningComplete { id });
                    return out;
                }
                let id = part_generation_id(&base, state.generation);
                if state.text.is_empty() && !next.is_empty() {
                    state.text = next.clone();
                    out.push(AgentTUIStreamEvent::ReasoningDelta {
                        id: id.clone(),
                        delta: next.clone(),
                    });
                } else if !next.is_empty() && !next.starts_with(state.text.as_str()) {
                    out.push(AgentTUIStreamEvent::ReasoningComplete { id });
                    state.generation += 1;
                    state.text = next.clone();
                    state.completed = true;
                    state.completed_epoch = epoch;
                    let replacement = part_generation_id(&base, state.generation);
                    out.push(AgentTUIStreamEvent::ReasoningDelta {
                        id: replacement.clone(),
                        delta: next.clone(),
                    });
                    out.push(AgentTUIStreamEvent::ReasoningComplete { id: replacement });
                    return out;
                }
                state.completed = true;
                state.completed_epoch = epoch;
                out.push(AgentTUIStreamEvent::ReasoningComplete { id });
            }
            StreamEventBody::ActionsRequested(data) => {
                for action in &data.actions {
                    let RuntimeActionRequest::ToolCall {
                        parent_call_id: None,
                        call_id,
                        input,
                        tool_name,
                    } = action
                    else {
                        continue;
                    };
                    self.tool_names.insert(call_id.clone(), tool_name.clone());
                    if !self.known_tool_calls.insert(call_id.clone()) {
                        continue;
                    }
                    self.part_epoch += 1;
                    out.push(AgentTUIStreamEvent::ToolCall {
                        tool_call_id: call_id.clone(),
                        tool_name: tool_name.clone(),
                        input: serde_json::Value::Object(input.clone()),
                    });
                }
            }
            StreamEventBody::InputRequested(data) => {
                for request in &data.requests {
                    let tool_call_id = request.action.call_id.clone();
                    self.tool_names
                        .insert(tool_call_id.clone(), request.action.tool_name.clone());
                    // The session-limit continuation is harness-authored: no model tool call
                    // exists behind it, so no transcript entry is fabricated for it.
                    if request.kind != InputRequestKind::SessionLimit
                        && self.known_tool_calls.insert(tool_call_id.clone())
                    {
                        out.push(AgentTUIStreamEvent::ToolCall {
                            tool_call_id: tool_call_id.clone(),
                            tool_name: request.action.tool_name.clone(),
                            input: serde_json::Value::Object(request.action.input.clone()),
                        });
                    }
                    if !self
                        .seen_input_request_ids
                        .insert(request.request_id.clone())
                    {
                        continue;
                    }
                    self.pending_requests.lock().push(request.clone());
                    let mut state = self.turn_state.lock();
                    if request.kind != InputRequestKind::ToolApproval {
                        let question = to_input_question(request);
                        let questions = &mut state.pending.questions;
                        match questions
                            .iter()
                            .position(|candidate| candidate.request_id == question.request_id)
                        {
                            Some(index) => questions[index] = question,
                            None => questions.push(question),
                        }
                        continue;
                    }
                    let approval = to_tool_approval_request(request);
                    let approvals = &mut state.pending.approvals;
                    match approvals
                        .iter()
                        .position(|candidate| candidate.approval_id == approval.approval_id)
                    {
                        Some(index) => approvals[index] = approval,
                        None => approvals.push(approval),
                    }
                    out.push(AgentTUIStreamEvent::ToolApprovalRequest {
                        approval_id: request.request_id.clone(),
                        tool_call_id,
                    });
                }
            }
            StreamEventBody::ApprovalCandidate(data) => {
                if data.outcome != ApprovalCandidateOutcome::Pending {
                    let request = self
                        .pending_requests
                        .lock()
                        .iter()
                        .find(|request| request.request_id == data.request_id)
                        .cloned();
                    if let Some(request) = request
                        && request.kind == InputRequestKind::ToolApproval
                    {
                        let approval = to_tool_approval_request(&request);
                        let mut state = self.turn_state.lock();
                        if !state
                            .pending
                            .approvals
                            .iter()
                            .any(|pending| pending.approval_id == approval.approval_id)
                        {
                            state.pending.approvals.push(approval);
                        }
                        out.push(AgentTUIStreamEvent::ToolApprovalRequest {
                            approval_id: request.request_id,
                            tool_call_id: request.action.call_id,
                        });
                    }
                }
            }
            StreamEventBody::ApprovalSettled(data) => {
                self.retire_input_requests(&HashSet::from([data.request_id.clone()]));
            }
            StreamEventBody::InputResolved(data) => {
                self.retire_input_requests(
                    &data
                        .resolutions
                        .iter()
                        .map(|resolution| resolution.request_id.clone())
                        .collect(),
                );
            }
            StreamEventBody::ActionResult(data) => {
                // The TUI tool protocol has no composite child identity yet.
                if data.result.parent_call_id().is_some() {
                    return out;
                }
                if let Some(task) = &data.task {
                    if !task.matches_result(data) {
                        return out;
                    }
                    self.observe(|observer| observer.task_result(data));
                    out.push(AgentTUIStreamEvent::TaskResult {
                        result: data.clone(),
                    });
                    return out;
                }
                let RuntimeActionResult::ToolResult(result) = &data.result else {
                    return out;
                };
                let resolved_ids = self
                    .pending_requests
                    .lock()
                    .iter()
                    .filter(|request| request.action.call_id == result.call_id)
                    .map(|request| request.request_id.clone())
                    .collect();
                self.retire_input_requests(&resolved_ids);
                // Results for calls this session never announced (e.g. subagent dispatches, which
                // surface through the subagent section instead) have no tool block to attach to.
                if !self.known_tool_calls.contains(&result.call_id) {
                    return out;
                }
                self.part_epoch += 1;
                match data.status {
                    ActionResultStatus::Completed => {
                        out.push(AgentTUIStreamEvent::ToolResult {
                            tool_call_id: result.call_id.clone(),
                            output: result.output.clone(),
                        });
                        let tool_name = self.tool_names.get(&result.call_id).map(String::as_str);
                        if let Some(address) =
                            registry_handoff_address(None, tool_name, &result.output)
                        {
                            self.observe(|observer| observer.registry_handoff(&address));
                        }
                    }
                    ActionResultStatus::Failed => out.push(AgentTUIStreamEvent::ToolError {
                        tool_call_id: result.call_id.clone(),
                        error_text: format_action_result_error(data),
                    }),
                    ActionResultStatus::Rejected => out.push(AgentTUIStreamEvent::ToolRejected {
                        tool_call_id: result.call_id.clone(),
                        reason: format_action_result_error(data),
                    }),
                }
            }
            StreamEventBody::StepFailed(data) => {
                out.extend(self.failure(FailureStreamEvent::Step(data.clone())));
            }
            StreamEventBody::TurnFailed(data) => {
                out.extend(self.failure(FailureStreamEvent::Turn(data.clone())));
            }
            StreamEventBody::SessionFailed(data) => {
                // Terminal: the server session is dead; the source recovers onto a fresh one
                // before the next prompt.
                self.turn_state.lock().saw_session_failure = true;
                out.extend(self.failure(FailureStreamEvent::Session(data.clone())));
                self.finish_at(TurnBoundaryEvent::SessionFailed, &mut out);
            }
            StreamEventBody::SessionWaiting(_) => {
                self.finish_at(TurnBoundaryEvent::SessionWaiting, &mut out);
            }
            StreamEventBody::SessionCompleted => {
                self.finish_at(TurnBoundaryEvent::SessionCompleted, &mut out);
            }
            StreamEventBody::TurnCompleted(_) => {
                self.visible_turn_completed = true;
                self.close_parts(&mut out);
            }
            StreamEventBody::TurnCancelled(data) => {
                // Cooperative cancellation preserves the session; `session.waiting` follows.
                // Cancellation is turn-scoped; background descendants survive.
                self.observe(|observer| observer.turn_cancelled(&data.turn_id));
                self.close_parts(&mut out);
                out.push(AgentTUIStreamEvent::TurnCancelled);
            }
            StreamEventBody::SubagentCalled(data) => {
                // Re-delivery within this translator was filtered above; run creation and
                // re-entry from a later translator live in the pump's `begin`.
                self.observe(|observer| observer.subagent_called(data));
            }
            StreamEventBody::SubagentCompleted(data) => {
                if data.background_task.is_none() {
                    self.observe(|observer| observer.subagent_completed(&data.call_id));
                } else {
                    self.observe(|observer| observer.subagent_backgrounded(&data.call_id));
                }
            }
            StreamEventBody::AuthorizationRequired(data) => {
                self.observe(|observer| observer.connection_auth_required(data));
            }
            StreamEventBody::AuthorizationCompleted(data) => {
                self.observe(|observer| observer.connection_auth_completed(data));
            }
            // `subagent.started` / `subagent.event` are not emitted by the current harness (the
            // child's content arrives through the pump's own child-stream follower);
            // compaction and the metadata-only events have no direct surface either.
            _ => {}
        }
        out
    }

    /// Closes a stream that ended without a boundary event.
    pub fn finish(&mut self) -> Vec<AgentTUIStreamEvent> {
        let mut out = Vec::new();
        if !self.sent_finish {
            self.close_parts(&mut out);
            out.push(AgentTUIStreamEvent::Finish {
                usage: self.latest_step_usage,
            });
            self.sent_finish = true;
        }
        out
    }
}

/// [`SteeringSession`] over a live [`ClientSession`]: `send(message, { turnPolicy: "steer" })`.
struct ClientSteeringSession {
    session: ClientSession,
    observation: SessionObservation,
}

const STRANDED_MESSAGE: &str = "This session cannot continue on this deployment.";
const STRANDED_HINT: &str = "Run /new to start a new session.";

fn restore_pending_inputs(turn: &SharedTurnState, requests: &SharedPendingInputRequests) {
    let requests = requests.lock();
    let mut turn = turn.lock();
    turn.pending = PendingTurnInput {
        approvals: requests
            .iter()
            .filter(|request| request.kind == InputRequestKind::ToolApproval)
            .map(to_tool_approval_request)
            .collect(),
        questions: requests
            .iter()
            .filter(|request| request.kind != InputRequestKind::ToolApproval)
            .map(to_input_question)
            .collect(),
    };
}

fn stranded_event() -> AgentTUIStreamEvent {
    AgentTUIStreamEvent::Error {
        error_text: STRANDED_MESSAGE.into(),
        hint: Some(STRANDED_HINT.into()),
        detail: None,
    }
}

/// Observation is fenced by the exact session and its pending-request store. A late stream
/// from before an explicit replacement cannot change the new session's recovery policy.
#[derive(Clone)]
struct SessionObservation {
    state: Arc<Mutex<SourceState>>,
    session_id: String,
    pending: SharedPendingInputRequests,
    stream_failed: Arc<Mutex<bool>>,
}

impl SessionObservation {
    fn record(&self, error: &ClientError) -> bool {
        if error.stranded_session().is_none() {
            return false;
        }
        let mut state = self.state.lock();
        if !state.owns_pending_requests(&self.session_id, &self.pending) {
            return false;
        }
        state.stranded_session = Some((self.session_id.clone(), error.clone()));
        state.failed_session = None;
        true
    }

    fn stranded_error(&self) -> Option<ClientError> {
        let state = self.state.lock();
        if !state.owns_pending_requests(&self.session_id, &self.pending) {
            return None;
        }
        state
            .stranded_session
            .as_ref()
            .and_then(|(id, error)| (id == &self.session_id).then(|| error.clone()))
    }

    fn connection_error(&self, error: ClientError) -> TuiError {
        if self.record(&error) {
            TuiError::Connection(format!("{STRANDED_MESSAGE} {STRANDED_HINT}"))
        } else {
            TuiError::Connection(error.to_string())
        }
    }

    fn control_error(&self, error: adam_client::session_controls::SessionControlError) -> TuiError {
        match error {
            adam_client::session_controls::SessionControlError::Client(error) => {
                self.connection_error(error)
            }
            other => TuiError::Connection(other.to_string()),
        }
    }

    fn events(
        &self,
        mut events: adam_client::message_response::EventStream,
    ) -> SteeringEventStream {
        let observation = self.clone();
        Box::pin(async_stream::stream! {
            while let Some(event) = events.next().await {
                match event {
                    Ok(event) => yield event,
                    Err(error) => {
                        if let OpenStreamError::Client(error) = error
                            && observation.record(&error) {
                            *observation.stream_failed.lock() = true;
                        }
                        break;
                    }
                }
            }
        })
    }
}

#[async_trait::async_trait]
impl SteeringSession for ClientSteeringSession {
    async fn send(&self, message: &str, signal: CancelSignal) -> TuiResult<SteeringEventStream> {
        if let Some(error) = self.observation.stranded_error() {
            return Err(self.observation.connection_error(error));
        }
        let response = self
            .session
            .send(
                UserContent::text(message),
                SendTurnOptions {
                    turn_policy: Some(TurnPolicy::Steer),
                    signal: Some(signal),
                    ..SendTurnOptions::default()
                },
            )
            .await
            .map_err(|error| match error {
                adam_client::session::SessionError::Client(error) => {
                    self.observation.connection_error(error)
                }
                other => TuiError::Connection(other.to_string()),
            })?;
        Ok(self.observation.events(response.events()))
    }
}

#[derive(Default)]
struct SourceState {
    session: Option<ClientSession>,
    /// The session id that failed terminally; replaced before the next dispatch.
    failed_session: Option<String>,
    /// A definitive remote rejection requires an explicit new session; retain identity and inputs.
    stranded_session: Option<(String, ClientError)>,
    turn: SharedTurnState,
    pending_requests: SharedPendingInputRequests,
    cancel: Option<crate::runner::TurnControlFn>,
}

impl SourceState {
    fn owns_pending_requests(
        &self,
        session_id: &str,
        pending: &SharedPendingInputRequests,
    ) -> bool {
        self.session
            .as_ref()
            .is_some_and(|session| session.session_id() == session_id)
            && Arc::ptr_eq(&self.pending_requests, pending)
    }
}

/// What a dispatch sends.
enum TurnInput {
    Prompt(String),
    Responses(Vec<AgentTUIInputResponse>),
    /// Nothing: follow the current session from its cursor (eve's `#streamCurrentSession`).
    Follow,
}

/// Appends `product` to a caller-supplied `user-agent` instead of discarding it (eve's
/// `appendUserAgentProduct`, joined with a space per RFC 9110's `product *( RWS product )`
/// grammar); a missing or empty `user-agent` just gets `product`. A no-op if `product` is
/// already present as a whitespace-delimited token.
fn append_user_agent_product(headers: &mut [(String, String)], product: &str) -> Option<String> {
    let Some((_, value)) = headers
        .iter_mut()
        .find(|(name, _)| name.eq_ignore_ascii_case("user-agent"))
    else {
        return Some(product.to_string());
    };
    if value.split_whitespace().any(|token| token == product) {
        return None;
    }
    *value = if value.is_empty() {
        product.to_string()
    } else {
        format!("{value} {product}")
    };
    None
}

/// The headers the dev TUI's client sends: the caller's with `adam-tui/<version>` appended to
/// `user-agent` (eve's `withTuiUserAgent`, `appendUserAgentProduct`), and for a local target the
/// interactive-client hint (`resolveLocalDevelopmentClientOptions` with `interactiveClient:
/// true`), which tells authored code it can hand a flow to this terminal. A remote target never
/// gets the hint.
pub fn development_client_headers(
    mut headers: Vec<(String, String)>,
    local: bool,
) -> Vec<(String, String)> {
    let product = format!("adam-tui/{}", env!("CARGO_PKG_VERSION"));
    if let Some(value) = append_user_agent_product(&mut headers, &product) {
        headers.push(("user-agent".to_string(), value));
    }
    if local {
        let hint = adam_protocol::dev_client_address::LOCAL_DEV_INTERACTIVE_CLIENT_HEADER;
        headers.retain(|(name, _)| !name.eq_ignore_ascii_case(hint));
        headers.push((hint.to_string(), "1".to_string()));
    }
    headers
}

/// The live [`TurnSource`], backed by an `adam-client` [`Client`] (eve's runner `#session` +
/// `#streamTurn`).
pub struct ClientTurnSource {
    sessions: Arc<ClientSessionsHandle>,
    sleeper: Arc<dyn Sleeper>,
    local_hints: bool,
    state: Arc<Mutex<SourceState>>,
    observer: Arc<Mutex<Option<Arc<dyn StreamObserver>>>>,
}

/// Keeps the [`Client`] alive alongside its session collection.
struct ClientSessionsHandle {
    client: Arc<Client>,
}

impl ClientSessionsHandle {
    fn sessions(&self) -> &ClientSessions {
        &self.client.sessions
    }
}

impl std::fmt::Debug for ClientTurnSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientTurnSource")
            .field("host", &self.sessions.client.host())
            .field("session_id", &self.session_id())
            .finish_non_exhaustive()
    }
}

impl ClientTurnSource {
    /// A source over `client`. `local_hints` enables eve's local-target failure hints.
    #[must_use]
    pub fn new(client: Client, sleeper: Arc<dyn Sleeper>, local_hints: bool) -> Self {
        Self {
            sessions: Arc::new(ClientSessionsHandle {
                client: Arc::new(client),
            }),
            sleeper,
            local_hints,
            state: Arc::new(Mutex::new(SourceState::default())),
            observer: Arc::default(),
        }
    }

    /// A source talking to `server_url` with `headers` on every request, as `adam dev` builds
    /// it (eve's `runDevelopmentTui` client).
    #[must_use]
    pub fn for_server(
        server_url: &str,
        headers: Vec<(String, String)>,
        sleeper: Arc<dyn Sleeper>,
        local_hints: bool,
    ) -> Self {
        let mut options = ClientOptions::new(server_url.to_string());
        options.headers = Some(HeadersValue::Static(development_client_headers(
            headers,
            local_hints,
        )));
        Self::new(Client::new(options), sleeper, local_hints)
    }

    /// Attaches to an existing session (eve's `sessions.attach`), so the next prompt continues
    /// it instead of creating a new one.
    ///
    /// # Errors
    /// Returns an error when `session_id` is empty.
    pub fn resume(&self, session_id: &str) -> TuiResult<()> {
        let session = self
            .sessions
            .sessions()
            .attach(session_id, None)
            .map_err(|error| TuiError::Other(error.to_string()))?;
        let mut state = self.state.lock();
        if state.session.as_ref().map(ClientSession::session_id) != Some(session.session_id()) {
            state.turn = Arc::default();
            state.pending_requests = Arc::default();
            state.cancel = None;
            state.stranded_session = None;
        }
        state.session = Some(session);
        state.failed_session = None;
        Ok(())
    }

    fn command_session(&self) -> Option<(ClientSession, SessionObservation)> {
        let state = self.state.lock();
        let session = state.session.clone()?;
        let observation = SessionObservation {
            state: self.state.clone(),
            session_id: session.session_id().to_string(),
            pending: state.pending_requests.clone(),
            stream_failed: Arc::default(),
        };
        Some((session, observation))
    }

    /// The state of the most recently streamed turn.
    #[must_use]
    pub fn turn_state(&self) -> TurnState {
        self.state.lock().turn.lock().clone()
    }

    /// eve's `#streamTurn` + `#createTUIStreamResult`.
    fn open(&self, input: TurnInput) -> AgentTUIStreamResult {
        let (source_session, pending_requests, turn_state, previous_pending, stranded_error) = {
            let mut state = self.state.lock();
            let pending_requests = state.pending_requests.clone();
            let previous_pending = state.turn.lock().pending.clone();
            let stranded_error = state.stranded_session.as_ref().and_then(|(id, error)| {
                state
                    .session
                    .as_ref()
                    .filter(|session| session.session_id() == id)
                    .map(|_| error.clone())
            });
            let turn_state: SharedTurnState = Arc::default();
            state.turn = turn_state.clone();
            (
                state.session.clone(),
                pending_requests,
                turn_state,
                previous_pending,
                stranded_error,
            )
        };
        let cancellation_observation = (self.state.clone(), pending_requests.clone());
        let abort_signal = CancelSignal::new();
        let cancellation_wake = Arc::new(Notify::new());
        // An early key belongs to the first accepted turn even if the merged steering stream
        // observes a later turn before the cancellation task gets scheduled.
        let first_turn: Arc<Mutex<Option<String>>> = Arc::default();
        let steering: Arc<Mutex<Option<SteeringStream>>> = Arc::default();
        // Retain the dispatch's own session; cancellation still waits for its exact turn ID.
        let dispatched: Arc<Mutex<Option<ClientSession>>> =
            Arc::new(Mutex::new(source_session.clone()));

        let events: AgentTUIEventStream = {
            let sessions = self.sessions.clone();
            let state = self.state.clone();
            let turn_state = turn_state.clone();
            let steering = steering.clone();
            let dispatched = dispatched.clone();
            let signal = abort_signal.clone();
            let cancellation_wake = cancellation_wake.clone();
            let first_turn = first_turn.clone();
            let local_hints = self.local_hints;
            let observer = self.observer.lock().clone();
            let observation = TurnObservation(signal.clone());
            Box::pin(async_stream::stream! {
                let _observation = observation;
                let options = SendTurnOptions {
                    signal: Some(signal.clone()),
                    ..SendTurnOptions::default()
                };
                let outcome = if let Some(error) = stranded_error {
                    Err(RemoteProbeError::Client(error))
                } else { match (&source_session, input) {
                    (None, TurnInput::Prompt(prompt)) => sessions
                        .sessions()
                        .create(UserContent::text(prompt), options)
                        .await
                        .map(|created| {
                            {
                                let mut current = state.lock();
                                if Arc::ptr_eq(&current.turn, &turn_state) {
                                    current.session = Some(created.session.clone());
                                }
                            }
                            (created.response.events(), created.session)
                        })
                        .map_err(dispatch_error),
                    (None, TurnInput::Responses(_)) => Err(RemoteProbeError::Other(
                        "Cannot answer an input request before the session starts.".to_string(),
                    )),
                    (None, TurnInput::Follow) => Err(RemoteProbeError::Other(
                        "Cannot stream a session before its first turn is accepted.".to_string(),
                    )),
                    (Some(session), TurnInput::Follow) => session
                        .stream(adam_client::types::StreamOptions {
                            signal: Some(signal.clone()),
                            ..adam_client::types::StreamOptions::default()
                        })
                        .map(|events| (events, session.clone()))
                        .map_err(|error| RemoteProbeError::Other(error.to_string())),
                    (Some(session), TurnInput::Prompt(prompt)) => session
                        .send(
                            UserContent::text(prompt),
                            SendTurnOptions {
                                turn_policy: Some(TurnPolicy::Queue),
                                ..options
                            },
                        )
                        .await
                        .map(|response| (response.events(), session.clone()))
                        .map_err(dispatch_error),
                    (Some(session), TurnInput::Responses(responses)) => session
                        .respond(
                            responses
                                .into_iter()
                                .map(|response| InputResponse {
                                    request_id: response.request_id,
                                    option_id: response.option_id,
                                    text: response.text,
                                })
                                .collect(),
                            options,
                        )
                        .await
                        .map(|response| (response.events(), session.clone()))
                        .map_err(dispatch_error),
                }};
                let (events, session) = match outcome {
                    Ok(accepted) => accepted,
                    Err(error) => {
                        let stranded = if let (Some(session), RemoteProbeError::Client(client_error)) = (&source_session, &error) {
                            SessionObservation {
                                state: state.clone(),
                                session_id: session.session_id().to_string(),
                                pending: pending_requests.clone(),
                                stream_failed: Arc::default(),
                            }.record(client_error)
                        } else { false };
                        if let Some(session) = &source_session {
                            let mut current = state.lock();
                            if !stranded && current.owns_pending_requests(session.session_id(), &pending_requests) {
                                current.failed_session = Some(session.session_id().to_string());
                            }
                        }
                        let error_text = error.message();
                        turn_state.lock().dispatch_failure = Some(error);
                        if stranded {
                            turn_state.lock().pending = previous_pending;
                            yield stranded_event();
                        } else {
                            yield AgentTUIStreamEvent::Error { error_text, hint: None, detail: None };
                        }
                        yield AgentTUIStreamEvent::Finish { usage: None };
                        return;
                    }
                };
                *dispatched.lock() = Some(session.clone());
                cancellation_wake.notify_waiters();
                let observation = SessionObservation {
                    state: state.clone(),
                    session_id: session.session_id().to_string(),
                    pending: pending_requests.clone(),
                    stream_failed: Arc::default(),
                };
                let merged = SteeringStream::new(
                    observation.events(events),
                    Arc::new(ClientSteeringSession { session: session.clone(), observation: observation.clone() }),
                );
                *steering.lock() = Some(merged.clone());
                let mut wire = merged.events();
                let mut translator = EveStreamTranslator::new(turn_state.clone(), local_hints)
                    .with_pending_requests(pending_requests.clone())
                    .with_observer(observer.clone());
                while let Some(event) = wire.next().await {
                    if let StreamEventBody::TurnStarted(data) = &event.body {
                        first_turn.lock().get_or_insert_with(|| data.turn_id.clone());
                    }
                    let translated = translator.push(&event);
                    cancellation_wake.notify_waiters();
                    for out in translated {
                        yield out;
                    }
                    if translator.finished() {
                        break;
                    }
                }
                if *observation.stream_failed.lock() {
                    restore_pending_inputs(&turn_state, &pending_requests);
                    yield stranded_event();
                } else if turn_state.lock().saw_session_failure {
                    let mut current = state.lock();
                    if current.owns_pending_requests(session.session_id(), &pending_requests) {
                        current.failed_session = Some(session.session_id().to_string());
                    }
                }
                for out in translator.finish() {
                    yield out;
                }
            })
        };

        let mut result = AgentTUIStreamResult::from_stream(events);
        {
            let cancellation_turn = turn_state.clone();
            let turn_state = turn_state.clone();
            let dispatched = dispatched.clone();
            let sleeper = self.sleeper.clone();
            let signal = abort_signal.clone();
            result.cancel = Some(Arc::new(move || {
                spawn_cancellation(
                    turn_state.clone(),
                    dispatched.clone(),
                    sleeper.clone(),
                    cancellation_wake.clone(),
                    signal.clone(),
                    first_turn.clone(),
                    cancellation_observation.clone(),
                );
            }));
            let mut state = self.state.lock();
            if Arc::ptr_eq(&state.turn, &cancellation_turn) {
                state.cancel = result.cancel.clone();
            }
        }
        {
            let state = self.state.clone();
            let steering = steering.clone();
            let dispatched = dispatched.clone();
            result.abort = Some(Arc::new(move || {
                turn_state.lock().aborted = true;
                let session = dispatched
                    .lock()
                    .clone()
                    .or_else(|| state.lock().session.clone());
                state.lock().failed_session = session.map(|s| s.session_id().to_string());
                if let Some(steering) = steering.lock().as_ref() {
                    steering.abort();
                }
                abort_signal.cancel();
            }));
        }
        result.steer = Some(Arc::new(move |message: String| {
            let steering = steering.lock().clone();
            Box::pin(async move {
                match steering {
                    Some(steering) => steering.send(&message).await.map_err(|e| e.to_string()),
                    None => Err("The turn has not been accepted yet.".to_string()),
                }
            })
        }));
        result
    }
}

/// eve's `result.status === "accepted"` for `/clear` and `/compact`.
fn maintenance_status(
    result: &adam_protocol::command_results::SessionMaintenanceResult,
) -> SessionCommandStatus {
    match result {
        adam_protocol::command_results::SessionMaintenanceResult::Accepted { .. } => {
            SessionCommandStatus::Accepted
        }
        adam_protocol::command_results::SessionMaintenanceResult::NoActiveSession => {
            SessionCommandStatus::NothingActive
        }
    }
}

/// Reduces a dispatch failure to what the remote connection classifies.
fn dispatch_error(error: adam_client::session::SessionError) -> RemoteProbeError {
    match error {
        adam_client::session::SessionError::Client(error) => RemoteProbeError::Client(error),
        other => RemoteProbeError::Other(other.to_string()),
    }
}

/// Waits for this observation's turn identity before requesting cancellation. Retries retain
/// that exact identity even if a subsequent turn appears. Single-flight per observation.
fn spawn_cancellation(
    turn_state: SharedTurnState,
    session: Arc<Mutex<Option<ClientSession>>>,
    sleeper: Arc<dyn Sleeper>,
    wake: Arc<Notify>,
    signal: CancelSignal,
    first_turn: Arc<Mutex<Option<String>>>,
    observation: (Arc<Mutex<SourceState>>, SharedPendingInputRequests),
) {
    let observed_turn_id = {
        let mut state = turn_state.lock();
        if state.cancel_in_flight {
            return;
        }
        state.cancel_in_flight = true;
        state.turn_id.clone()
    };
    if tokio::runtime::Handle::try_current().is_err() {
        turn_state.lock().cancel_in_flight = false;
        return;
    }
    crate::run_loop::spawn_eager(async move {
        let target = loop {
            let notified = wake.notified();
            futures::pin_mut!(notified);
            notified.as_mut().enable();
            let settled = {
                let state = turn_state.lock();
                state.boundary_event.is_some() || state.aborted
            };
            if settled || signal.is_cancelled() {
                break None;
            }
            if let Some(turn_id) = observed_turn_id
                .clone()
                .or_else(|| first_turn.lock().clone())
                && let Some(session) = session.lock().clone()
            {
                break Some((session, turn_id));
            }
            tokio::select! {
                _ = notified => {},
                _ = signal.cancelled() => break None,
            }
        };
        let Some((current, turn_id)) = target else {
            turn_state.lock().cancel_in_flight = false;
            return;
        };
        for _ in 0..TURN_CANCEL_ATTEMPTS {
            let settled = {
                let state = turn_state.lock();
                state.boundary_event.is_some() || state.aborted || signal.is_cancelled()
            };
            if settled {
                break;
            }
            let options = adam_client::session_controls::CancelOptions {
                turn_id: Some(turn_id.clone()),
                signal: Some(signal.clone()),
                tasks: None,
            };
            match current.cancel(Some(options)).await {
                Ok(CancelTurnResult::Accepted { .. }) => break,
                Err(adam_client::session_controls::SessionControlError::Client(error))
                    if (SessionObservation {
                        state: observation.0.clone(),
                        session_id: current.session_id().to_string(),
                        pending: observation.1.clone(),
                        stream_failed: Arc::default(),
                    })
                    .record(&error) =>
                {
                    break;
                }
                _ => {}
            }
            tokio::select! {
                _ = sleeper.sleep(TURN_CANCEL_RETRY_DELAY) => {},
                _ = signal.cancelled() => break,
            }
        }
        turn_state.lock().cancel_in_flight = false;
    });
}

async fn collect(result: AgentTUIStreamResult) -> Vec<AgentTUIStreamEvent> {
    result.events.collect().await
}

impl TurnSource for ClientTurnSource {
    fn send<'a>(
        &'a self,
        prompt: &'a str,
    ) -> RendererFuture<'a, TuiResult<Vec<AgentTUIStreamEvent>>> {
        let result = self.open(TurnInput::Prompt(prompt.to_string()));
        Box::pin(async move { Ok(collect(result).await) })
    }

    fn cancel(&self) {
        let cancel = self.state.lock().cancel.clone();
        if let Some(cancel) = cancel {
            cancel();
        }
    }

    fn stream_turn(&self, prompt: &str) -> Option<AgentTUIStreamResult> {
        Some(self.open(TurnInput::Prompt(prompt.to_string())))
    }

    fn stream_respond(
        &self,
        responses: Vec<AgentTUIInputResponse>,
    ) -> Option<AgentTUIStreamResult> {
        Some(self.open(TurnInput::Responses(responses)))
    }

    fn pending_input(&self) -> PendingTurnInput {
        self.state.lock().turn.lock().pending.clone()
    }

    fn respond<'a>(
        &'a self,
        responses: Vec<AgentTUIInputResponse>,
    ) -> RendererFuture<'a, TuiResult<Vec<AgentTUIStreamEvent>>> {
        let result = self.open(TurnInput::Responses(responses));
        Box::pin(async move { Ok(collect(result).await) })
    }

    fn cancel_session(&self) -> RendererFuture<'_, TuiResult<SessionCommandStatus>> {
        let session = self.command_session();
        Box::pin(async move {
            let Some((session, observation)) = session else {
                return Ok(SessionCommandStatus::NothingActive);
            };
            if let Some(error) = observation.stranded_error() {
                return Err(observation.connection_error(error));
            }
            match session
                .cancel(None)
                .await
                .map_err(|error| observation.control_error(error))?
            {
                CancelTurnResult::Accepted { .. } => Ok(SessionCommandStatus::Accepted),
                CancelTurnResult::NoActiveTurn => Ok(SessionCommandStatus::NothingActive),
            }
        })
    }

    fn clear(&self) -> RendererFuture<'_, TuiResult<SessionCommandStatus>> {
        let session = self.command_session();
        Box::pin(async move {
            let Some((session, observation)) = session else {
                return Ok(SessionCommandStatus::NothingActive);
            };
            if let Some(error) = observation.stranded_error() {
                return Err(observation.connection_error(error));
            }
            let result = session
                .clear()
                .await
                .map_err(|error| observation.control_error(error))?;
            Ok(maintenance_status(&result))
        })
    }

    fn compact(&self) -> RendererFuture<'_, TuiResult<SessionCommandStatus>> {
        let session = self.command_session();
        Box::pin(async move {
            let Some((session, observation)) = session else {
                return Ok(SessionCommandStatus::NothingActive);
            };
            if let Some(error) = observation.stranded_error() {
                return Err(observation.connection_error(error));
            }
            let result = session
                .compact()
                .await
                .map_err(|error| observation.control_error(error))?;
            Ok(maintenance_status(&result))
        })
    }

    /// eve's `#resetCurrentSession`: retires the durable session; the next prompt creates the
    /// new one.
    fn reset(&self) -> RendererFuture<'_, TuiResult<()>> {
        let session = self.command_session();
        Box::pin(async move {
            if let Some((session, observation)) = session {
                // The run loop words the failure (eve's `Couldn't reset the session: ...`).
                session
                    .reset(None)
                    .await
                    .map_err(|error| observation.control_error(error))?;
            }
            self.start_new_session();
            Ok(())
        })
    }

    fn start_new_session(&self) {
        let mut state = self.state.lock();
        state.session = None;
        state.failed_session = None;
        state.stranded_session = None;
        state.turn = Arc::default();
        state.pending_requests = Arc::default();
        state.cancel = None;
    }

    /// eve's `#recoverFailedSession`: drops the session only when it is the one that failed.
    fn session_stranded(&self) -> bool {
        let state = self.state.lock();
        state.stranded_session.as_ref().is_some_and(|(id, _)| {
            state
                .session
                .as_ref()
                .is_some_and(|session| session.session_id() == id)
        })
    }

    fn recover_failed_session(&self) -> bool {
        let mut state = self.state.lock();
        if state.stranded_session.as_ref().is_some_and(|(id, _)| {
            state
                .session
                .as_ref()
                .is_some_and(|session| session.session_id() == id)
        }) {
            return false;
        }
        let Some(failed) = state.failed_session.take() else {
            return false;
        };
        if state
            .session
            .as_ref()
            .is_some_and(|session| session.session_id() == failed)
        {
            state.session = None;
            state.pending_requests = Arc::default();
            state.cancel = None;
            state.turn.lock().pending = PendingTurnInput::default();
            return true;
        }
        false
    }

    fn turn_end(&self) -> Option<TurnEndState> {
        let state = self.state.lock();
        let turn = state.turn.lock();
        // eve's `this.#failedSession === this.#session`, identity included: a first send that
        // failed before any session existed leaves both unset, which compares equal.
        let session_failed = match (&state.failed_session, &state.session) {
            (Some(failed), Some(session)) => session.session_id() == failed,
            (None, None) => true,
            (Some(_), None) | (None, Some(_)) => false,
        };
        Some(TurnEndState {
            boundary: turn.boundary_event,
            aborted: turn.aborted,
            session_failed,
            dispatch_failure: turn.dispatch_failure.clone(),
        })
    }

    fn client(&self) -> Option<Arc<Client>> {
        Some(self.sessions.client.clone())
    }

    fn session_id(&self) -> Option<String> {
        self.state
            .lock()
            .session
            .as_ref()
            .map(|session| session.session_id().to_string())
    }

    fn set_observer(&self, observer: Arc<dyn StreamObserver>) {
        *self.observer.lock() = Some(observer);
    }

    fn child_stream_source(
        &self,
        ambient: &crate::env::Ambient,
    ) -> Option<Arc<dyn crate::subagent_pump::ChildStreamSource>> {
        Some(Arc::new(
            crate::subagent_pump::ClientChildStreamSource::new(
                self.sessions.client.clone(),
                ambient,
            ),
        ))
    }

    fn turn_boundary(&self) -> Option<TurnBoundaryEvent> {
        self.state.lock().turn.lock().boundary_event
    }

    fn stream_current(&self) -> Option<AgentTUIStreamResult> {
        self.state.lock().session.as_ref()?;
        Some(self.open(TurnInput::Follow))
    }

    fn follow_idle(&self, signal: CancelSignal) -> Option<Box<dyn crate::runner::IdleFollow>> {
        let (session, pending_requests) = {
            let state = self.state.lock();
            if state.stranded_session.is_some() {
                return None;
            }
            (state.session.clone()?, state.pending_requests.clone())
        };
        let observation = SessionObservation {
            state: self.state.clone(),
            session_id: session.session_id().to_string(),
            pending: pending_requests.clone(),
            stream_failed: Arc::default(),
        };
        let wire = session
            .stream(adam_client::types::StreamOptions {
                signal: Some(signal),
                ..adam_client::types::StreamOptions::default()
            })
            .ok()?;
        Some(Box::new(ClientIdleFollow {
            wire: Arc::new(tokio::sync::Mutex::new(observation.events(wire))),
            observation,
            delivered: Arc::default(),
            state: self.state.clone(),
            session_id: session.session_id().to_string(),
            pending_requests,
            observer: self.observer.lock().clone(),
            local_hints: self.local_hints,
        }))
    }
}

/// eve's `#followIdleSession` source: one boundary-blind session stream, split into turns at
/// each current-turn boundary. Every turn is translated with a fresh [`EveStreamTranslator`]
/// (eve's per-turn `#createTUIStreamResult`) and becomes the source's current turn, so a turn
/// that parks on approvals or questions is what [`TurnSource::pending_input`] reports.
struct ClientIdleFollow {
    observation: SessionObservation,
    wire: Arc<tokio::sync::Mutex<SteeringEventStream>>,
    delivered: Arc<std::sync::atomic::AtomicBool>,
    state: Arc<Mutex<SourceState>>,
    session_id: String,
    pending_requests: SharedPendingInputRequests,
    observer: Option<Arc<dyn StreamObserver>>,
    local_hints: bool,
}

impl crate::runner::IdleFollow for ClientIdleFollow {
    fn next_turn(&self) -> crate::runner::IdleTurn {
        use std::sync::atomic::{AtomicBool, Ordering};
        let turn_state: SharedTurnState = Arc::default();
        {
            let mut state = self.state.lock();
            if state.owns_pending_requests(&self.session_id, &self.pending_requests) {
                state.turn = turn_state.clone();
            }
        }
        let consumed = Arc::new(AtomicBool::new(false));
        let events: AgentTUIEventStream = {
            let wire = self.wire.clone();
            let observation = self.observation.clone();
            let delivered = self.delivered.clone();
            let consumed = consumed.clone();
            let state = self.state.clone();
            let session_id = self.session_id.clone();
            let turn_state = turn_state.clone();
            let pending_requests = self.pending_requests.clone();
            let mut translator = EveStreamTranslator::new(turn_state.clone(), self.local_hints)
                .with_pending_requests(self.pending_requests.clone())
                .with_observer(self.observer.clone());
            Box::pin(async_stream::stream! {
                loop {
                    let next = { wire.lock().await.next().await };
                    let Some(event) = next else { break };
                    if !state.lock().owns_pending_requests(&session_id, &pending_requests) {
                        break;
                    }
                    consumed.store(true, Ordering::SeqCst);
                    delivered.store(true, Ordering::SeqCst);
                    for out in translator.push(&event) {
                        yield out;
                    }
                    if event.body.is_current_turn_boundary_event() || translator.finished() {
                        break;
                    }
                }
                if *observation.stream_failed.lock()
                    && state.lock().owns_pending_requests(&session_id, &pending_requests) {
                    *observation.stream_failed.lock() = false;
                    consumed.store(true, Ordering::SeqCst);
                    restore_pending_inputs(&turn_state, &pending_requests);
                    yield stranded_event();
                } else if turn_state.lock().saw_session_failure {
                    let mut current = state.lock();
                    if current.owns_pending_requests(&session_id, &pending_requests) {
                        current.failed_session = Some(session_id);
                    }
                }
                if consumed.load(Ordering::SeqCst) {
                    for out in translator.finish() {
                        yield out;
                    }
                }
            })
        };
        let outcome_state = turn_state;
        crate::runner::IdleTurn {
            result: AgentTUIStreamResult::from_stream(events),
            outcome: Arc::new(move || {
                let state = outcome_state.lock();
                crate::runner::IdleTurnOutcome {
                    consumed: consumed.load(Ordering::SeqCst),
                    boundary: state.boundary_event,
                    parked: !state.pending.is_empty(),
                }
            }),
        }
    }

    fn delivered_event(&self) -> bool {
        self.delivered.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[cfg(test)]
#[path = "client_turns_tests.rs"]
mod tests;
