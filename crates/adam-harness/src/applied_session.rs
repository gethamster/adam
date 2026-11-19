//! Step-local framework transitions that must survive cancellation before a model checkpoint.

use std::sync::Arc;

use adam_context::{ContextReaderExt, SharedContext, current_context};
use adam_protocol::{
    AssistantContentPart, AssistantMessageContent, JsonValue, ModelMessage, ToolContentPart,
    ToolResultOutput,
};
use parking_lot::Mutex;

use crate::attempt_usage::AttemptUsage;
use crate::error::HarnessResult;
use crate::types::{HarnessSession, StepInput};

const INTERRUPTED: &str = "Tool call was interrupted before its result was committed. It may have run; check the outcome before retrying.";

#[derive(Clone, Default)]
pub(crate) struct AppliedSession(Arc<Mutex<AppliedState>>);

#[derive(Default)]
struct AppliedState {
    session: Option<HarnessSession>,
    input: Option<StepInput>,
    calls: Vec<AppliedCall>,
    usage: Vec<AttemptUsage>,
}

struct AppliedCall {
    id: String,
    name: String,
    input: JsonValue,
    output: Option<HarnessResult<ToolResultOutput>>,
}

adam_context::context_key!(transient static APPLIED_SESSION: AppliedSession = "eve.harness.appliedSession");

/// Starts a distinct projection for this invocation; detached old calls retain only their old Arc.
pub(crate) fn enter() {
    if let Some(ctx) = current_context() {
        ctx.lock()
            .set_virtual_context(&APPLIED_SESSION, AppliedSession::default());
    }
}

pub(crate) fn current() -> Option<AppliedSession> {
    current_context()?.lock().get(&APPLIED_SESSION).cloned()
}

/// Records framework-applied state, excluding speculative provider output.
pub(crate) fn record(session: HarnessSession, input: Option<StepInput>) {
    if let Some(applied) = current() {
        let mut state = applied.0.lock();
        state.session = Some(session);
        state.input = input;
    }
}

impl AppliedSession {
    pub(crate) fn observe_usage(&self, observation: AttemptUsage) {
        let mut state = self.0.lock();
        if !state
            .usage
            .iter()
            .any(|previous| previous.same_attempt(&observation))
        {
            state.usage.push(observation);
        }
    }

    /// Update this invocation's current baseline by usage only, retaining its applied effects.
    pub(crate) fn credit_usage(&self) {
        let mut state = self.0.lock();
        credit_usage(&mut state);
    }
    /// This runs synchronously before spawning the effect, so cancellation cannot miss admission.
    pub(crate) fn started(&self, id: &str, name: &str, input: &JsonValue) {
        let mut state = self.0.lock();
        if !state.calls.iter().any(|call| call.id == id) {
            state.calls.push(AppliedCall {
                id: id.into(),
                name: name.into(),
                input: input.clone(),
                output: None,
            });
        }
    }

    pub(crate) fn completed(&self, id: &str, output: HarnessResult<ToolResultOutput>) {
        if let Some(call) = self.0.lock().calls.iter_mut().find(|call| call.id == id) {
            call.output = Some(output);
        }
    }

    pub(crate) fn output(&self, id: &str) -> Option<HarnessResult<ToolResultOutput>> {
        self.0
            .lock()
            .calls
            .iter()
            .find(|call| call.id == id)?
            .output
            .clone()
    }
}

/// Reads only already-applied framework state and started effects from the interrupted invocation.
pub fn read(ctx: &SharedContext) -> Option<(HarnessSession, Option<StepInput>)> {
    let applied = ctx.lock().get(&APPLIED_SESSION).cloned()?;
    let mut state = applied.0.lock();
    credit_usage(&mut state);
    let mut session = state.session.clone()?;
    // Cancellation retires outstanding consent too, including siblings not yet admitted.
    let approved = crate::model_call::find_approval_resumes(&session.history);
    for call in &state.calls {
        ensure_call(&mut session.history, &call.id, &call.name, &call.input);
        let output = match &call.output {
            Some(Ok(output)) => output.clone(),
            Some(Err(_)) => ToolResultOutput::ErrorText { value: "Tool completed, but its model output could not be preserved. Check its outcome before retrying.".into() },
            None => ToolResultOutput::ErrorText { value: INTERRUPTED.into() },
        };
        settle(&mut session.history, &call.id, &call.name, output);
    }
    for call in approved {
        if !state
            .calls
            .iter()
            .any(|started| started.id == call.tool_call_id)
        {
            settle(
                &mut session.history,
                &call.tool_call_id,
                &call.tool_name,
                ToolResultOutput::ErrorText {
                    value: INTERRUPTED.into(),
                },
            );
        }
    }
    Some((session, state.input.clone()))
}

fn credit_usage(state: &mut AppliedState) {
    let Some(session) = state.session.as_mut() else {
        return;
    };
    let session_id = session.session_id.clone();
    for observation in state
        .usage
        .iter()
        .filter(|observation| observation.owned_by(&session_id))
    {
        if let Some(usage) = observation.take_for_applied() {
            *session = usage.apply(session);
        }
    }
}

/// Adopts only observed usage missing from the selected earlier checkpoint. Retain the returned
/// session, like `take_session_usage_delta`: the native contribution is consumed once.
pub fn merge_uncheckpointed_usage(ctx: &SharedContext, session: &HarnessSession) -> HarnessSession {
    let Some(applied) = ctx.lock().get(&APPLIED_SESSION).cloned() else {
        return session.clone();
    };
    let state = applied.0.lock();
    let mut next = session.clone();
    for observation in state
        .usage
        .iter()
        .filter(|observation| observation.owned_by(&session.session_id))
    {
        if let Some(usage) = observation.take_for_checkpoint() {
            next = usage.apply(&next);
        }
    }
    next
}

/// The batch captured this exact completed invocation. No await may separate its checkpoint
/// store from this usage-only acknowledgement; the next invocation installs its own carrier.
pub fn checkpoint_usage(ctx: &SharedContext, session: &HarnessSession) {
    if let Some(applied) = ctx.lock().get(&APPLIED_SESSION).cloned() {
        applied
            .0
            .lock()
            .usage
            .retain(|observation| !observation.owned_by(&session.session_id));
    }
}

fn ensure_call(history: &mut Vec<ModelMessage>, id: &str, name: &str, input: &JsonValue) {
    if history.iter().any(|message| matches!(message, ModelMessage::Assistant { content: AssistantMessageContent::Parts(parts), .. } if parts.iter().any(|part| matches!(part, AssistantContentPart::ToolCall { tool_call_id, .. } if tool_call_id == id)))) {
        return;
    }
    history.push(ModelMessage::Assistant {
        content: AssistantMessageContent::Parts(vec![AssistantContentPart::ToolCall {
            tool_call_id: id.into(),
            tool_name: name.into(),
            input: input.clone(),
            provider_executed: None,
            provider_options: None,
        }]),
        provider_options: None,
    });
}

fn settle(history: &mut Vec<ModelMessage>, id: &str, name: &str, output: ToolResultOutput) {
    let part = ToolContentPart::ToolResult {
        tool_call_id: id.into(),
        tool_name: name.into(),
        output,
        provider_options: None,
    };
    for message in history.iter_mut() {
        if let ModelMessage::Tool { content, .. } = message
            && let Some(existing) = content.iter_mut().find(|part| matches!(part, ToolContentPart::ToolResult { tool_call_id, .. } if tool_call_id == id))
        {
            *existing = part;
            return;
        }
    }
    if let Some(ModelMessage::Tool { content, .. }) = history.last_mut() {
        content.push(part);
    } else {
        history.push(ModelMessage::Tool {
            content: vec![part],
            provider_options: None,
        });
    }
}
