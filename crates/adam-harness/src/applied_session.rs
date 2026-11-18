//! Step-local framework transitions that must survive cancellation before a model checkpoint.

use std::sync::Arc;

use adam_context::{ContextReaderExt, SharedContext, current_context};
use adam_protocol::{
    AssistantContentPart, AssistantMessageContent, JsonValue, ModelMessage, ToolContentPart,
    ToolResultOutput,
};
use parking_lot::Mutex;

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
    let state = applied.0.lock();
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
