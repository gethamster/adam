//! Extracts derived execution facts from a run's stream events (`evals/runner/derive-run-facts.ts`).

use std::collections::BTreeMap;

use adam_protocol::action_types::{RuntimeActionRequest, RuntimeActionResult, SubagentResult};
use adam_protocol::agent_turn_outcome::AgentTurnResult;
use adam_protocol::input::InputRequest;
use adam_protocol::message::{ActionResultStatus, StreamEvent, StreamEventBody};
use adam_protocol::{JsonObject, JsonValue};

use crate::assertions::run::{LOAD_SKILL_TOOL_NAME, is_tool_call_finish};
use crate::types::{ActionStatus, DerivedFacts, SubagentCall, SubagentStatus, ToolCall};

/// Options for [`derive_run_facts`].
#[derive(Clone, Debug, Default)]
pub struct DeriveRunFactsOptions {
    /// Session id stamped onto every derived tool and subagent call.
    pub session_id: Option<String>,
}

impl DeriveRunFactsOptions {
    pub fn for_session(session_id: impl Into<String>) -> Self {
        Self {
            session_id: Some(session_id.into()),
        }
    }
}

/// Event types that only close out a turn. When the last meaningful event before this epilogue
/// is `input.requested`, the run ended parked on unanswered HITL input.
const TURN_EPILOGUE_EVENT_TYPES: [&str; 3] =
    ["turn.completed", "session.waiting", "session.completed"];

/// Extracts derived execution facts from a completed run's stream events.
///
/// Tool calls pair each `actions.requested` entry with its matching `action.result` by call id;
/// subagent calls join `subagent.called` / `subagent.started` with `subagent.completed` the same
/// way. These facts power checks, scorers and reporters.
pub fn derive_run_facts(events: &[StreamEvent], options: &DeriveRunFactsOptions) -> DerivedFacts {
    let session_id = options.session_id.clone();
    let mut tool_calls: Vec<ToolCall> = Vec::new();
    let mut tool_calls_by_call_id: BTreeMap<String, usize> = BTreeMap::new();
    let mut subagent_calls: Vec<SubagentCall> = Vec::new();
    let mut subagent_calls_by_call_id: BTreeMap<String, usize> = BTreeMap::new();
    let mut input_requests: Vec<InputRequest> = Vec::new();
    let mut turn_index: i64 = -1;
    let mut message_count = 0usize;
    let mut reasoning_block_count = 0usize;
    let mut failure_code: Option<String> = None;

    macro_rules! ensure_tool_call {
        ($call_id:expr, $name:expr, $input:expr) => {{
            let call_id: &str = $call_id;
            match tool_calls_by_call_id.get(call_id) {
                Some(index) => *index,
                None => {
                    let index = tool_calls.len();
                    tool_calls.push(ToolCall {
                        name: $name,
                        input: $input,
                        output: None,
                        status: ActionStatus::Pending,
                        turn_index: turn_index.max(0) as usize,
                        session_id: session_id.clone(),
                    });
                    tool_calls_by_call_id.insert(call_id.to_string(), index);
                    index
                }
            }
        }};
    }

    macro_rules! ensure_subagent_call {
        ($call_id:expr, $name:expr) => {{
            let call_id: &str = $call_id;
            match subagent_calls_by_call_id.get(call_id) {
                Some(index) => *index,
                None => {
                    let index = subagent_calls.len();
                    subagent_calls.push(SubagentCall {
                        call_id: Some(call_id.to_string()),
                        child_session_id: None,
                        name: $name,
                        remote_url: None,
                        output: None,
                        status: SubagentStatus::Working,
                        turn_index: turn_index.max(0) as usize,
                        session_id: session_id.clone(),
                    });
                    subagent_calls_by_call_id.insert(call_id.to_string(), index);
                    index
                }
            }
        }};
    }

    for event in events {
        if let StreamEventBody::ActionResult(data) = &event.body
            && data.result.parent_call_id().is_some()
        {
            continue;
        }
        match &event.body {
            StreamEventBody::TurnStarted(_) => {
                turn_index += 1;
            }

            StreamEventBody::ActionsRequested(data) => {
                for action in &data.actions {
                    if action.parent_call_id().is_some() {
                        continue;
                    }
                    match action {
                        // eve serializes a workflow tool call as a marked `tool-call` (as adam
                        // now does); older streams carry `workflow-tool-call`, so both
                        // project to the same model-visible tool call.
                        RuntimeActionRequest::ToolCall {
                            parent_call_id: None,
                            call_id,
                            input,
                            tool_name,
                        }
                        | RuntimeActionRequest::WorkflowToolCall {
                            call_id,
                            input,
                            tool_name,
                            ..
                        } => {
                            ensure_tool_call!(call_id, tool_name.clone(), input.clone());
                        }
                        RuntimeActionRequest::LoadSkill { call_id, input } => {
                            ensure_tool_call!(
                                call_id,
                                LOAD_SKILL_TOOL_NAME.to_string(),
                                input.clone()
                            );
                        }
                        _ => {}
                    }
                }
            }

            StreamEventBody::ActionResult(data) => match &data.result {
                RuntimeActionResult::ToolResult(result) => {
                    let index = ensure_tool_call!(
                        &result.call_id,
                        result.tool_name.clone(),
                        JsonObject::new()
                    );
                    tool_calls[index].output = Some(result.output.clone());
                    tool_calls[index].status = action_status(data.status);
                    if data.status == ActionResultStatus::Completed
                        && is_working_task_receipt(&result.output)
                    {
                        ensure_subagent_call!(&result.call_id, result.tool_name.clone());
                    }
                }
                RuntimeActionResult::SubagentResult(result) => {
                    let index =
                        ensure_subagent_call!(result.call_id(), result.subagent_name().to_string());
                    // A working receipt settles dispatch, not the delegated work.
                    if let SubagentResult::Child(child) = result
                        && child.background_task.is_some()
                    {
                        continue;
                    }
                    if subagent_calls[index].output.is_none() {
                        subagent_calls[index].output = Some(result.output().clone());
                    }
                    let cancelled = matches!(
                        result,
                        SubagentResult::Child(child)
                            if matches!(child.outcome.result(), AgentTurnResult::Cancelled)
                    );
                    subagent_calls[index].status = if cancelled {
                        SubagentStatus::Cancelled
                    } else {
                        match data.status {
                            ActionResultStatus::Rejected | ActionResultStatus::Failed => {
                                SubagentStatus::Failed
                            }
                            ActionResultStatus::Completed => SubagentStatus::Completed,
                        }
                    };
                }
                RuntimeActionResult::LoadSkillResult(_) => {}
            },

            StreamEventBody::SubagentCalled(data) => {
                let index = ensure_subagent_call!(&data.call_id, data.name.clone());
                subagent_calls[index].child_session_id = Some(data.child_session_id.clone());
                if let Some(remote) = &data.remote {
                    subagent_calls[index].remote_url = Some(remote.url.clone());
                }
            }

            StreamEventBody::SubagentStarted(data) => {
                ensure_subagent_call!(&data.call_id, data.subagent_name.clone());
            }

            StreamEventBody::SubagentCompleted(data) => {
                let index = ensure_subagent_call!(&data.call_id, data.subagent_name.clone());
                if data.background_task.is_some()
                    || subagent_calls[index].status != SubagentStatus::Working
                {
                    continue;
                }
                subagent_calls[index].output = Some(JsonValue::String(data.output.clone()));
                subagent_calls[index].status = SubagentStatus::Completed;
            }

            StreamEventBody::InputRequested(data) => {
                input_requests.extend(data.requests.iter().cloned());
                for request in &data.requests {
                    ensure_tool_call!(
                        &request.action.call_id,
                        request.action.tool_name.clone(),
                        request.action.input.clone()
                    );
                }
            }

            StreamEventBody::MessageCompleted(data) => {
                if !is_tool_call_finish(data.finish_reason) {
                    message_count += 1;
                }
            }

            StreamEventBody::ReasoningCompleted(_) => {
                reasoning_block_count += 1;
            }

            StreamEventBody::SessionFailed(data) => {
                failure_code = Some(data.code.clone());
            }

            _ => {}
        }
    }

    DerivedFacts {
        tool_call_count: tool_calls.len(),
        subagent_call_count: subagent_calls.len(),
        tool_calls,
        subagent_calls,
        parked: ended_parked_on_input(events),
        input_requests,
        message_count,
        reasoning_block_count,
        failure_code,
    }
}

/// Returns empty derived facts, used when a case produced no events (execution errors,
/// transport failures).
pub fn create_empty_derived_facts() -> DerivedFacts {
    DerivedFacts::default()
}

fn action_status(status: ActionResultStatus) -> ActionStatus {
    match status {
        ActionResultStatus::Completed => ActionStatus::Completed,
        ActionResultStatus::Failed => ActionStatus::Failed,
        ActionResultStatus::Rejected => ActionStatus::Rejected,
    }
}

/// eve's inline shape test for a tool result that is really a background-task receipt:
/// `{ status: "working", taskId: string, agentId: string }`.
fn is_working_task_receipt(output: &JsonValue) -> bool {
    let JsonValue::Object(map) = output else {
        return false;
    };
    map.get("status").and_then(JsonValue::as_str) == Some("working")
        && map.get("taskId").is_some_and(JsonValue::is_string)
        && map.get("agentId").is_some_and(JsonValue::is_string)
}

/// A run ended parked when the last event before the turn epilogue (`turn.completed` →
/// `session.waiting`) is `input.requested`: the harness surfaced HITL requests and stopped
/// without resolving them.
fn ended_parked_on_input(events: &[StreamEvent]) -> bool {
    for event in events.iter().rev() {
        if TURN_EPILOGUE_EVENT_TYPES.contains(&event.event_type()) {
            continue;
        }
        return event.event_type() == "input.requested";
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::conformance::testing::*;

    #[test]
    fn pairs_tool_requests_with_their_results() {
        let events = vec![
            turn_started(0),
            actions_requested_tool(
                "call-1",
                "get_weather",
                serde_json::json!({ "city": "Paris" }),
            ),
            action_result_tool("call-1", "get_weather", serde_json::json!({ "c": 21 })),
            turn_completed(0),
        ];
        let facts = derive_run_facts(&events, &DeriveRunFactsOptions::for_session("s1"));
        assert_eq!(facts.tool_call_count, 1);
        let call = &facts.tool_calls[0];
        assert_eq!(call.name, "get_weather");
        assert_eq!(call.status, ActionStatus::Completed);
        assert_eq!(call.output, Some(serde_json::json!({ "c": 21 })));
        assert_eq!(call.turn_index, 0);
        assert_eq!(call.session_id.as_deref(), Some("s1"));
    }

    #[test]
    fn a_request_without_a_result_stays_pending() {
        let events = vec![
            turn_started(0),
            actions_requested_tool("call-1", "get_weather", serde_json::json!({})),
        ];
        let facts = derive_run_facts(&events, &DeriveRunFactsOptions::default());
        assert_eq!(facts.tool_calls[0].status, ActionStatus::Pending);
        assert_eq!(facts.tool_calls[0].output, None);
    }

    #[test]
    fn load_skill_requests_derive_the_framework_tool_name() {
        let events = vec![
            turn_started(0),
            actions_requested_load_skill("call-1", serde_json::json!({ "skill": "billing" })),
            action_result_tool("call-1", LOAD_SKILL_TOOL_NAME, serde_json::json!("ok")),
        ];
        let facts = derive_run_facts(&events, &DeriveRunFactsOptions::default());
        assert_eq!(facts.tool_calls[0].name, LOAD_SKILL_TOOL_NAME);
        assert_eq!(
            facts.tool_calls[0].input.get("skill").unwrap(),
            &serde_json::json!("billing")
        );
    }

    #[test]
    fn counts_messages_excluding_tool_call_steps_and_counts_reasoning() {
        let events = vec![
            turn_started(0),
            message_completed_tool_calls(),
            message_completed("done"),
            reasoning_completed("thinking"),
        ];
        let facts = derive_run_facts(&events, &DeriveRunFactsOptions::default());
        assert_eq!(facts.message_count, 1);
        assert_eq!(facts.reasoning_block_count, 1);
    }

    #[test]
    fn detects_a_run_parked_on_input() {
        let events = vec![
            turn_started(0),
            input_requested("req-1", "call-1", "confirm"),
            turn_completed(0),
            session_waiting(),
        ];
        let facts = derive_run_facts(&events, &DeriveRunFactsOptions::default());
        assert!(facts.parked);
        assert_eq!(facts.input_requests.len(), 1);
        // The pending approval's tool call is derived too.
        assert_eq!(facts.tool_call_count, 1);
    }

    #[test]
    fn a_completed_run_is_not_parked() {
        let events = vec![turn_started(0), message_completed("hi"), turn_completed(0)];
        assert!(!derive_run_facts(&events, &DeriveRunFactsOptions::default()).parked);
    }

    #[test]
    fn records_the_session_failure_code() {
        let events = vec![turn_started(0), session_failed("model_error", "boom")];
        let facts = derive_run_facts(&events, &DeriveRunFactsOptions::default());
        assert_eq!(facts.failure_code.as_deref(), Some("model_error"));
    }

    #[test]
    fn joins_subagent_lifecycle_events_by_call_id() {
        let events = vec![
            turn_started(0),
            subagent_called("call-1", "researcher", "child-1"),
            subagent_started("call-1", "researcher"),
            subagent_completed("call-1", "researcher", "done"),
        ];
        let facts = derive_run_facts(&events, &DeriveRunFactsOptions::default());
        assert_eq!(facts.subagent_call_count, 1);
        let call = &facts.subagent_calls[0];
        assert_eq!(call.name, "researcher");
        assert_eq!(call.child_session_id.as_deref(), Some("child-1"));
        assert_eq!(call.status, SubagentStatus::Completed);
        assert_eq!(call.output, Some(serde_json::json!("done")));
    }

    #[test]
    fn empty_facts_have_zero_counts() {
        let facts = create_empty_derived_facts();
        assert_eq!(facts.tool_call_count, 0);
        assert_eq!(facts.subagent_call_count, 0);
        assert!(!facts.parked);
        assert!(facts.failure_code.is_none());
    }
}

#[cfg(test)]
#[path = "derive_run_facts_eve_ports.rs"]
mod eve_ports;
