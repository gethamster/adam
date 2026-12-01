// A direct Rust port of eve's programmatic `mockModel(respond)` (`agent/agent.ts`): the root
// coordinator ("Alice") for every background-task scenario this fixture exercises. Follows the
// same pattern `e2e/fixtures/agent-workflow-tools/agent/agent.rs` established for a stateful
// `respond()` mock: `MockModel::respond`/`respond_async` registered once via
// `adam::model::resolve::register_mock_model`, so this agent needs no `mock.json` entry of its
// own. `agent/lib/lifecycle-model.ts` is ported as `lifecycle_model` below in the same file
// (eve's `lifecycleModel` helper is only ever called from this `respond()`).
use std::sync::OnceLock;

use adam::model::mock::{
    MockModelRequest, MockModelResponse, MockModelToolCall, MockModelToolResult, MockModelUsage,
};

use crate::support::lifecycle::AUTH_SNAPSHOT_MARKER;

const TASK_STATE_LABEL: &str = "[Task state]\n";
const CHILD_TOOL_SURFACE_SCENARIO: &str =
    "Alice asks Bob to summarize the available tools for a background task.";

adam::agent! {
    // eve additionally spreads `e2eAgentConfig()`; adam fixtures author every field explicitly.
    model: fixture_tasks_root_model(),
    model_context_window_tokens: 10_000_000,
    limits: {
        session_usage: adam::SessionUsageLimit::new(|usage| Ok(usage.window.input_tokens >= 1_000_000)),
    },
}

fn fixture_tasks_root_model() -> adam::StaticModel {
    adam::model::resolve::register_mock_model("fixture-tasks-root", respond_model());
    adam::models::mock("fixture-tasks-root")
}

fn respond_model() -> adam::model::mock::MockModel {
    adam::model::mock::MockModel::respond(respond).with_model_id("fixture-tasks-root")
}

fn respond(request: MockModelRequest) -> MockModelResponse {
    if let Some(lifecycle) = lifecycle_model(&request) {
        return lifecycle;
    }
    if request.user_messages.iter().any(|m| m == CHILD_TOOL_SURFACE_SCENARIO) {
        return child_tool_surface_report(&request);
    }
    if request.user_messages.iter().any(|m| m == "TASK-BATCHING-BENCHMARK") {
        return batching_benchmark(&request);
    }

    // Framework announcements are model context, not scenario turns.
    let message = request
        .user_messages
        .iter()
        .rev()
        .find(|entry| is_scenario_message(entry))
        .cloned()
        .unwrap_or_default();

    if message == "TUI-HANG-IN-PROCESS" {
        return start_hang_lab_tool(
            &request,
            "hold-in-process",
            "hold_in_process",
            adam::serde_json::json!({ "durationMs": 45_000 }),
        );
    }
    if message == "TUI-HANG-WORKFLOW" {
        return start_hang_lab_tool(
            &request,
            "hold-workflow",
            "hold_workflow",
            adam::serde_json::json!({ "duration": "45s" }),
        );
    }
    if message == "TUI-HANG-COMMAND" {
        return start_hang_lab_tool(
            &request,
            "hold-command",
            "hold_command",
            adam::serde_json::json!({ "durationSeconds": 45 }),
        );
    }
    if message == "TUI-HANG-SUBAGENT" {
        return start_hang_lab_tool(
            &request,
            "hold-subagent",
            "hang-worker",
            adam::serde_json::json!({ "message": "Hold for 45 seconds." }),
        );
    }
    if message.contains("TASK-FANOUT-INTERACTIVE-CHECK") {
        return MockModelResponse::from("TASK-FANOUT-INTERACTIVE-OK");
    }
    if message.contains("TASK-CANCEL-NOW") {
        return cancel_worker_task(&request);
    }
    if message.contains("CHILD-TASK-EXCLUSIVITY-RACE") {
        return race_busy_worker(&request);
    }
    if let Some(rest) = message.strip_prefix("CHILD-TASK-EXCLUSIVITY-LATER ") {
        return later_busy_worker(&request, rest);
    }
    if message == "TASK-AUTH-SNAPSHOT-ROOT" {
        return report_auth_snapshot_turn(&request, "task-auth-snapshot-root", "TASK-AUTH-SNAPSHOT-ROOT-ACK");
    }
    if message == "TASK-AUTH-SNAPSHOT-LATER" {
        return report_auth_snapshot_turn(&request, "task-auth-snapshot-later", "TASK-AUTH-SNAPSHOT-LATER-ACK");
    }
    if let Some(rest) = message.strip_prefix("TASK-AUTH-SNAPSHOT ") {
        return start_auth_snapshot_task(&request, rest);
    }
    if let Some(rest) = message.strip_prefix("TASK-A2-CHILD-FAILURE-VERIFY ") {
        return inspect_terminal_task(&request, "task-a2-child-failure-verify", "TASK-A2-FAILED", rest, Some("failed"));
    }
    if let Some(rest) = message.strip_prefix("TASK-A3-UNKNOWN-VERIFY ") {
        return inspect_terminal_task(&request, "task-a3-unknown-verify", "TASK-A3-UNKNOWN", rest, Some("failed"));
    }
    if let Some(rest) = message.strip_prefix("TASK-D6-PARTIAL-FANOUT-VERIFY ") {
        return inspect_terminal_task(&request, "task-d6-partial-fanout-verify", "TASK-D6-STATUS", rest, Some("completed"));
    }
    if let Some(rest) = message.strip_prefix("TASK-D6-PARTIAL-FANOUT-UNKNOWN ") {
        return inspect_terminal_task(&request, "task-d6-partial-fanout-unknown", "TASK-D6-UNKNOWN", rest, None);
    }
    if let Some(rest) = message.strip_prefix("TASK-C7-AUTHORIZATION-VERIFY ") {
        return inspect_terminal_task(&request, "task-c7-authorization-verify", "TASK-C7-STATUS", rest, Some("completed"));
    }
    if let Some(rest) = message.strip_prefix("TASK-C8-REMOTE-VERIFY ") {
        return inspect_terminal_task(&request, "task-c8-remote-verify", "TASK-C8-STATUS", rest, Some("completed"));
    }
    if message.contains("TASK-C8-REMOTE-CHILD") {
        return run_remote_gate(&request);
    }
    if let Some(_rest) = message.strip_prefix("Background task ") {
        // Scenarios that act on wake notifications route to their script; every other scenario
        // acknowledges them without running tools. The exclusivity race delegates so a
        // completion notification that coalesces into the RACE turn still runs the same-batch
        // sends.
        if request.user_messages.iter().any(|m| m == "TASK-FAN-IN") {
            return fan_in_notification(&request);
        }
        if request.user_messages.iter().any(|m| m == "CHILD-TASK-EXCLUSIVITY-RACE") {
            return race_busy_worker(&request);
        }
        return MockModelResponse::from("TASK-NOTIFICATION-ACK");
    }

    if message == "TASK-FANOUT-PARENT-UPDATES" {
        return fanout_tasks(&request, 10);
    }
    if message == "TASK-PARENT-WAKE-UPDATES" {
        return fanout_tasks(&request, 3);
    }
    if message == "TASK-FAN-IN" {
        return fan_in_tasks(&request);
    }
    if message == "TASK-FAN-IN-STATUS" {
        return fan_in_notification(&request);
    }
    if message == "TASK-CANCEL-SETUP" {
        return setup_cancel_worker(&request);
    }
    if let Some(rest) = message.strip_prefix("TASK-CANCEL-VERIFY ") {
        return inspect_terminal_task(&request, "task-cancel-verify", "TASK-CANCEL-STATUS", rest, Some("cancelled"));
    }
    if let Some(rest) = message.strip_prefix("TASK-HITL-VERIFY ") {
        return inspect_terminal_task(&request, "task-hitl-verify", "TASK-HITL-STATUS", rest, Some("completed"));
    }
    if let Some(rest) = message.strip_prefix("TASK-INPUT-BATCH-VERIFY ") {
        return inspect_terminal_task(&request, "task-input-batch-verify", "TASK-INPUT-BATCH-STATUS", rest, Some("completed"));
    }
    if let Some(rest) = message.strip_prefix("CHILD-TASK-EXCLUSIVITY-VERIFY ") {
        return inspect_terminal_task(&request, "child-task-exclusivity-verify", "CHILD-TASK-EXCLUSIVITY-STATUS", rest, Some("completed"));
    }
    if message == "TASK-HITL-ROUTING" {
        return start_approval_worker(&request, "task-hitl-worker", "TASK-HITL-STARTED", false);
    }
    if message == "TUI-IDLE-WORK-REPRO" {
        return start_approval_worker(
            &request,
            &format!("tui-idle-work-repro-{}", scenario_user_message_count(&request)),
            "TUI-IDLE-WORK-STARTED",
            true,
        );
    }
    if message == "TASK-C7-AUTHORIZATION" {
        return start_approval_worker(&request, "task-c7-authorization-worker", "TASK-C7-STARTED", false);
    }
    if message == "TASK-C8-REMOTE-HITL" {
        return start_remote_worker(&request);
    }
    if message == "TASK-INPUT-BATCH-ORDERING" {
        return start_approval_worker(&request, "task-input-batch-worker", "TASK-INPUT-BATCH-STARTED", false);
    }
    if message == "TASK-CONTINUATION-HITL-SETUP" {
        return start_approval_worker(&request, "task-continuation-hitl-worker", "TASK-CONTINUATION-HITL-READY", false);
    }
    if let Some(rest) = message.strip_prefix("TASK-CONTINUATION-HITL-SEND ") {
        return continue_approval_worker(&request, rest);
    }
    if message == "CHILD-TASK-EXCLUSIVITY-SETUP" {
        return setup_busy_worker(&request);
    }
    if message == "TASK-A2-CHILD-FAILURE" {
        return start_failing_busy_worker(&request);
    }
    if message == "TASK-A3-DISPATCH-START-FAILURE" {
        return start_unstartable_worker(&request);
    }
    if message == "TASK-D6-PARTIAL-FANOUT-FAILURE" {
        return partial_failure_fanout(&request);
    }

    MockModelResponse::from(format!("Mock reply: {message}"))
}

fn start_hang_lab_tool(
    request: &MockModelRequest,
    call_id_prefix: &str,
    name: &str,
    input: adam::JsonValue,
) -> MockModelResponse {
    let call_id = format!("{call_id_prefix}-{}", scenario_user_message_count(request));
    if result_by_id(request, &call_id).is_none() {
        return tool_call(&call_id, name, input);
    }
    MockModelResponse::from(format!("TUI-HANG-LAB-COMPLETE:{call_id_prefix}"))
}

fn start_auth_snapshot_task(request: &MockModelRequest, message: &str) -> MockModelResponse {
    let auth_call_id = "task-auth-snapshot-creator";
    if result_by_id(request, auth_call_id).is_none() {
        return auth_snapshot_tool_call(auth_call_id);
    }
    let call_id = "task-auth-snapshot";
    if result_by_id(request, call_id).is_some() {
        return MockModelResponse::from("TASK-AUTH-SNAPSHOT-STARTED");
    }
    let key = message.split(' ').next_back().expect("non-empty message");
    tool_call(
        call_id,
        "lifecycle_task",
        adam::serde_json::json!({
            "child": false,
            "delayedAuthChild": true,
            "key": key,
            "marker": AUTH_SNAPSHOT_MARKER,
        }),
    )
}

fn report_auth_snapshot_turn(request: &MockModelRequest, call_id: &str, acknowledgement: &str) -> MockModelResponse {
    if result_by_id(request, call_id).is_none() {
        auth_snapshot_tool_call(call_id)
    } else {
        MockModelResponse::from(acknowledgement)
    }
}

fn auth_snapshot_tool_call(call_id: &str) -> MockModelResponse {
    tool_call(call_id, "snapshot_whoami", adam::serde_json::json!({}))
}

fn child_tool_surface_report(request: &MockModelRequest) -> MockModelResponse {
    let task = latest_task_state(&request.user_messages)
        .and_then(|state| state.tasks.into_iter().find(|task| task.status == "completed"));
    if let Some(task) = task {
        let data = task
            .output
            .filter(|output| output.kind == "result")
            .and_then(|output| output.data.as_str().map(str::to_string));
        return MockModelResponse::from(
            data.expect("the completed child did not return a tool report"),
        );
    }
    if result_by_id(request, "task-child-tool-surface").is_none() {
        return tool_call(
            "task-child-tool-surface",
            "tool-surface-worker",
            adam::serde_json::json!({
                "message": "Bob, list your available tool names and return your final report to Alice.",
            }),
        );
    }
    MockModelResponse::from("TASK-CHILD-TOOL-SURFACE-STARTED")
}

struct TaskState {
    tasks: Vec<TaskStateEntry>,
}

struct TaskStateEntry {
    status: String,
    output: Option<TaskStateOutput>,
}

struct TaskStateOutput {
    kind: String,
    data: adam::JsonValue,
}

fn latest_task_state(messages: &[String]) -> Option<TaskState> {
    let message = messages.iter().rev().find(|entry| entry.starts_with(TASK_STATE_LABEL))?;
    let parsed: adam::JsonValue =
        adam::serde_json::from_str(&message[TASK_STATE_LABEL.len()..]).expect("invalid task state JSON");
    let tasks = parsed.get("tasks")?.as_array()?.iter().map(|task| TaskStateEntry {
        status: task.get("status").and_then(|v| v.as_str()).unwrap_or_default().to_string(),
        output: task.get("output").and_then(|output| {
            Some(TaskStateOutput {
                kind: output.get("type")?.as_str()?.to_string(),
                data: output.get("data").cloned().unwrap_or(adam::JsonValue::Null),
            })
        }),
    }).collect();
    Some(TaskState { tasks })
}

fn fanout_tasks(request: &MockModelRequest, size: usize) -> MockModelResponse {
    let pending: Vec<usize> = (1..=size)
        .filter(|index| result_by_id(request, &format!("task-fanout-{index}")).is_none())
        .collect();
    if !pending.is_empty() {
        return MockModelResponse {
            text: None,
            tool_calls: pending
                .into_iter()
                .map(|index| MockModelToolCall {
                    name: "fanout-worker".to_string(),
                    input: Some(adam::serde_json::json!({ "message": format!("FANOUT-WORKER-{index}") })),
                    id: Some(format!("task-fanout-{index}")),
                })
                .collect(),
            usage: None,
        };
    }
    MockModelResponse::from("TASK-FANOUT-STARTED")
}

fn batching_benchmark(request: &MockModelRequest) -> MockModelResponse {
    let message = request
        .user_messages
        .iter()
        .rev()
        .find(|entry| entry.starts_with("TASK-BATCHING-") || entry.starts_with("Background task task_"));
    if message.map(String::as_str) == Some("TASK-BATCHING-QUESTION") {
        return MockModelResponse::from("56");
    }
    if message.map(String::as_str) == Some("TASK-BATCHING-BENCHMARK") {
        return fanout_tasks(request, 10);
    }
    if message.is_some_and(|m| m.ends_with("needs input.")) {
        return MockModelResponse::from("TASK-NOTIFICATION-ACK");
    }

    let Some(state) = latest_task_state(&request.user_messages) else {
        return MockModelResponse::from("TASK-FANOUT-STARTED");
    };
    assert!(
        !state.tasks.iter().any(|task| task.status == "pending"),
        "A completion invoked the parent model before its cohort settled."
    );
    let mut results: Vec<String> = state
        .tasks
        .into_iter()
        .filter_map(|task| {
            let output = task.output?;
            if output.kind == "result" {
                output.data.as_str().map(str::to_string)
            } else {
                None
            }
        })
        .collect();
    results.sort();
    MockModelResponse::from(
        adam::serde_json::json!({ "report": "TASK-BATCHING-REPORT", "results": results }).to_string(),
    )
}

const FAN_IN_CALL_IDS: [&str; 2] = ["task-fan-in-1", "task-fan-in-2"];

fn fan_in_tasks(request: &MockModelRequest) -> MockModelResponse {
    let pending: Vec<&str> = FAN_IN_CALL_IDS
        .into_iter()
        .filter(|id| result_by_id(request, id).is_none())
        .collect();
    if !pending.is_empty() {
        return MockModelResponse {
            text: None,
            tool_calls: pending
                .into_iter()
                .map(|id| MockModelToolCall {
                    name: "fanout-worker".to_string(),
                    input: Some(adam::serde_json::json!({
                        "message": format!("Run the release gate, then return {}.", id.to_uppercase()),
                    })),
                    id: Some(id.to_string()),
                })
                .collect(),
            usage: None,
        };
    }
    MockModelResponse::from("TASK-FAN-IN-STARTED")
}

/// The model-side join derives completion from the result-bearing notifications already in
/// history.
fn fan_in_notification(request: &MockModelRequest) -> MockModelResponse {
    let task_ids: Vec<String> = FAN_IN_CALL_IDS
        .into_iter()
        .filter_map(|id| find_task_id_in_result(result_by_id(request, id)))
        .collect();
    assert!(
        task_ids.len() == FAN_IN_CALL_IDS.len(),
        "Fan-in notification arrived before both task receipts."
    );
    if task_ids.iter().all(|task_id| has_task_notification(request, task_id, "completed")) {
        MockModelResponse::from("TASK-FAN-IN-COMPLETE")
    } else {
        MockModelResponse::from("TASK-FAN-IN-WAITING")
    }
}

fn setup_cancel_worker(request: &MockModelRequest) -> MockModelResponse {
    if result_by_id(request, "task-cancel-worker").is_none() {
        return tool_call(
            "task-cancel-worker",
            "fanout-worker",
            adam::serde_json::json!({ "message": "Run the release gate, then return CANCEL-WORKER-DONE." }),
        );
    }
    MockModelResponse::from("TASK-CANCEL-READY")
}

fn cancel_worker_task(request: &MockModelRequest) -> MockModelResponse {
    let call_id = format!("task-cancel-call-{}", scenario_user_message_count(request));
    if result_by_id(request, &call_id).is_none() {
        let task_id = find_task_id_in_result(result_by_id(request, "task-cancel-worker"))
            .expect("Cancel scenario has no initial task id.");
        return tool_call(&call_id, "task_cancel", adam::serde_json::json!({ "taskIds": [task_id] }));
    }
    MockModelResponse::from("TASK-CANCEL-DONE")
}

fn start_approval_worker(
    request: &MockModelRequest,
    call_id: &str,
    completed_text: &str,
    delayed: bool,
) -> MockModelResponse {
    if result_by_id(request, call_id).is_none() {
        let message = if call_id == "task-c7-authorization-worker" {
            "Run the C7 authorization mode, then return C7-AUTHORIZATION-COMPLETE.".to_string()
        } else if delayed {
            "Wait twenty seconds before the approval gates, then run three approval gates in order and return CHILD-GATES-COMPLETE.".to_string()
        } else if call_id == "task-hitl-worker" {
            "Run three approval gates in order, then return CHILD-GATES-COMPLETE.".to_string()
        } else {
            "Run both approval gates in order, then return CHILD-GATES-COMPLETE.".to_string()
        };
        return tool_call(call_id, "approval-worker", adam::serde_json::json!({ "message": message }));
    }
    MockModelResponse::from(completed_text)
}

fn start_remote_worker(request: &MockModelRequest) -> MockModelResponse {
    let call_id = "task-c8-remote-worker";
    if result_by_id(request, call_id).is_none() {
        return tool_call(
            call_id,
            "remote-loopback",
            adam::serde_json::json!({
                "message": "TASK-C8-REMOTE-CHILD Run the remote gate, then return its principal marker verbatim.",
            }),
        );
    }
    MockModelResponse::from("TASK-C8-STARTED")
}

fn run_remote_gate(request: &MockModelRequest) -> MockModelResponse {
    let call_id = "task-c8-remote-gate";
    let Some(result) = result_by_id(request, call_id) else {
        return tool_call(call_id, "remote_gate", adam::serde_json::json!({ "marker": "C8" }));
    };
    let marker = find_string_with_prefix(&result.output, "C8-REMOTE-PRINCIPAL:")
        .expect("Remote gate returned no principal marker.");
    MockModelResponse::from(format!("C8-REMOTE-COMPLETE {marker}"))
}

fn inspect_terminal_task(
    request: &MockModelRequest,
    call_id_prefix: &str,
    completed_text: &str,
    message: &str,
    status: Option<&str>,
) -> MockModelResponse {
    let Some(task_id) = task_id_pattern().find(message).map(|m| m.as_str().to_string()) else {
        panic!("Verification message has no task id: {message}");
    };
    if let Some(status) = status
        && !has_task_notification(request, &task_id, status)
    {
        return MockModelResponse::from(format!("{completed_text}-WAITING"));
    }
    let call_id = format!("{call_id_prefix}-{}", scenario_user_message_count(request));
    if result_by_id(request, &call_id).is_none() {
        return tool_call(&call_id, "task_cancel", adam::serde_json::json!({ "taskIds": [task_id] }));
    }
    MockModelResponse::from(completed_text)
}

fn has_task_notification(request: &MockModelRequest, task_id: &str, status: &str) -> bool {
    let status_text = if status == "failed" {
        " failed.".to_string()
    } else {
        format!(" is {status}.")
    };
    let prefix = format!("Background task {task_id} (");
    request
        .user_messages
        .iter()
        .any(|entry| entry.contains(&prefix) && entry.contains(&status_text))
}

fn is_scenario_message(message: &str) -> bool {
    !(message.starts_with("[Agents]")
        || message.starts_with("[Task state]")
        || message.starts_with("Background task reporting")
        || message.starts_with("Background task control"))
}

fn scenario_user_message_count(request: &MockModelRequest) -> usize {
    request.user_messages.iter().filter(|m| is_scenario_message(m)).count()
}

fn setup_busy_worker(request: &MockModelRequest) -> MockModelResponse {
    if result_by_id(request, "child-task-exclusivity-initial-worker").is_none() {
        return tool_call(
            "child-task-exclusivity-initial-worker",
            "busy-worker",
            adam::serde_json::json!({ "message": "Return BUSY-WORKER-INITIAL." }),
        );
    }
    MockModelResponse::from("CHILD-TASK-EXCLUSIVITY-READY")
}

fn start_failing_busy_worker(request: &MockModelRequest) -> MockModelResponse {
    let call_id = "task-a2-failing-busy-worker";
    if result_by_id(request, call_id).is_none() {
        return tool_call(
            call_id,
            "busy-worker",
            adam::serde_json::json!({ "message": "TASK-A2-BUSY-WORKER-FAILURE" }),
        );
    }
    MockModelResponse::from("TASK-A2-CHILD-FAILURE-STARTED")
}

fn start_unstartable_worker(request: &MockModelRequest) -> MockModelResponse {
    let call_id = "task-a3-unstartable-worker";
    if result_by_id(request, call_id).is_none() {
        return tool_call(
            call_id,
            "unstartable-worker",
            adam::serde_json::json!({ "message": "TASK-A3-INTENTIONAL-START-FAILURE" }),
        );
    }
    MockModelResponse::from("TASK-A3-PARENT-SURVIVED")
}

const PARTIAL_FANOUT_CALLS: [(&str, &str, &str); 3] = [
    ("task-d6-success-first", "TASK-D6-FIRST-SUCCESS", "busy-worker"),
    ("task-d6-failure-middle", "TASK-D6-INTENTIONAL-START-FAILURE", "unstartable-worker"),
    ("task-d6-success-third", "TASK-D6-THIRD-SUCCESS", "busy-worker"),
];

fn partial_failure_fanout(request: &MockModelRequest) -> MockModelResponse {
    let pending: Vec<(&str, &str, &str)> = PARTIAL_FANOUT_CALLS
        .into_iter()
        .filter(|(id, _, _)| result_by_id(request, id).is_none())
        .collect();
    if !pending.is_empty() {
        return MockModelResponse {
            text: None,
            tool_calls: pending
                .into_iter()
                .map(|(id, message, name)| MockModelToolCall {
                    name: name.to_string(),
                    input: Some(adam::serde_json::json!({ "message": message })),
                    id: Some(id.to_string()),
                })
                .collect(),
            usage: None,
        };
    }
    MockModelResponse::from("TASK-D6-PARTIAL-FANOUT-STARTED")
}

fn race_busy_worker(request: &MockModelRequest) -> MockModelResponse {
    let first = result_by_id(request, "child-task-exclusivity-send-a");
    let second = result_by_id(request, "child-task-exclusivity-send-b");
    if first.is_none() && second.is_none() {
        let initial = result_by_id(request, "child-task-exclusivity-initial-worker");
        let agent_id = initial
            .and_then(|result| find_agent_id(&result.output))
            .expect("Busy-worker race has no initial agent id.");
        return MockModelResponse {
            text: None,
            tool_calls: vec![
                MockModelToolCall {
                    name: "busy-worker".to_string(),
                    input: Some(adam::serde_json::json!({
                        "agentId": agent_id,
                        "message": "EXCLUSIVITY-GATE: Return BUSY-WORKER-A.",
                    })),
                    id: Some("child-task-exclusivity-send-a".to_string()),
                },
                MockModelToolCall {
                    name: "busy-worker".to_string(),
                    input: Some(adam::serde_json::json!({
                        "agentId": agent_id,
                        "message": "EXCLUSIVITY-GATE: Return BUSY-WORKER-B.",
                    })),
                    id: Some("child-task-exclusivity-send-b".to_string()),
                },
            ],
            usage: None,
        };
    }
    MockModelResponse::from("CHILD-TASK-EXCLUSIVITY-RACE-DONE")
}

fn later_busy_worker(request: &MockModelRequest, message: &str) -> MockModelResponse {
    if result_by_id(request, "child-task-exclusivity-later").is_none() {
        let agent_id =
            find_agent_id_in_text(message).expect("Later exclusivity continuation has no agent id.");
        return tool_call(
            "child-task-exclusivity-later",
            "busy-worker",
            adam::serde_json::json!({ "agentId": agent_id, "message": "Return BUSY-WORKER-LATER." }),
        );
    }
    MockModelResponse::from("CHILD-TASK-EXCLUSIVITY-LATER-DONE")
}

fn continue_approval_worker(request: &MockModelRequest, message: &str) -> MockModelResponse {
    let call_id = "task-continuation-hitl-send";
    if result_by_id(request, call_id).is_none() {
        let agent_id = find_agent_id_in_text(message).expect("Continuation HITL has no agent id.");
        return tool_call(
            call_id,
            "approval-worker",
            adam::serde_json::json!({
                "message": "Run four continuation approval gates in order, then return CHILD-GATES-COMPLETE.",
                "agentId": agent_id,
            }),
        );
    }
    MockModelResponse::from("TASK-CONTINUATION-HITL-STARTED")
}

fn result_by_id<'a>(request: &'a MockModelRequest, id: &str) -> Option<&'a MockModelToolResult> {
    request.tool_results.iter().find(|result| result.id == id)
}

fn task_id_pattern() -> &'static regex::Regex {
    static PATTERN: OnceLock<regex::Regex> = OnceLock::new();
    PATTERN.get_or_init(|| regex::Regex::new(r"(?i)task_[a-z0-9]+").expect("valid regex"))
}

fn agent_id_pattern() -> &'static regex::Regex {
    static PATTERN: OnceLock<regex::Regex> = OnceLock::new();
    PATTERN.get_or_init(|| regex::Regex::new(r"ag_[^\s<>]+").expect("valid regex"))
}

fn find_task_id_in_result(result: Option<&MockModelToolResult>) -> Option<String> {
    find_task_id(&result?.output)
}

fn find_task_id(value: &adam::JsonValue) -> Option<String> {
    match value {
        adam::JsonValue::String(text) => task_id_pattern().find(text).map(|m| m.as_str().to_string()),
        adam::JsonValue::Array(items) => items.iter().find_map(find_task_id),
        adam::JsonValue::Object(map) => {
            if let Some(adam::JsonValue::String(task_id)) = map.get("taskId") {
                return Some(task_id.clone());
            }
            map.values().find_map(find_task_id)
        }
        _ => None,
    }
}

fn find_agent_id_in_text(text: &str) -> Option<String> {
    agent_id_pattern().find(text).map(|m| m.as_str().to_string())
}

/// eve's `findAgentId`: a string is scanned with the agent-id pattern; an object's own `agentId`
/// wins before its nested values are searched.
fn find_agent_id(value: &adam::JsonValue) -> Option<String> {
    match value {
        adam::JsonValue::String(text) => find_agent_id_in_text(text),
        adam::JsonValue::Array(items) => items.iter().find_map(find_agent_id),
        adam::JsonValue::Object(map) => match map.get("agentId") {
            Some(adam::JsonValue::String(agent_id)) => Some(agent_id.clone()),
            _ => map.values().find_map(find_agent_id),
        },
        _ => None,
    }
}

fn find_string_with_prefix(value: &adam::JsonValue, prefix: &str) -> Option<String> {
    match value {
        adam::JsonValue::String(text) => text.starts_with(prefix).then(|| text.clone()),
        adam::JsonValue::Array(items) => items.iter().find_map(|item| find_string_with_prefix(item, prefix)),
        adam::JsonValue::Object(map) => map.values().find_map(|item| find_string_with_prefix(item, prefix)),
        _ => None,
    }
}

fn tool_call(id: &str, name: &str, input: adam::JsonValue) -> MockModelResponse {
    MockModelResponse {
        text: None,
        tool_calls: vec![MockModelToolCall {
            name: name.to_string(),
            input: Some(input),
            id: Some(id.to_string()),
        }],
        usage: None,
    }
}

// --- agent/lib/lifecycle-model.ts ---

const LIFECYCLE_SCENARIO: &str = "Alice coordinates Bob's lifecycle ordering check.";
const CROSS_TURN_SCENARIO: &str = "Alice launches two pieces of work in separate user turns.";

fn lifecycle_model(request: &MockModelRequest) -> Option<MockModelResponse> {
    let setup = request
        .user_messages
        .iter()
        .find(|message| message.starts_with(LIFECYCLE_SCENARIO) || message.starts_with(CROSS_TURN_SCENARIO))?;
    let key = setup.split(' ').next_back().expect("non-empty scenario message").to_string();
    let cross_turn = setup.starts_with(CROSS_TURN_SCENARIO);
    let completion = completion_pattern();
    let message = request
        .user_messages
        .iter()
        .rev()
        .find(|entry| entry.starts_with("Alice ") || completion.is_match(entry))
        .cloned()
        .unwrap_or_default();

    let call = |marker: &str| MockModelToolCall {
        name: "lifecycle_task".to_string(),
        input: Some(adam::serde_json::json!({
            "key": key,
            "marker": marker,
            "child": !cross_turn && marker == "B",
        })),
        id: Some(format!("lifecycle-{marker}")),
    };
    let zero_usage = || Some(MockModelUsage { input_tokens: Some(0), output_tokens: Some(0) });

    if message == "Alice checks that Bob's terminal session has no retained handle." {
        let agents = request
            .messages
            .iter()
            .rev()
            .find(|entry| entry.text.starts_with("[Agents]"))
            .map(|entry| entry.text.as_str())
            .unwrap_or_default();
        let ids: Vec<String> = agent_ref_pattern()
            .captures_iter(agents)
            .map(|captures| captures[1].to_string())
            .collect();
        return Some(MockModelResponse {
            text: Some(adam::serde_json::to_string(&ids).unwrap_or_default()),
            tool_calls: vec![],
            usage: zero_usage(),
        });
    }
    if completion.is_match(&message) {
        // Report only what the runtime actually delivered, without model-side batching.
        let notifications: Vec<&String> =
            request.user_messages.iter().filter(|entry| completion.is_match(entry)).collect();
        return Some(MockModelResponse {
            text: Some(
                adam::serde_json::json!({ "report": "LIFECYCLE-REPORT", "notifications": notifications })
                    .to_string(),
            ),
            tool_calls: vec![],
            usage: zero_usage(),
        });
    }
    if message == "Alice keeps the parent active while Bob finishes." {
        return Some(if result_by_id(request, "lifecycle-hold").is_none() {
            MockModelResponse {
                text: None,
                tool_calls: vec![MockModelToolCall {
                    name: "lifecycle_hold".to_string(),
                    input: Some(adam::serde_json::json!({ "key": key })),
                    id: Some("lifecycle-hold".to_string()),
                }],
                usage: zero_usage(),
            }
        } else {
            MockModelResponse {
                text: Some("PARENT-RELEASED".to_string()),
                tool_calls: vec![],
                usage: zero_usage(),
            }
        });
    }
    if message == "Alice checks that the other piece of work is still pending." {
        return Some(MockModelResponse {
            text: Some("PENDING-CHECK-ACK".to_string()),
            tool_calls: vec![],
            usage: zero_usage(),
        });
    }
    if message == "Alice performs the final metered accounting check." {
        return Some(MockModelResponse {
            text: Some("ACCOUNTING-CHECK".to_string()),
            tool_calls: vec![],
            usage: Some(MockModelUsage { input_tokens: Some(999_790), output_tokens: Some(0) }),
        });
    }
    if message == "Alice checks the remaining session budget." {
        return Some(MockModelResponse {
            text: Some("B-USAGE-WAS-NOT-ACCUMULATED".to_string()),
            tool_calls: vec![],
            usage: zero_usage(),
        });
    }
    if message == "Alice confirms that all completion deliveries have been observed." {
        return Some(MockModelResponse {
            text: Some("DRAIN-ACK".to_string()),
            tool_calls: vec![],
            usage: zero_usage(),
        });
    }

    let markers: Vec<&str> = if cross_turn {
        vec![
            if request.user_messages.iter().any(|m| m == "Alice now launches the second piece of work.") {
                "B"
            } else {
                "A"
            },
        ]
    } else {
        vec!["A", "B"]
    };
    let pending: Vec<&str> = markers
        .iter()
        .copied()
        .filter(|marker| result_by_id(request, &format!("lifecycle-{marker}")).is_none())
        .collect();
    Some(if !pending.is_empty() {
        MockModelResponse {
            text: None,
            tool_calls: pending.into_iter().map(call).collect(),
            usage: zero_usage(),
        }
    } else {
        MockModelResponse {
            text: Some(format!("LAUNCHED:{}", markers.join(","))),
            tool_calls: vec![],
            usage: zero_usage(),
        }
    })
}

fn completion_pattern() -> &'static regex::Regex {
    static PATTERN: OnceLock<regex::Regex> = OnceLock::new();
    PATTERN.get_or_init(|| {
        regex::Regex::new(r"^Background task task_[a-z0-9]+ \([^)]+\) is completed\.").expect("valid regex")
    })
}

fn agent_ref_pattern() -> &'static regex::Regex {
    static PATTERN: OnceLock<regex::Regex> = OnceLock::new();
    PATTERN.get_or_init(|| regex::Regex::new(r#"<agent id="([^"]+)""#).expect("valid regex"))
}
