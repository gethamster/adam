// Local and remote subagent dispatch fixture: one root agent with declared subagents/<id>/
// children exercising handle lifecycle, tool visibility and dynamic subagent resolution, plus a
// `remote-loopback` dynamic remote agent that calls back into this same deployment.
//
// Port of eve's `agent/agent.ts`: a `step.started` dynamic model picks, per step, one of eve's
// programmatic mock models (`mockModel({ respond })`, adam: `adam::models::mock_fn`) for the
// principal-forwarding and scheduled-remote evals, and otherwise falls back to the fixture's
// scripted mock (`mock.json`'s `agent-subagents-root`). The hidden-subagent probe stays on that
// scripted queue (its eve responder only returns fixed tool calls/text, which `mock.json` holds).
// Most of eve's other evals are tagged `real-model`; see evals/evals/*.eval.rs for their
// per-eval `t.skip` reasons.

use adam::models::{MockModelRequest, MockModelResponse, MockModelToolCall};
use adam_protocol::model_message::UserMessageContent;
use adam_protocol::user_content::UserContentPart;

use crate::constants::{
    SCHEDULED_REMOTE_CHILD_SCENARIO, SCHEDULED_REMOTE_ROOT_SCENARIO, WORKSPACE_FORWARDING_MARKER,
    WORKSPACE_LOOKUP_MESSAGE,
};

const MOCK_MODEL_CONTEXT_WINDOW_TOKENS: u64 = 1_000_000;

/// Whether `text` is the workspace lookup a child received. eve compares the child's user message
/// with the lookup verbatim; adam's remote create request wraps the caller message in the
/// subagent prompt (`formatSubagentInput`, which ends with `Caller message:\n<message>`), so the
/// lookup is also recognised as that prompt's final line. The parent's own request quotes the
/// lookup as JSON, so it never ends with it.
fn is_workspace_lookup(text: &str) -> bool {
    text == WORKSPACE_LOOKUP_MESSAGE || text.ends_with(&format!("\n{WORKSPACE_LOOKUP_MESSAGE}"))
}

fn user_texts(ctx: &adam::DynamicResolveContext) -> Vec<String> {
    ctx.messages
        .iter()
        .filter_map(|message| match message {
            adam::ModelMessage::User { content, .. } => Some(match content {
                UserMessageContent::Text(text) => text.clone(),
                UserMessageContent::Parts(parts) => parts
                    .iter()
                    .filter_map(|part| match part {
                        UserContentPart::Text { text, .. } => Some(text.as_str()),
                        _ => None,
                    })
                    .collect::<String>(),
            }),
            _ => None,
        })
        .collect()
}

/// eve's `workspaceReader`: reads the caller's workspace label once, then reports the result.
fn workspace_reader(request: &MockModelRequest) -> MockModelResponse {
    for message in request.messages.iter().rev() {
        if message.role == "tool" {
            return message.text.as_str().into();
        }
        if message.role == "user" && is_workspace_lookup(&message.text) {
            break;
        }
    }
    MockModelResponse {
        tool_calls: vec![MockModelToolCall::new(
            "read-workspace-label",
            adam::serde_json::json!({}),
        )],
        ..Default::default()
    }
}

/// eve's `workspaceDispatcher`: creates the remote child on the first forwarding request and
/// continues the same child (by its receipt's `agentId`) on every later one.
fn workspace_dispatcher(request: &MockModelRequest) -> Result<MockModelResponse, String> {
    let request_index = request
        .messages
        .iter()
        .rposition(|message| {
            message.role == "user" && message.text.contains(WORKSPACE_FORWARDING_MARKER)
        });
    let Some(request_index) = request_index else {
        return Ok("The workspace lookup was submitted.".into());
    };
    if request.messages[request_index + 1..]
        .iter()
        .any(|message| message.role == "tool")
    {
        return Ok("The workspace lookup was submitted.".into());
    }
    let agent_id = request
        .tool_results
        .iter()
        .rev()
        .find(|result| result.name == "remote-loopback")
        .and_then(|result| result.output.get("agentId"))
        .and_then(|value| value.as_str())
        .map(str::to_string);
    let request_count = request
        .messages
        .iter()
        .filter(|message| {
            message.role == "user" && message.text.contains(WORKSPACE_FORWARDING_MARKER)
        })
        .count();
    if request_count > 1 && agent_id.is_none() {
        return Err("Workspace continuation has no existing remote agent receipt.".to_string());
    }
    let mut input = adam::serde_json::Map::new();
    if let Some(agent_id) = agent_id {
        input.insert("agentId".into(), agent_id.into());
    }
    input.insert("message".into(), WORKSPACE_LOOKUP_MESSAGE.into());
    Ok(MockModelResponse {
        tool_calls: vec![MockModelToolCall {
            id: Some(format!("workspace-lookup-{request_count}")),
            ..MockModelToolCall::new("remote-loopback", adam::JsonValue::Object(input))
        }],
        ..Default::default()
    })
}

/// eve's `scheduledRemoteModel`.
fn scheduled_remote(request: &MockModelRequest) -> MockModelResponse {
    if request
        .user_messages
        .iter()
        .any(|message| message.contains(SCHEDULED_REMOTE_CHILD_SCENARIO))
    {
        return "SCHEDULED-REMOTE-CHILD-RESULT".into();
    }
    if let Some(remote) = completed_task_output(&request.user_messages, "remote-loopback") {
        return format!("SCHEDULED-REMOTE-FINAL {remote}").into();
    }
    if !request
        .tool_results
        .iter()
        .any(|result| result.id == "scheduled-remote")
    {
        return MockModelResponse {
            tool_calls: vec![MockModelToolCall {
                id: Some("scheduled-remote".to_string()),
                ..MockModelToolCall::new(
                    "remote-loopback",
                    adam::serde_json::json!({ "message": SCHEDULED_REMOTE_CHILD_SCENARIO }),
                )
            }],
            ..Default::default()
        };
    }
    "Weekly report could not be completed before delivery because the analytics query did not return a result.".into()
}

/// eve's `completedTaskOutput`: the named task's completed `result` output from the latest
/// `[Task state]` context message.
fn completed_task_output(messages: &[String], name: &str) -> Option<String> {
    const PREFIX: &str = "[Task state]\n";
    let state = messages
        .iter()
        .rev()
        .find(|message| message.starts_with(PREFIX))?;
    let parsed: adam::JsonValue = adam::serde_json::from_str(&state[PREFIX.len()..]).ok()?;
    let task = parsed.get("tasks")?.as_array()?.iter().find(|task| {
        task.get("name").and_then(|v| v.as_str()) == Some(name)
            && task.get("status").and_then(|v| v.as_str()) == Some("completed")
    })?;
    let output = task.get("output")?;
    (output.get("type").and_then(|v| v.as_str()) == Some("result"))
        .then(|| output.get("data").and_then(|v| v.as_str()).map(str::to_string))
        .flatten()
}

fn mock_selection(model: adam::StaticModel) -> adam::ModelSelection {
    adam::ModelSelection {
        model_context_window_tokens: Some(MOCK_MODEL_CONTEXT_WINDOW_TOKENS),
        ..adam::ModelSelection::from(model)
    }
}

fn select_model(ctx: &adam::DynamicResolveContext) -> adam::ModelSelection {
    let messages = user_texts(ctx);
    // Both models must reach the real authorization boundary, including denied lookups.
    if messages.iter().any(|message| is_workspace_lookup(message)) {
        return mock_selection(adam::models::mock_fn(
            "principal-forwarding-workspace-reader",
            workspace_reader,
        ));
    }
    if messages
        .iter()
        .any(|message| message.contains(WORKSPACE_FORWARDING_MARKER))
    {
        return mock_selection(adam::models::mock_fn(
            "principal-forwarding-workspace-dispatcher",
            workspace_dispatcher,
        ));
    }
    if messages.iter().any(|message| {
        message.contains(SCHEDULED_REMOTE_ROOT_SCENARIO)
            || message.contains(SCHEDULED_REMOTE_CHILD_SCENARIO)
    }) {
        return mock_selection(adam::models::mock_fn(
            "scheduled-remote-completion",
            scheduled_remote,
        ));
    }
    e2e_config::e2e_model_selection("agent-subagents-root")
}

adam::agent! {
    model: adam::dynamic!(model {
        "step.started": |_event, ctx: adam::DynamicResolveContext| async move {
            Ok::<_, ::std::convert::Infallible>(select_model(&ctx))
        },
    }),
    reasoning: "high",
}
