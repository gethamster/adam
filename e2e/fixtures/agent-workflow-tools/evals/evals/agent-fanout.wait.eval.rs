use std::collections::BTreeSet;

use adam_evals::{ActionStatus, EvalAssertions, EventMatch, ToolCallMatchOptions, ValueMatcher};
use adam_protocol::JsonValue;

/// `fanout_agents` (`agent/tools/fanout_agents.rs`) calls two `workflow-marker` subagents in
/// parallel and returns both inline results.
#[adam::eval(
    description: "An authored waiting workflow tool blocks on two parallel agent() calls and returns both inline results.",
    timeout_ms: 60_000,
)]
async fn agent_fanout_wait(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t.send_text("WORKFLOW-AGENT-FANOUT-START").await?;
    turn.expect_ok()?;
    turn.called_tool(
        "fanout_agents",
        ToolCallMatchOptions::default()
            .count(1)
            .status(ActionStatus::Completed),
    );
    turn.event(
        EventMatch::new("subagent.called")
            .data(ValueMatcher::object([(
                "name",
                ValueMatcher::from("workflow-marker"),
            )]))
            .count(2),
    );
    turn.events_satisfy(
        "parallel invocations keep distinct calls and child sessions",
        |events| {
            let calls: Vec<JsonValue> = marker_calls(events)
                .into_iter()
                .map(|(_, data)| data)
                .collect();
            let ids = |key: &str| {
                calls
                    .iter()
                    .map(|call| call[key].to_string())
                    .collect::<BTreeSet<_>>()
                    .len()
            };
            calls.len() == 2 && ids("callId") == 2 && ids("childSessionId") == 2
        },
    );
    turn.message_includes("api:replica-0");
    turn.message_includes("api:replica-1");
    turn.events_satisfy(
        "both children start before the waiting tool resolves",
        |events| {
            let called: Vec<usize> = marker_calls(events)
                .into_iter()
                .map(|(index, _)| index)
                .collect();
            let tool_result = events.iter().position(|event| {
                let event = serde_json::to_value(event).unwrap_or(JsonValue::Null);
                event["type"] == "action.result"
                    && event["data"]["result"]["kind"] == "tool-result"
                    && event["data"]["result"]["toolName"] == "fanout_agents"
            });
            match tool_result {
                Some(tool_result) => {
                    called.len() == 2 && called.iter().all(|index| *index < tool_result)
                }
                None => false,
            }
        },
    );
    t.no_failed_actions();
    Ok(())
}

/// Indexed `subagent.called` event data for the `workflow-marker` subagent.
fn marker_calls(events: &[adam_protocol::message::StreamEvent]) -> Vec<(usize, JsonValue)> {
    events
        .iter()
        .enumerate()
        .filter_map(|(index, event)| {
            let event = serde_json::to_value(event).ok()?;
            (event["type"] == "subagent.called" && event["data"]["name"] == "workflow-marker")
                .then(|| (index, event["data"].clone()))
        })
        .collect()
}
