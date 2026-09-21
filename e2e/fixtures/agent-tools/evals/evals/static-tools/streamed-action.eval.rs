use adam_evals::EvalAssertions;
// The AI SDK can begin local execution just before its tool-call stream part is consumed. The
// tool waits before completing, so post-execution batch emission still cannot satisfy this
// relation.
use adam_evals::ToolCallMatchOptions;
use adam_protocol::message::StreamEvent;
use adam_protocol::{JsonValue, RuntimeActionRequest, RuntimeActionResult, StreamEventBody};

const TOOL_NAME: &str = "streamed-action";
const LABEL: &str = "streaming-e2e";

fn parse_timestamp(value: &str) -> Option<i64> {
    chrono::DateTime::parse_from_rfc3339(value)
        .ok()
        .map(|dt| dt.timestamp_millis())
}

fn read_execution_completed_at(output: &JsonValue) -> Option<i64> {
    output.get("executionCompletedAt")?.as_i64()
}

fn has_phase(output: &JsonValue, phase: &str) -> bool {
    output.get("phase").and_then(JsonValue::as_str) == Some(phase)
}

fn streamed_before_local_execution_completes(events: &[StreamEvent]) -> bool {
    let requests: Vec<(&str, usize, &StreamEvent)> = events
        .iter()
        .enumerate()
        .flat_map(|(index, event)| match &event.body {
            StreamEventBody::ActionsRequested(data) => data
                .actions
                .iter()
                .filter_map(move |action| match action {
                    RuntimeActionRequest::ToolCall { call_id, tool_name, .. }
                        if tool_name == TOOL_NAME =>
                    {
                        Some((call_id.as_str(), index, event))
                    }
                    _ => None,
                })
                .collect::<Vec<_>>(),
            _ => Vec::new(),
        })
        .collect();
    if requests.len() != 1 {
        return false;
    }
    let (request_call_id, _request_index, request_event) = requests[0];

    let result = events.iter().find(|event| match &event.body {
        StreamEventBody::ActionResult(data) => match &data.result {
            RuntimeActionResult::ToolResult(result) => result.call_id == request_call_id,
            _ => false,
        },
        _ => false,
    });
    let Some(result) = result else { return false };
    let StreamEventBody::ActionResult(result_data) = &result.body else {
        return false;
    };
    let RuntimeActionResult::ToolResult(tool_result) = &result_data.result else {
        return false;
    };

    let request_at = request_event.meta.as_ref().and_then(|meta| parse_timestamp(&meta.at));
    let execution_completed_at = read_execution_completed_at(&tool_result.output);

    matches!((request_at, execution_completed_at), (Some(a), Some(b)) if a < b)
}

fn streams_preliminary_tool_output(events: &[StreamEvent]) -> bool {
    let requests: Vec<&str> = events
        .iter()
        .flat_map(|event| match &event.body {
            StreamEventBody::ActionsRequested(data) => data
                .actions
                .iter()
                .filter_map(|action| match action {
                    RuntimeActionRequest::ToolCall { call_id, tool_name, .. }
                        if tool_name == TOOL_NAME =>
                    {
                        Some(call_id.as_str())
                    }
                    _ => None,
                })
                .collect::<Vec<_>>(),
            _ => Vec::new(),
        })
        .collect();
    if requests.len() != 1 {
        return false;
    }
    let call_id = requests[0];

    let partial_index = events.iter().position(|event| match &event.body {
        StreamEventBody::ActionPartial(data) => {
            data.result.call_id == call_id && has_phase(&data.result.output, "waiting")
        }
        _ => false,
    });
    let result_index = events.iter().position(|event| match &event.body {
        StreamEventBody::ActionResult(data) => match &data.result {
            RuntimeActionResult::ToolResult(result) => result.call_id == call_id,
            _ => false,
        },
        _ => false,
    });

    matches!((partial_index, result_index), (Some(p), Some(r)) if p < r)
}

#[adam::eval(
    description: "Static tools smoke: a local generator streams preliminary output before its result."
)]
async fn streamed_action(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t
        .send_text(&format!(
            "Call the `{TOOL_NAME}` tool exactly once with label \"{LABEL}\". After it returns, reply with the label verbatim."
        ))
        .await?;
    turn.expect_ok()?;

    t.succeeded();
    t.called_tool(
        TOOL_NAME,
        ToolCallMatchOptions::default()
            .input(serde_json::json!({ "label": LABEL }))
            .count(1usize),
    );
    turn.events_satisfy(
        "local action request precedes execution completion",
        streamed_before_local_execution_completes,
    );
    turn.events_satisfy(
        "local generator emits a preliminary tool-output snapshot",
        streams_preliminary_tool_output,
    );
    Ok(())
}
