use adam_evals::EvalAssertions;
// Static tools smoke: ten authored tool calls begin concurrently. A serialized executor cannot
// release the fixture tool's concurrency barrier.
use adam_evals::ToolCallMatchOptions;
use adam_protocol::message::StreamEvent;
use adam_protocol::{JsonValue, RuntimeActionResult, StreamEventBody};

const TOOL_NAME: &str = "fanout-barrier";
const FANOUT_SIZE: usize = 10;
const LABELS: [&str; FANOUT_SIZE] = [
    "fanout-authored-01",
    "fanout-authored-02",
    "fanout-authored-03",
    "fanout-authored-04",
    "fanout-authored-05",
    "fanout-authored-06",
    "fanout-authored-07",
    "fanout-authored-08",
    "fanout-authored-09",
    "fanout-authored-10",
];

fn read_number_field(value: &JsonValue, field: &str) -> Option<f64> {
    value.get(field)?.as_f64()
}

fn read_string_field(value: &JsonValue, field: &str) -> Option<String> {
    value.get(field)?.as_str().map(str::to_string)
}

fn fanout_executions_reach_barrier(events: &[StreamEvent]) -> bool {
    let executions: Vec<(f64, String)> = events
        .iter()
        .filter_map(|event| match &event.body {
            StreamEventBody::ActionResult(data) => match &data.result {
                RuntimeActionResult::ToolResult(result) if result.tool_name == TOOL_NAME => {
                    let count = read_number_field(&result.output, "concurrentCallsAtRelease")?;
                    let label = read_string_field(&result.output, "label")?;
                    Some((count, label))
                }
                _ => None,
            },
            _ => None,
        })
        .collect();

    let expected: std::collections::HashSet<&str> = LABELS.iter().copied().collect();
    let observed_labels: std::collections::HashSet<&str> =
        executions.iter().map(|(_, label)| label.as_str()).collect();

    executions.len() == FANOUT_SIZE
        && executions.iter().all(|(count, _)| *count == FANOUT_SIZE as f64)
        && expected.len() == FANOUT_SIZE
        && observed_labels.len() == FANOUT_SIZE
        && observed_labels.iter().all(|label| expected.contains(label))
}

#[adam::eval(description: "Static tools smoke: ten authored tool calls begin concurrently.")]
async fn fanout_authored(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let labels = LABELS
        .iter()
        .map(|label| format!("\"{label}\""))
        .collect::<Vec<_>>()
        .join(", ");
    let turn = t
        .send_text(&format!(
            "Call the `{TOOL_NAME}` tool exactly {FANOUT_SIZE} separate times in one tool-use step.\n\
             Use each label exactly once: {labels}.\n\
             Start every call before waiting for any result. Do not use any other tool.\n\
             After every call returns, reply with exactly: authored fanout complete"
        ))
        .await?;
    turn.expect_ok()?;

    t.succeeded();
    t.called_tool(TOOL_NAME, ToolCallMatchOptions::default().count(FANOUT_SIZE));
    turn.events_satisfy(
        "ten distinctly labeled authored executions reach the concurrency barrier",
        fanout_executions_reach_barrier,
    );
    Ok(())
}
