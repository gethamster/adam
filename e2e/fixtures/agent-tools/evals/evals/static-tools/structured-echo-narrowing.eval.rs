use adam_evals::EvalAssertions;
// The action.result must carry the structured object (not a JSON string), and the fixture's
// tool-result-narrowing hook matches it by tool name (adam's approximation of eve's
// `toolResultFrom` identity check — see agent/hooks/tool-result-narrowing.rs). Because adam
// hooks are observe-only and cannot fail the turn, this only exercises the happy path the hook
// takes when it does match, which is what this eval actually asserts.
use std::sync::Arc;

use adam_evals::{ToolCallMatchOptions, ValueMatcher};
use adam_protocol::JsonValue;

fn echoed_smoke_test(value: Option<&JsonValue>) -> bool {
    matches!(value, Some(JsonValue::Object(map)) if map.get("echoed").and_then(JsonValue::as_str) == Some("smoke-test"))
}

#[adam::eval(description: "Static tools smoke: structured tool-result narrowing via toolResultFrom.")]
async fn structured_echo_narrowing(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t
        .send_text("Call the `structured-echo` tool with label \"smoke-test\". Reply with the echoed value verbatim.")
        .await?;
    turn.expect_ok()?;

    t.succeeded();
    t.called_tool(
        "structured-echo",
        ToolCallMatchOptions::default().output(ValueMatcher::Predicate(Arc::new(echoed_smoke_test))),
    );
    Ok(())
}
