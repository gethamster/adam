// Ports eve's `evals/authored-bundling.eval.ts`: static and runtime authored modules preserve
// their lifecycle and bundled-asset semantics. See the fixture's final report for the full
// eve-behaviour → adam-assertion mapping; in short:
//
// - `t.calledTool("bundle_probe", { output: {...} })` (eve) → `t.called_tool("bundle_probe",
//   ToolCallMatchOptions::default().output(...))` here, asserting the exact base64 data URL, raw
//   text (with its trailing newline preserved) and shared-module marker `bundle_probe.rs` reads
//   via `include_bytes!`/`include_str!`/the `lib/` module import;
// - `t.messageIncludes(...)` ports directly;
// - `t.succeeded()` ports directly.
//
// The mock model's queued reply for `bundle_probe`'s tool call and the completion text live in
// `mock.json` (adam has no per-request branching mock, unlike eve's `respond()` — see
// `e2e/fixtures/agent-tools/agent/agent.rs`'s comment for why that's the adam-wide pattern).

use std::sync::Arc;

use adam_evals::{EvalAssertions, ToolCallMatchOptions, ValueMatcher};
use adam_protocol::JsonValue;

const PROBE_DIRECTIVE: &str = "AUTHORED-BUNDLING-PROBE";

fn expected_output(value: Option<&JsonValue>) -> bool {
    let Some(JsonValue::Object(map)) = value else {
        return false;
    };
    map.get("binaryAsset").and_then(JsonValue::as_str)
        == Some("data:application/octet-stream;base64,RVZFLUJJTkFSWS1BU1NFVAo=")
        && map.get("rawText").and_then(JsonValue::as_str) == Some("authored runtime text\n")
        && map.get("sharedModule").and_then(JsonValue::as_str)
            == Some("shared-authored-lib-module")
}

#[adam::eval(
    description: "Static and runtime authored modules preserve their lifecycle and bundled asset semantics."
)]
async fn authored_bundling(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t.send_text(PROBE_DIRECTIVE).await?;
    turn.expect_ok()?;

    t.succeeded();
    t.called_tool(
        "bundle_probe",
        ToolCallMatchOptions::default().output(ValueMatcher::Predicate(Arc::new(expected_output))),
    );
    t.message_includes(format!("{PROBE_DIRECTIVE}-COMPLETE"));
    Ok(())
}
