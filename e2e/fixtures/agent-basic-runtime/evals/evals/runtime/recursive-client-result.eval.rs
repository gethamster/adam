//! `evals/runtime/recursive-client-result.eval.ts`: an adam tool receives structured output from
//! a recursive client call, exercising `call_child`'s use of `ADAM_LOCAL_BASE_URL` to discover
//! the base URL of the server it is executing inside (`crates/adam-host/src/serve.rs` sets the
//! env var at bind time; `crates/adam-evals/src/spawn.rs` sets it on the spawned target).
//!
//! Also ports `eve/test/scenarios/recursive-session-result.scenario.test.ts`'s only case,
//! "returns a structured child result from a recursive HTTP session": same self-discovered-host
//! recursive session-create, same assertion that the child turn settles as `"waiting"` with the
//! structured answer in its result.

use adam_evals::expect::SchemaIssue;
use adam_evals::{EvalAssertions, EvalOutputAssertions, ToolCallMatchOptions};
use adam_protocol::JsonValue;
use regex::Regex;
use std::sync::Arc;

#[adam::eval(
    description: "An adam tool receives structured output from a recursive client call.",
    timeout_ms: 180_000
)]
async fn recursive_client_result(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t
        .send_text("Call call_child exactly once, then report its returned data.")
        .await?;
    turn.expect_ok()?;
    let call = turn.require_tool_call("call_child", ToolCallMatchOptions::default())?;
    let session_id = call
        .output
        .as_ref()
        .and_then(|output| output.get("sessionId"))
        .and_then(JsonValue::as_str)
        .ok_or_else(|| {
            adam_evals::EvalAbort::failed("call_child's output is missing 'sessionId'.")
        })?
        .to_string();

    let child = t.target().watch_turn(&session_id, None)?.result().await?;
    child.expect_ok()?;
    child.output_matches(Arc::new(|value: &JsonValue| {
        if value.get("answer") == Some(&JsonValue::String("client-recursion-ok".to_string())) {
            Ok(())
        } else {
            Err(vec![SchemaIssue::new(format!(
                "expected {{\"answer\":\"client-recursion-ok\"}}, got {value}"
            ))])
        }
    }));

    turn.called_tool(
        "call_child",
        ToolCallMatchOptions::default().output(
            Regex::new(r#""data":\{"answer":"client-recursion-ok"\}"#)
                .expect("valid regex"),
        ),
    );
    turn.called_tool(
        "call_child",
        ToolCallMatchOptions::default().output(Regex::new(r#""status":"waiting""#).expect("valid regex")),
    );
    turn.no_failed_actions();

    Ok(())
}
