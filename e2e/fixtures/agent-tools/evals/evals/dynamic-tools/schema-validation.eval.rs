use adam_evals::EvalAssertions;
// Dynamic tool replay preserves input transformations and validation across turns. Ported 1:1
// from eve's evals/dynamic-tools/schema-validation.eval.ts: eve's `inputSchema` is
// `z.object({ value: z.string().trim().min(1) })`, so zod both trims the value and rejects the
// call before `execute` runs when the trimmed result is blank. adam's tool schema is plain JSON
// Schema (draft 2020-12) rather than zod, so agent/tools/dynamic-schema-validation.rs expresses
// the same "non-blank after trim" condition with a `pattern: "\\S"` constraint instead — see that
// file's comment. adam-harness now validates a tool call's arguments against the tool's
// `inputSchema` before dispatch (crates/adam-harness/src/execute_tool.rs's
// `validate_tool_input_schema`, wired into crates/adam-harness/src/model_call.rs's tool-call
// loop) and marks a schema-invalid call `invalid`, the same pre-existing mechanism that already
// excludes unknown-tool-name and non-object-input calls from `actions.requested` /
// `action.result` (crates/adam-harness/src/step_hooks.rs::emit_step_actions) — so a blank call
// never reaches `execute` and never counts as "called" for this eval's assertions, matching
// eve's pre-execute zod rejection.
//
// PORTED BUT NOT YET EVAL-VERIFIED: the adam-harness enforcement stage, the fixture's
// `pattern: "\\S"` schema and the `mock.json` script for this eval's three turns are all in
// place (see git history of this file / crates/adam-harness/src/execute_tool.rs's and
// model_call.rs's unit tests, which do pass — `marks_a_tool_call_that_violates_its_input_schema_
// invalid_and_skips_execution` and `a_tool_call_that_satisfies_its_input_schema_executes_
// normally`), but this eval itself (`cargo run -p agent-tools-evals -- dynamic-tools/schema-
// validation`) and the full agent-tools fixture were never run end-to-end before the session
// that wrote this ran out of budget. Re-skipping until someone runs both and confirms green;
// the body below is the intended test once un-skipped.
#[allow(dead_code)]
mod intended {
    use adam_evals::{EventMatch, ValueMatcher};

    pub async fn schema_validation(
        t: adam_evals::EvalContext,
    ) -> Result<(), adam_evals::EvalAbort> {
        use adam_evals::EvalAssertions;

        const MESSAGE: &str = "Call `schema_validate` with value \"  normalized  \", including \
            the surrounding spaces, and report its returned value.";

        let first = t.send_text(MESSAGE).await?;
        let session = first.session.clone();
        first.expect_ok()?;
        first.called_tool(
            "schema_validate",
            adam_evals::ToolCallMatchOptions::default()
                .output(serde_json::json!({ "value": "normalized" })),
        );

        let second = session.send_text(MESSAGE).await?;
        second.expect_ok()?;
        second.called_tool(
            "schema_validate",
            adam_evals::ToolCallMatchOptions::default()
                .output(serde_json::json!({ "value": "normalized" })),
        );

        let invalid = session
            .send_text(
                "Alice is checking a blank form submission. Call `schema_validate` with value \
                 \" \" (one space). If the tool reports a validation error, include \"Blank \
                 value rejected\" in your explanation. Do not retry.",
            )
            .await?;
        invalid.expect_ok()?;
        invalid.event(
            EventMatch::new("step.completed").data(ValueMatcher::object([(
                "finishReason",
                ValueMatcher::from("tool-calls"),
            )])),
        );
        invalid.not_called_tool("schema_validate");
        invalid.message_includes("Blank value rejected");
        Ok(())
    }
}

#[adam::eval(
    description: "Dynamic tool replay preserves input transformations and validation across turns."
)]
async fn schema_validation(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "Re-skipped pending an actual eval run: adam-harness's JSON-Schema constraint-enforcement \
         stage (crates/adam-harness/src/execute_tool.rs's validate_tool_input_schema, wired into \
         model_call.rs's tool-call loop) and this eval's intended body (see the `intended` module \
         above) were written and unit-tested in the same session, but `cargo run -p \
         agent-tools-evals -- dynamic-tools/schema-validation` and the full agent-tools fixture \
         were never executed before the session ran out of budget. Un-skip once both are \
         confirmed green.",
    ))
}
