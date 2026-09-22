use adam_evals::EvalAssertions;
// Dynamic tool replay preserves input transformations and validation across turns. Ported 1:1
// from eve's evals/dynamic-tools/schema-validation.eval.ts: eve's `inputSchema` is
// `z.object({ value: z.string().trim().min(1) })`, so zod both trims the value and rejects the
// call before `execute` runs when the trimmed result is blank. adam's tool schema is plain JSON
// Schema rather than zod, so agent/tools/dynamic-schema-validation.rs expresses the same
// "non-blank after trim" condition with a `pattern: "\\S"` constraint instead (see that file's
// comment). adam-harness validates a tool call's arguments against the tool's `inputSchema`
// before dispatch (crates/adam-harness/src/execute_tool.rs's `validate_tool_input_schema`, wired
// into crates/adam-harness/src/model_call.rs's tool-call loop) and marks a schema-invalid call
// `invalid`, which excludes it from `action.requested` / `action.result` — so a blank call never
// reaches `execute` and never counts as "called", matching eve's pre-execute zod rejection.
use adam_evals::{EventMatch, ToolCallMatchOptions, ValueMatcher};

const MESSAGE: &str = "Call `schema_validate` with value \"  normalized  \", including the \
    surrounding spaces, and report its returned value.";

#[adam::eval(
    description: "Dynamic tool replay preserves input transformations and validation across turns."
)]
async fn schema_validation(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let first = t.send_text(MESSAGE).await?;
    let session = first.session.clone();
    first.expect_ok()?;
    first.called_tool(
        "schema_validate",
        ToolCallMatchOptions::default().output(serde_json::json!({ "value": "normalized" })),
    );

    let second = session.send_text(MESSAGE).await?;
    second.expect_ok()?;
    second.called_tool(
        "schema_validate",
        ToolCallMatchOptions::default().output(serde_json::json!({ "value": "normalized" })),
    );

    let invalid = session
        .send_text(
            "Alice is checking a blank form submission. Call `schema_validate` with value \" \" \
             (one space). If the tool reports a validation error, include \"Blank value \
             rejected\" in your explanation. Do not retry.",
        )
        .await?;
    invalid.expect_ok()?;
    invalid.event(EventMatch::new("step.completed").data(ValueMatcher::object([(
        "finishReason",
        ValueMatcher::from("tool-calls"),
    )])));
    invalid.not_called_tool("schema_validate");
    invalid.message_includes("Blank value rejected");
    Ok(())
}
