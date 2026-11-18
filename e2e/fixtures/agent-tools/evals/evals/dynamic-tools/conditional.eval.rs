use adam_evals::EvalAssertions;
// Each preparation rebuilds the tool from one session-keyed memo observation. Both turns
// retain the first branch and one actual producer invocation.
use adam_evals::ToolCallMatchOptions;

#[adam::eval(description: "Dynamic tools smoke: the session-keyed memo producer runs once across turns.")]
async fn conditional(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let first = t
        .send_text("Use the `check_stability` tool and tell me the branch and invocations values.")
        .await?;
    let session = first.session.clone();
    first.expect_ok()?;
    first.called_tool(
        "check_stability",
        ToolCallMatchOptions::default()
            .output(serde_json::json!({ "branch": "first", "invocations": 1 })),
    );

    let second = session
        .send_text(
            "Use the `check_stability` tool to check stability. Call it now and report the branch and invocations values.",
        )
        .await?;
    second.called_tool(
        "check_stability",
        ToolCallMatchOptions::default()
            .output(serde_json::json!({ "branch": "first", "invocations": 1 })),
    );

    t.succeeded();
    t.called_tool(
        "check_stability",
        ToolCallMatchOptions::default()
            .output(serde_json::json!({ "branch": "first", "invocations": 1 }))
            .count(2usize),
    );
    Ok(())
}
