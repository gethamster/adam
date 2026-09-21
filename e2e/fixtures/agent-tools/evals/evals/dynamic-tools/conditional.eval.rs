use adam_evals::EvalAssertions;
// The resolver increments a state counter and branches on it. If it truly runs once per
// session, both turns see { branch: "first" }; a re-run would surface { branch: "reran" }.
use adam_evals::ToolCallMatchOptions;

#[adam::eval(description: "Dynamic tools smoke: the resolver runs once per session, not per turn.")]
async fn conditional(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let first = t
        .send_text("Use the `check_stability` tool and tell me the branch and invocations values.")
        .await?;
    let session = first.session.clone();
    first.expect_ok()?;
    first.called_tool(
        "check_stability",
        ToolCallMatchOptions::default().output(serde_json::json!({ "branch": "first" })),
    );

    let second = session
        .send_text(
            "Use the `check_stability` tool to check stability. Call it now and report the branch and invocations values.",
        )
        .await?;
    second.called_tool(
        "check_stability",
        ToolCallMatchOptions::default().output(serde_json::json!({ "branch": "first" })),
    );

    t.succeeded();
    t.called_tool(
        "check_stability",
        ToolCallMatchOptions::default()
            .output(serde_json::json!({ "branch": "first" }))
            .count(2usize),
    );
    Ok(())
}
