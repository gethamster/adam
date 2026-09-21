use adam_evals::{EvalAssertions, ToolCallMatchOptions, ValueMatcher};

/// An imported workflow executor parks the turn through a step and a sleep, then its return
/// value settles the call (`agent/tools/deploy_service.rs`, executing the imported
/// `deployService` from `src/support/plan.rs`).
#[adam::eval(
    description: "An imported workflow executor parks the turn through a step and a sleep, then its return value settles the call."
)]
async fn deploy_service_wait(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let started = t.send_text("WORKFLOW-DEPLOY-START").await?;
    started.expect_ok()?;
    started.no_failed_actions();
    started.called_tool(
        "deploy_service",
        ToolCallMatchOptions::default()
            .output(ValueMatcher::object([
                ("plan", ValueMatcher::from("deploy api")),
                ("tool", ValueMatcher::from("deploy_service")),
            ]))
            .count(1),
    );
    started.message_includes("WORKFLOW-DEPLOY-RESULT");
    started.message_includes("deploy_service");
    started.message_includes("deploy api");
    Ok(())
}
