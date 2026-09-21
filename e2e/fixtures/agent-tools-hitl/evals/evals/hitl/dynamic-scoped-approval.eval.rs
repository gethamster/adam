use adam_evals::{
    ActionStatus, EvalAbort, EvalAssertions, EvalContext, InputRequestMatchOptions,
    ToolCallMatchOptions,
};

const TOOL_NAME: &str = "dynamic_scoped_approval";

/// Dynamic input-scoped approval grants survive replay without authorizing other scopes.
#[adam::eval(
    description: "Dynamic input-scoped approval grants survive replay without authorizing other scopes."
)]
async fn dynamic_scoped_approval(t: EvalContext) -> Result<(), EvalAbort> {
    let first = t
        .send_text(&format!("Call the {TOOL_NAME} tool exactly once with scope \"repo-a\"."))
        .await?;
    let session = first.session.clone();
    first.called_tool(
        TOOL_NAME,
        ToolCallMatchOptions::default()
            .status(ActionStatus::Pending)
            .count(1),
    );
    session.require_input_request(InputRequestMatchOptions {
        tool_name: Some(TOOL_NAME.to_string()),
        ..Default::default()
    })?;
    let approved = session.respond_all("approve").await?;
    approved.expect_ok()?;
    approved.called_tool(
        TOOL_NAME,
        ToolCallMatchOptions::default()
            .status(ActionStatus::Completed)
            .count(1),
    );

    let repeated = session
        .send_text(&format!("Call the {TOOL_NAME} tool exactly once with scope \"repo-a\"."))
        .await?;
    repeated.succeeded();
    repeated.called_tool(
        TOOL_NAME,
        ToolCallMatchOptions::default()
            .status(ActionStatus::Completed)
            .count(1),
    );

    let other = session
        .send_text(&format!("Call the {TOOL_NAME} tool exactly once with scope \"repo-b\"."))
        .await?;
    other.called_tool(
        TOOL_NAME,
        ToolCallMatchOptions::default()
            .status(ActionStatus::Pending)
            .count(1),
    );
    session.require_input_request(InputRequestMatchOptions {
        tool_name: Some(TOOL_NAME.to_string()),
        ..Default::default()
    })?;
    let approved_other = session.respond_all("approve").await?;
    approved_other.expect_ok()?;

    t.succeeded();
    t.called_tool(
        TOOL_NAME,
        ToolCallMatchOptions::default()
            .status(ActionStatus::Completed)
            .count(3),
    );
    Ok(())
}
