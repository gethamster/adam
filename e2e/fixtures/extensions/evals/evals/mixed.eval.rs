//! `evals/mixed.eval.ts`: consumer-authored and mounted-extension tools coexist and both run in
//! one turn.

use adam_evals::{EvalAssertions, ToolCallMatchOptions};

#[adam::eval(
    description: "Consumer-authored and mounted-extension tools coexist and both run in one turn."
)]
async fn mixed(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t
        .send_text(
            "First call `local_ping`, then call `gizmo__gizmo_search` with query 'eve'. Report both outputs.",
        )
        .await?;
    turn.expect_ok()?;

    t.succeeded();
    t.called_tool(
        "local_ping",
        ToolCallMatchOptions::default().output(serde_json::json!({ "reply": "local-ping" })),
    );
    t.called_tool(
        "gizmo__gizmo_search",
        ToolCallMatchOptions::default().output(serde_json::json!({
            "query": "eve",
            "result": "gizmo-result-for:eve",
        })),
    );
    Ok(())
}
