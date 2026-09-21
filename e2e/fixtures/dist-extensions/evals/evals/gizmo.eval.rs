//! `evals/gizmo.eval.ts`: a dist-only extension installed with a registry-style store layout
//! loads and its tool runs.

use adam_evals::{EvalAssertions, ToolCallMatchOptions};

#[adam::eval(
    description: "A dist-only extension installed with a registry-style store layout loads and its tool runs."
)]
async fn gizmo(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t
        .send_text("Call `gizmo__gizmo_search` with query 'eve'. Report the output.")
        .await?;
    turn.expect_ok()?;

    t.succeeded();
    t.called_tool(
        "gizmo__gizmo_search",
        ToolCallMatchOptions::default().output(serde_json::json!({
            "query": "eve",
            "result": "gizmo-result-for:eve",
        })),
    );
    Ok(())
}
