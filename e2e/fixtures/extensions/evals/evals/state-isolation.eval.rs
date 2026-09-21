//! `evals/state-isolation.eval.ts`: two extensions' identically-named durable state counters do
//! not collide within a session.
//!
//! Both extensions author a "budget" counter. If package scoping regressed, the counters would
//! collapse onto one slot and gizmo would read 3, not 1.

use adam_evals::{EvalAssertions, ToolCallMatchOptions};

#[adam::eval(
    description: "Two extensions' identically-named durable state counters do not collide within a session."
)]
async fn state_isolation(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t
        .send_text(
            "Bump the toolkit budget twice by calling `toolkit__toolkit_budget` two times, then bump the gizmo budget once by calling `gizmo__gizmo_budget`. Report each tool's returned count.",
        )
        .await?;
    turn.expect_ok()?;

    t.succeeded();
    t.called_tool(
        "toolkit__toolkit_budget",
        ToolCallMatchOptions::default().output(serde_json::json!({
            "scope": "toolkit",
            "count": 2,
        })),
    );
    t.called_tool(
        "gizmo__gizmo_budget",
        ToolCallMatchOptions::default().output(serde_json::json!({
            "scope": "gizmo",
            "count": 1,
        })),
    );
    Ok(())
}
