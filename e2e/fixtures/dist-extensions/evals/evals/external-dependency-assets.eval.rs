//! `evals/external-dependency-assets.eval.ts`: a store-installed extension preserves assets from
//! an extension-owned external dependency.
//!
//! See the sibling `extensions` fixture's `evals/external-dependency-assets.eval.rs` for why the
//! payload is `schemars@1.2.2` rather than eve's `zod@4.5.4`.

use adam_evals::{EvalAssertions, ToolCallMatchOptions};

#[adam::eval(
    description: "A store-installed extension preserves assets from an extension-owned external dependency."
)]
async fn external_dependency_assets(
    t: adam_evals::EvalContext,
) -> Result<(), adam_evals::EvalAbort> {
    let turn = t
        .send_text("Call `gizmo__gizmo_layout` and report its payload.")
        .await?;
    turn.expect_ok()?;

    t.succeeded();
    t.called_tool(
        "gizmo__gizmo_layout",
        ToolCallMatchOptions::default().output(serde_json::json!({
            "payload": "schemars@1.2.2",
        })),
    );
    Ok(())
}
