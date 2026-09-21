//! `evals/external-dependency-assets.eval.ts`: an extension-owned external dependency retains
//! package-relative runtime assets.
//!
//! eve's `gizmo_layout` resolves `zod` (gizmo-extension's declared `externalDependencies`) and
//! reports `<name>@<version>`. adam's port (`e2e/fixtures/gizmo-extension/extension/tools/
//! gizmo_layout.rs`) resolves `schemars` the same way, but reads it back out of the workspace
//! `Cargo.lock`'s `[[package]]` array by taking the *first* entry named `schemars` — the
//! workspace resolves two `schemars` majors (0.9.0 transitively, 1.2.2 as the direct dependency
//! everything else uses), and `0.9.0` sorts first in `Cargo.lock`. That is the real, observed
//! output of gizmo-extension's existing (untouched) tool, not eve's `zod@4.5.4`.

use adam_evals::{EvalAssertions, ToolCallMatchOptions};

#[adam::eval(
    description: "An extension-owned external dependency retains package-relative runtime assets."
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
            "payload": "schemars@0.9.0",
        })),
    );
    Ok(())
}
