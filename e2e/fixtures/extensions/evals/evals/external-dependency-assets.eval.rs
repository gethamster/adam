//! `evals/external-dependency-assets.eval.ts`: an extension-owned external dependency retains
//! package-relative runtime assets.
//!
//! eve's `gizmo_layout` resolves `zod` (gizmo-extension's declared `externalDependencies`) and
//! reports `<name>@<version>`. adam's port (`e2e/fixtures/gizmo-extension/extension/tools/
//! gizmo_layout.rs`) resolves `schemars` the same way, reading it back out of the workspace
//! `Cargo.lock`'s `[[package]]` array by taking the *first* entry named `schemars`. The workspace
//! now resolves a single `schemars` (1.2.2, the direct dependency everything uses); the older
//! 0.9.0 came only through `openidconnect` → `serde_with` and left with `openidconnect`. That is
//! the real, observed output of gizmo-extension's existing (untouched) tool, not eve's `zod@4.5.4`.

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
            "payload": "schemars@1.2.2",
        })),
    );
    Ok(())
}
