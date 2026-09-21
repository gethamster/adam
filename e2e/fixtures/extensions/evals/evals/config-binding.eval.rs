//! `evals/config-binding.eval.ts`: a mounted extension tool returns the config bound at the
//! mount site.

use adam_evals::{EvalAssertions, ToolCallMatchOptions};

#[adam::eval(
    description: "Mounted extension tool returns the config bound at the mount site."
)]
async fn config_binding(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t
        .send_text(
            "Call the `toolkit__toolkit_lookup` tool with account 'acme' and report exactly what it returned.",
        )
        .await?;
    turn.expect_ok()?;

    t.succeeded();
    t.called_tool(
        "toolkit__toolkit_lookup",
        ToolCallMatchOptions::default().output(serde_json::json!({
            "account": "acme",
            "api_key": "sk-e2e-toolkit",
            "tier": "pro",
        })),
    );
    Ok(())
}
