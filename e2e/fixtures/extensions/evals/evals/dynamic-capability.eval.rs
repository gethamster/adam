//! `evals/dynamic-capability.eval.ts`: a dynamic tool authored inside an extension resolves and
//! runs when mounted.
//!
//! Token built by the extension's shared `extension/lib/brand` `stamp()` helper.

use adam_evals::{EvalAssertions, ToolCallMatchOptions};

const TOOLKIT_FORECAST_TOKEN: &str = "toolkit-forecast-ok-9F4Q";

#[adam::eval(
    description: "Dynamic tool authored inside an extension resolves and runs when mounted."
)]
async fn dynamic_capability(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t
        .send_text("Call the `toolkit__toolkit_forecast` tool and report the token it returned.")
        .await?;
    turn.expect_ok()?;

    t.succeeded();
    t.called_tool(
        "toolkit__toolkit_forecast",
        ToolCallMatchOptions::default().output(serde_json::json!({
            "token": TOOLKIT_FORECAST_TOKEN,
        })),
    );
    Ok(())
}
