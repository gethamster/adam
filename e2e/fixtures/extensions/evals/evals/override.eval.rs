//! `evals/override.eval.ts`: a directory-mount override shadows a mounted extension tool of the
//! same name.

use adam_evals::{EvalAssertions, ToolCallMatchOptions};

#[adam::eval(
    description: "A directory-mount override shadows a mounted extension tool of the same name."
)]
async fn r#override(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t
        .send_text("Call the `toolkit__toolkit_ping` tool and report exactly what it returned.")
        .await?;
    turn.expect_ok()?;

    t.succeeded();
    t.called_tool(
        "toolkit__toolkit_ping",
        ToolCallMatchOptions::default()
            .output(serde_json::json!({ "reply": "consumer-override-ping" })),
    );
    Ok(())
}
