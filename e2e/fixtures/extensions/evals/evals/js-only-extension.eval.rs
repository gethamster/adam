//! `evals/js-only-extension.eval.ts`: a JavaScript-only extension runs from its publisher-built
//! dist tree.

use adam_evals::{EvalAssertions, ToolCallMatchOptions};

const JS_ONLY_EXTENSION_TOKEN: &str = "js-only-extension-dist-ok-4N7Q";

#[adam::eval(description: "A JavaScript-only extension runs from its publisher-built dist tree.")]
async fn js_only_extension(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t
        .send_text("Call the `javascript__js_ping` tool and report exactly what it returned.")
        .await?;
    turn.expect_ok()?;

    t.succeeded();
    t.called_tool(
        "javascript__js_ping",
        ToolCallMatchOptions::default().output(serde_json::json!({
            "reply": JS_ONLY_EXTENSION_TOKEN,
        })),
    );
    t.message_includes(JS_ONLY_EXTENSION_TOKEN);
    Ok(())
}
