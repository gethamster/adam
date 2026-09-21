use adam_evals::EvalAssertions;
// A dynamic resolver (override-provider.rs) emits a tool named `override-target`, the same
// name as an authored tool (override-target.rs). The dynamic tool must win: calling
// `override-target` returns the dynamic result, never the authored `source: "authored"`.
use adam_evals::ToolCallMatchOptions;

const OVERRIDE_TOKEN: &str = "dynamic-override-ok-K2P7";

#[adam::eval(description: "Dynamic tools smoke: a dynamic tool overrides a same-named authored tool.")]
async fn authored_override(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t
        .send_text("Call the `override-target` tool and report the `source` value it returns.")
        .await?;
    turn.expect_ok()?;

    t.succeeded();
    t.called_tool(
        "override-target",
        ToolCallMatchOptions::default().output(serde_json::json!({
            "source": "dynamic",
            "token": OVERRIDE_TOKEN,
        })),
    );
    Ok(())
}
