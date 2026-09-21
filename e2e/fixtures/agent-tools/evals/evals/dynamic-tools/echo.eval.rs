use adam_evals::EvalAssertions;
// defineDynamic resolves at session.started; the tool is called and returns the fixture token.
use adam_evals::ToolCallMatchOptions;

const DYNAMIC_ECHO_TOKEN: &str = "dynamic-echo-ok-X7R2";
const ECHO_TOOL: &str = "echo_dynamic";

#[adam::eval(
    description: "Dynamic tools smoke: resolver registers the echo tool and it returns the token."
)]
async fn echo(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t
        .send_text(&format!(
            "Please call the `{ECHO_TOOL}` tool with message 'hello from smoke test' and tell me what it returned."
        ))
        .await?;
    turn.expect_ok()?;

    t.succeeded();
    t.called_tool(
        ECHO_TOOL,
        ToolCallMatchOptions::default().output(serde_json::json!({
            "echoed": "hello from smoke test",
            "token": DYNAMIC_ECHO_TOKEN,
        })),
    );
    Ok(())
}
