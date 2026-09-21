use adam_evals::EvalAssertions;
// The dynamic tool must survive serialization/deserialization (lazy replay of the resolver):
// both turns call it and see the token.
use adam_evals::{CountMatcher, ToolCallMatchOptions};

const DYNAMIC_ECHO_TOKEN: &str = "dynamic-echo-ok-X7R2";
const ECHO_TOOL: &str = "echo_dynamic";

#[adam::eval(description: "Dynamic tools smoke: the dynamic tool survives serialization across turns.")]
async fn multi_turn(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let first = t
        .send_text(&format!(
            "Please call the `{ECHO_TOOL}` tool with message 'turn one' and tell me the token it returned."
        ))
        .await?;
    let session = first.session.clone();
    first.expect_ok()?;
    first.called_tool(
        ECHO_TOOL,
        ToolCallMatchOptions::default().output(serde_json::json!({ "token": DYNAMIC_ECHO_TOKEN })),
    );

    let second = session
        .send_text(&format!(
            "I need you to call the `{ECHO_TOOL}` tool right now with message 'turn two', do not answer from memory. Call it and tell me the token from the result."
        ))
        .await?;
    second.called_tool(
        ECHO_TOOL,
        ToolCallMatchOptions::default().output(serde_json::json!({ "token": DYNAMIC_ECHO_TOKEN })),
    );

    t.succeeded();
    t.called_tool(
        ECHO_TOOL,
        ToolCallMatchOptions::default()
            .output(serde_json::json!({ "token": DYNAMIC_ECHO_TOKEN }))
            .count(CountMatcher::predicate(|count| count >= 2)),
    );
    Ok(())
}
