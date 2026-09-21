use adam_evals::EvalAssertions;
use adam_evals::ToolCallMatchOptions;
use regex::Regex;

#[adam::eval(description: "Sandbox smoke: bootstrap runs before the first bash call.")]
async fn bootstrap(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t
        .send_text("Run the bash command `cat /workspace/smoke-marker.txt` and reply with the file contents verbatim.")
        .await?;
    turn.expect_ok()?;
    t.succeeded();
    turn.called_tool(
        "bash",
        ToolCallMatchOptions {
            output: Some(
                Regex::new("sandbox-bootstrap-ok-J3Q")
                    .expect("valid regex")
                    .into(),
            ),
            ..Default::default()
        },
    );
    crate::golden::assert_conforms("agent-tools-sandbox", "sandbox/bootstrap", &turn.events);
    Ok(())
}
