use adam_evals::EvalAssertions;
use adam_evals::ToolCallMatchOptions;
use regex::Regex;

#[adam::eval(description: "Sandbox: onSession marker and seeded workspace file are both present per session.")]
async fn session_setup(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t
        .send_text(
            "Run the bash command `cat /workspace/session-marker.txt /workspace/seed-data.txt` and reply with the combined file contents verbatim.",
        )
        .await?;
    turn.expect_ok()?;
    t.succeeded();
    turn.called_tool(
        "bash",
        ToolCallMatchOptions {
            output: Some(
                Regex::new(r"sandbox-onsession-ok-X5T[\s\S]*sandbox-workspace-seed-ok-Z9W")
                    .expect("valid regex")
                    .into(),
            ),
            ..Default::default()
        },
    );
    turn.message_includes("sandbox-onsession-ok-X5T");
    turn.message_includes("sandbox-workspace-seed-ok-Z9W");
    Ok(())
}
