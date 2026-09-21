use adam_evals::EvalAssertions;
use adam_client::types::CreateSessionOptions;
use adam_evals::ToolCallMatchOptions;
use adam_evals::expect::equals;
use adam_protocol::JsonValue;
use regex::Regex;

const STOP_SANDBOX_TOKEN: &str = "sandbox-stop-hook-ready-R7V";
const STOP_SANDBOX_MARKER_PATH: &str = "/workspace/stopped-by-hook.txt";

#[adam::eval(description: "Sandbox: an authored hook can stop compute and the next turn reopens it.")]
async fn hook_stop(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let session = t.session(CreateSessionOptions::default()).await?;
    let first = session
        .send_text(&format!("Reply with this exact token: {STOP_SANDBOX_TOKEN}"))
        .await?;
    first.expect_ok()?;

    let second = session
        .send_text(&format!(
            "Run the bash command `cat {STOP_SANDBOX_MARKER_PATH}` and reply with the file contents verbatim."
        ))
        .await?;

    t.require(
        JsonValue::String(second.session_id.clone()),
        equals(JsonValue::String(first.session_id.clone())),
    )
    .await?;
    t.succeeded();
    second.called_tool(
        "bash",
        ToolCallMatchOptions {
            output: Some(
                Regex::new(STOP_SANDBOX_TOKEN)
                    .expect("valid regex")
                    .into(),
            ),
            ..Default::default()
        },
    );
    second.message_includes(STOP_SANDBOX_TOKEN);
    Ok(())
}
