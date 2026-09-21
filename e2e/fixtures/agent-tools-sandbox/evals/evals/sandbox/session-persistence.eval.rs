use adam_evals::EvalAssertions;
use adam_evals::ToolCallMatchOptions;
use adam_evals::expect::equals;
use adam_protocol::JsonValue;
use regex::Regex;

const PERSIST_TOKEN: &str = "sandbox-persist-ok-D6L";
const PERSIST_PATH: &str = "/workspace/persist-note.txt";

#[adam::eval(description: "Sandbox: workspace filesystem persists across turns in the same session.")]
async fn session_persistence(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let first = t
        .send_text(&format!(
            "Run the bash command `printf %s {PERSIST_TOKEN} > {PERSIST_PATH}`. Reply with the single word: done."
        ))
        .await?;
    let session = first.session.clone();
    first.expect_ok()?;

    let second = session
        .send_text(&format!(
            "Run the bash command `cat {PERSIST_PATH}` and reply with the file contents verbatim."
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
            output: Some(Regex::new(PERSIST_TOKEN).expect("valid regex").into()),
            ..Default::default()
        },
    );
    second.message_includes(PERSIST_TOKEN);
    Ok(())
}
