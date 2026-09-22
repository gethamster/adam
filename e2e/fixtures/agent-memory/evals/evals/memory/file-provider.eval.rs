//! eve's `evals/memory/file-provider.eval.ts`: `file__save_memory` persists a fact in one
//! session, and a brand-new second session recalls it at `turn.started` without calling a tool —
//! twice, without the unchanged document being recalled as a duplicate.

use adam_evals::EvalAssertions;

const FILE_MEMORY_FACT: &str = "The verification phrase is MEMORY-E2E-MARIGOLD-7F2Q.";
const FILE_MEMORY_PHRASE: &str = "MEMORY-E2E-MARIGOLD-7F2Q";
const RECALL_PROMPT: &str =
    "What is the verification phrase in file memory? Reply with the phrase only. Do not call tools.";

#[adam::eval(
    description: "File memory persists, recalls, and does not duplicate an unchanged document."
)]
async fn file_provider(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let saved = t
        .send_text(&format!(
            "Call `file__save_memory` exactly once with this exact `text` argument: \
             \"{FILE_MEMORY_FACT}\" Then reply with exactly FILE_MEMORY_SAVED."
        ))
        .await?;
    saved.expect_ok()?;
    saved.called_tool(
        "file__save_memory",
        adam_evals::ToolCallMatchOptions {
            count: Some(1.into()),
            input: Some(adam::serde_json::json!({ "text": FILE_MEMORY_FACT }).into()),
            status: Some(adam_evals::ActionStatus::Completed),
            ..Default::default()
        },
    );
    saved.message_includes("FILE_MEMORY_SAVED");

    let next_session = t.session(Default::default()).await?;
    let recalled = next_session.send_text(RECALL_PROMPT).await?;
    recalled.expect_ok()?;
    recalled.used_no_tools();
    recalled.message_includes(FILE_MEMORY_PHRASE);
    t.require(
        adam::JsonValue::Bool(recalled.session_id == saved.session_id),
        adam_evals::expect::equals(adam::JsonValue::Bool(false)),
    )
    .await?;

    let recalled_again = next_session.send_text(RECALL_PROMPT).await?;
    recalled_again.expect_ok()?;
    recalled_again.used_no_tools();
    recalled_again.message_includes(FILE_MEMORY_PHRASE);
    Ok(())
}
