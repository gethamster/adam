//! Port of `routing.eval.ts`: each turn is routed once by the evaluation model, and the routed
//! mock replies with the session's routing state (`src/routing.rs`).

use adam_evals::EvalAssertions;

#[adam::eval(description: "An evaluation model routes each turn once without model tool calls.")]
async fn routing(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let first = t
        .send_text("Alice needs a routine summary of the incident evidence.")
        .await?;
    first.expect_ok()?;
    first.message_includes("\"model\":\"openai/small\"");
    first.message_includes("\"reasoning\":\"low\"");
    first.message_includes("\"requests\":1");
    first.used_no_tools();
    let second = first
        .session
        .send_text("Bob now needs a difficult investigation of that incident.")
        .await?;
    second.expect_ok()?;
    second.used_no_tools();
    second.message_includes("\"model\":\"openai/large\"");
    second.message_includes("\"reasoning\":\"high\"");
    second.message_includes("\"requests\":2");
    t.succeeded();
    Ok(())
}
