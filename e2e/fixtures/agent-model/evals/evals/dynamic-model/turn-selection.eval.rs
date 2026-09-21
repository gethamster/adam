use adam_evals::EvalAssertions;

// Both turns select the matrix model independently. The first uses a smaller
// explicit context window so the session exercises metadata replacement.
#[adam::eval(description: "Dynamic model smoke: concrete per-turn selections in one session.")]
async fn turn_selection(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let selected = t
        .send_text("[model: mini] Reply with exactly the text \"mini ping\" and nothing else.")
        .await?;
    let session = selected.session.clone();
    selected.expect_ok()?;
    selected.message_includes("mini ping");

    let selected_again = session
        .send_text("Reply with exactly the text \"selected again\" and nothing else.")
        .await?;
    selected_again.expect_ok()?;
    selected_again.message_includes("selected again");

    t.succeeded();
    t.used_no_tools();
    Ok(())
}
