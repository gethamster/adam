use adam_evals::EvalAssertions;

#[adam::eval(description: "A custom provider recalls context, mutates through a tool, and supersedes it.")]
async fn custom_provider(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let update = t
        .send_text("Update the profile memory to NEW_PROFILE_VALUE, then confirm the update.")
        .await?;
    let session = update.session.clone();
    update.expect_ok()?;
    update.called_tool(
        "profile__save",
        adam_evals::ToolCallMatchOptions {
            count: Some(1.into()),
            ..Default::default()
        },
    );
    update.message_includes("MEMORY_TOOL_UPDATED");

    let recalled = session
        .send_text("Report the current profile memory exactly as instructed, without calling a tool.")
        .await?;
    recalled.expect_ok()?;
    recalled.message_includes("MEMORY_RECALL:NEW_PROFILE_VALUE");
    recalled.used_no_tools();

    t.succeeded();
    t.called_tool(
        "profile__save",
        adam_evals::ToolCallMatchOptions {
            count: Some(1.into()),
            ..Default::default()
        },
    );
    crate::golden::assert_conforms("agent-memory", "memory/custom-provider", &recalled.events);
    Ok(())
}
