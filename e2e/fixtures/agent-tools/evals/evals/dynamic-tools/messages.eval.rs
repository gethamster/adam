use adam_evals::EvalAssertions;
// The step.started resolver sees the accumulated message history: the second turn's count must
// exceed the first.
use adam_evals::ToolCallMatchOptions;
use adam_evals::expect::satisfies;
use adam_protocol::JsonValue;

fn read_message_count(value: &JsonValue) -> Option<u64> {
    value.get("messageCount")?.as_u64()
}

#[adam::eval(description: "Dynamic tools smoke: step.started resolver sees accumulated message history.")]
async fn messages(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let first = t
        .send_text(
            "Alice is checking the conversation history tracking in her support assistant. \
             Use the check_messages tool with label 'turn1' to record the initial count from \
             the application's conversation log, then summarize the returned counts.",
        )
        .await?;
    let session = first.session.clone();
    first.expect_ok()?;
    let first_output = first
        .require_tool_call("check_messages", ToolCallMatchOptions::default())?
        .output
        .unwrap_or(JsonValue::Null);

    let second = session
        .send_text(
            "Bob has added this follow-up to the support conversation. Use the check_messages \
             tool with label 'turn2' to record the updated count from the application's \
             conversation log, then summarize the returned counts so Alice can compare them.",
        )
        .await?;
    let second_output = second
        .require_tool_call("check_messages", ToolCallMatchOptions::default())?
        .output
        .unwrap_or(JsonValue::Null);

    t.check(
        JsonValue::Array(vec![first_output, second_output]),
        satisfies(
            |value| {
                let JsonValue::Array(pair) = value else { return false };
                let (Some(first), Some(second)) = (pair.first(), pair.get(1)) else {
                    return false;
                };
                let (Some(first_count), Some(second_count)) =
                    (read_message_count(first), read_message_count(second))
                else {
                    return false;
                };
                first_count >= 1 && second_count > first_count
            },
            "message count increases across turns",
        ),
    );

    t.succeeded();
    // The accumulated-history property is verified per-turn above (firstCount >= 1, secondCount
    // > firstCount). The model may call the tool more than once in a turn, so assert it was
    // called without error rather than pinning an exact count.
    t.called_tool("check_messages", ToolCallMatchOptions::default());
    Ok(())
}
