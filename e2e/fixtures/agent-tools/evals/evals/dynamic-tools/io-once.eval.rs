use adam_evals::EvalAssertions;
// The function runs each model preparation, while a session-keyed memo reuses simulated I/O
// on the second turn so ioCallCount stays at 1.
use adam_evals::ToolCallMatchOptions;

#[adam::eval(
    description: "Dynamic tools smoke: resolver I/O runs once and reuses a session-keyed memo."
)]
async fn io_once(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let first = t
        .send_text(
            "Use the `get_io_count` tool and tell me the ioCallCount number from the result.",
        )
        .await?;
    let session = first.session.clone();
    first.expect_ok()?;
    first.called_tool(
        "get_io_count",
        ToolCallMatchOptions::default().output(serde_json::json!({ "ioCallCount": 1 })),
    );

    let second = session
        .send_text("Use the `get_io_count` tool again right now and tell me the ioCallCount value from the result.")
        .await?;
    second.called_tool(
        "get_io_count",
        ToolCallMatchOptions::default().output(serde_json::json!({ "ioCallCount": 1 })),
    );

    t.succeeded();
    t.called_tool(
        "get_io_count",
        ToolCallMatchOptions::default().output(serde_json::json!({ "ioCallCount": 1 })),
    );
    Ok(())
}
