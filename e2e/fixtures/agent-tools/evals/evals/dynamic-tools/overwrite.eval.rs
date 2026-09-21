use adam_evals::EvalAssertions;
// session.started and turn.started resolvers merge: the turn-scoped `shared` wins over the
// session-scoped one, while `session_only` remains available from session scope.
use adam_evals::ToolCallMatchOptions;

#[adam::eval(
    description: "Dynamic tools smoke: turn-scoped resolver tools win merges over session-scoped."
)]
async fn overwrite(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let first = t
        .send_text("Call the `shared` tool and report the source and turn values.")
        .await?;
    let session = first.session.clone();
    first.expect_ok()?;

    session
        .send_text("Call the `session_only` tool and report the source value.")
        .await?;

    t.succeeded();
    t.called_tool(
        "shared",
        ToolCallMatchOptions::default().output(serde_json::json!({ "source": "turn" })),
    );
    t.called_tool(
        "session_only",
        ToolCallMatchOptions::default().output(serde_json::json!({ "source": "session" })),
    );
    Ok(())
}
