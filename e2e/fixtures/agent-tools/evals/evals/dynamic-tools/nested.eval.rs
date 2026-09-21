use adam_evals::EvalAssertions;
// One resolver returns a helper-built tool (closing over the helper param and handler vars) and
// an inline tool; both survive replay.
use adam_evals::ToolCallMatchOptions;

#[adam::eval(
    description: "Dynamic tools smoke: helper-built and inline tools from one resolver survive replay."
)]
async fn nested(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let first = t
        .send_text("Call the `nested_query` tool and tell me exactly what it returned.")
        .await?;
    let session = first.session.clone();
    first.expect_ok()?;

    session
        .send_text("Now call the `nested_status` tool and tell me exactly what it returned.")
        .await?;

    t.succeeded();
    t.called_tool(
        "nested_query",
        ToolCallMatchOptions::default().output(serde_json::json!({
            "action": "query",
            "endpoint": "/v2/query",
            "source": "helper",
        })),
    );
    t.called_tool(
        "nested_status",
        ToolCallMatchOptions::default().output(serde_json::json!({ "tier": "premium", "source": "inline" })),
    );
    Ok(())
}
