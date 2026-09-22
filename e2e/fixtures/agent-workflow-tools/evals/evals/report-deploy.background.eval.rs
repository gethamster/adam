use adam_evals::{EvalAssertions, EvalAbort, EventMatch, ToolCallMatchOptions, ValueMatcher};
use adam_protocol::JsonValue;

/// A background workflow tool returns a receipt, consumes intermediate yields without progress
/// notifications, and reports its return value (`agent/tools/report_deploy.rs`).
#[adam::eval(
    description: "A background workflow tool returns a receipt, consumes intermediate yields without progress notifications, and reports its return value."
)]
async fn report_deploy_background(
    t: adam_evals::EvalContext,
) -> Result<(), adam_evals::EvalAbort> {
    let started = t.send_text("WORKFLOW-REPORT-START").await?;
    started.expect_ok()?;
    started.called_tool("report_deploy", ToolCallMatchOptions::default());
    started.not_event(EventMatch::new("action.partial"));

    let receipt = started.require_tool_call("report_deploy", ToolCallMatchOptions::default())?;
    let Some(task_id) = receipt
        .output
        .as_ref()
        .and_then(|output| output.get("taskId"))
        .and_then(JsonValue::as_str)
        .map(str::to_string)
    else {
        return Err(EvalAbort::failed("report_deploy receipt is missing taskId."));
    };

    let state = started.session.client_state();
    let done_live = t
        .target()
        .watch_turn(&state.session_id, Some(state.stream_index))?;
    let done_turn = done_live.result().await?;
    done_turn.expect_ok()?;
    done_turn.message_includes("WORKFLOW-REPORT-DONE");
    let expected = format!("Background task {task_id} (report_deploy) is completed.");
    done_turn.events_satisfy(
        "parent receives the run's return value with task identity",
        move |events| {
            events.iter().any(|event| {
                let event = serde_json::to_value(event).unwrap_or(JsonValue::Null);
                let text = message_text(&event["data"]["message"]);
                event["type"] == "message.received"
                    && text.contains(&expected)
                    && text.contains("WORKFLOW-REPORT-COMPLETE")
            })
        },
    );
    done_turn.event(EventMatch::new("turn.started").count(1));
    done_turn.not_event(EventMatch::new("action.partial"));
    done_turn.not_event(
        EventMatch::new("message.received").data(ValueMatcher::predicate(|data| {
            data.and_then(|data| data.get("message"))
                .is_some_and(|message| message_text(message).contains("PROGRESS"))
        })),
    );
    t.no_failed_actions();
    Ok(())
}

/// `messageText(message)`: a string passes through; anything else is JSON-stringified.
fn message_text(message: &JsonValue) -> String {
    match message {
        JsonValue::String(text) => text.clone(),
        other => other.to_string(),
    }
}
