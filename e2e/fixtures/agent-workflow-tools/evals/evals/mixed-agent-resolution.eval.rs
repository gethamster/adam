use adam_evals::{
    ActionStatus, EvalAbort, EvalAssertions, EventMatch, ToolCallMatchOptions, ValueMatcher,
};
use adam_protocol::JsonValue;

/// One model step issues `blocking_agent` (a waiting workflow tool wrapping `ctx.agent()`) and
/// `background_agent` (a background workflow tool wrapping the same call) together; the waiting
/// call resolves inline and the background call's result wakes a later turn.
#[adam::eval(
    description: "One model step mixes waiting and background workflow tools; waiting agent results resolve inline and the background result wakes a later turn."
)]
async fn mixed_agent_resolution(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let initial = t.send_text("WORKFLOW-MIXED-AGENTS-START").await?;
    initial.expect_ok()?;
    for tool in ["blocking_agent", "background_agent"] {
        initial.called_tool(
            tool,
            ToolCallMatchOptions::default()
                .count(1)
                .status(ActionStatus::Completed),
        );
    }
    initial.event(EventMatch::new("subagent.called").data(ValueMatcher::object([(
        "name",
        ValueMatcher::from("workflow-marker"),
    )])));
    initial.message_includes("WORKFLOW-MIXED-AGENTS-INITIAL-RESULT");
    initial.not_event(
        EventMatch::new("message.received").data(ValueMatcher::predicate(|data| {
            data.and_then(|data| data.get("message"))
                .is_some_and(|message| message.to_string().contains("WORKFLOW-CHILD:api:background"))
        })),
    );

    let mut session = initial.session.clone();
    let mut completed = None;
    for _attempt in 0..5 {
        let state = session.client_state();
        let live = t
            .target()
            .watch_turn(&state.session_id, Some(state.stream_index))?;
        let turn = live.result().await?;
        turn.expect_ok()?;
        if turn
            .message
            .as_deref()
            .is_some_and(|message| message.contains("WORKFLOW-REPORT-ACK"))
        {
            completed = Some(turn);
            break;
        }
        session = turn.session.clone();
    }
    let Some(completed) = completed else {
        return Err(EvalAbort::failed(
            "Background workflow result did not reach the parent after five turns.",
        ));
    };
    completed.expect_ok()?;
    completed.message_includes("WORKFLOW-REPORT-ACK");
    completed.event(EventMatch::new("message.received").count(1));
    completed.events_satisfy("background child result wakes the later turn", |events| {
        events.iter().any(|event| {
            let event = serde_json::to_value(event).unwrap_or(JsonValue::Null);
            event["type"] == "message.received"
                && event["data"]["message"].to_string().contains("api:background")
        })
    });

    t.succeeded();
    t.event(
        EventMatch::new("subagent.called")
            .data(ValueMatcher::object([(
                "name",
                ValueMatcher::from("workflow-marker"),
            )]))
            .count(2),
    );
    t.no_failed_actions();
    Ok(())
}
