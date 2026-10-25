//! Eve #3565's authored direct/waiting/background hook audit, including the final
//! `210914f1` oracle against the actual child completion rather than a guessed marker.

use adam_evals::{
    ActionStatus, EvalAbort, EvalAssertions, EvalContext, EventMatch, ToolCallMatchOptions,
    ValueMatcher,
};
use adam_protocol::{JsonValue, StreamEventBody};

#[adam::eval(description: "Direct delegation retains typed and wildcard parent hook observations.")]
async fn direct(t: EvalContext) -> Result<(), EvalAbort> {
    audit_delegation(t, "direct").await
}

#[adam::eval(description: "Waiting delegation retains typed and wildcard parent hook observations.")]
async fn waiting(t: EvalContext) -> Result<(), EvalAbort> {
    audit_delegation(t, "waiting").await
}

#[adam::eval(description: "Background delegation retains typed and wildcard parent hook observations.")]
async fn background(t: EvalContext) -> Result<(), EvalAbort> {
    audit_delegation(t, "background").await
}

async fn audit_delegation(t: EvalContext, mode: &str) -> Result<(), EvalAbort> {
    let initial = t
        .send_text(&format!(
            "Alice asks Bob to review a short report and return his result. SUBAGENT-HOOKS:{mode}"
        ))
        .await?;
    initial.expect_ok()?;
    let marker = match mode {
        "direct" => "Alice's hook audit",
        "waiting" => "hook-audit:blocking",
        _ => "hook-audit:background",
    };
    let completed = if mode == "waiting" {
        initial.clone()
    } else {
        let state = initial.session.client_state();
        t.target()
            .watch_turn(&initial.session_id, Some(state.stream_index))?
            .result()
            .await?
    };
    completed.expect_ok()?;
    completed.message_includes(marker);

    let audit = completed
        .session
        .send_text(
            "Alice reviews the recorded hook observations for Bob's completed report. SUBAGENT-HOOKS:AUDIT",
        )
        .await?;
    audit.expect_ok()?;
    audit.called_tool(
        "read_subagent_hooks",
        ToolCallMatchOptions::default()
            .count(1)
            .status(ActionStatus::Completed),
    );
    let observations = audit
        .tool_calls
        .iter()
        .find(|call| call.name == "read_subagent_hooks")
        .and_then(|call| call.output.clone());
    let parent_session_id = initial.session_id;
    let parent_message = completed.message;
    t.events_satisfy(
        "both hook subscriptions receive the parent's exact child result once",
        move |events| {
            let Some(JsonValue::Array(records)) = observations.as_ref() else {
                return false;
            };
            let completion = events.iter().find_map(|event| match &event.body {
                StreamEventBody::SubagentCompleted(data) => Some(data),
                _ => None,
            });
            let Some(completion) = completion else {
                return false;
            };
            records.len() == 4
                && completion.output.starts_with("WORKFLOW-CHILD:")
                && parent_message
                    .as_ref()
                    .is_some_and(|message| message.contains(&completion.output))
                && records.iter().all(|record| {
                    record["sessionId"].as_str() == Some(parent_session_id.as_str())
                        && record["callId"].as_str() == Some(completion.call_id.as_str())
                })
                && ["typed", "wildcard"].into_iter().all(|subscriber| {
                    records
                        .iter()
                        .filter(|record| {
                            record["subscriber"] == subscriber
                                && record["type"] == "subagent.called"
                        })
                        .count()
                        == 1
                        && records
                            .iter()
                            .filter(|record| {
                                record["subscriber"] == subscriber
                                    && record["type"] == "subagent.completed"
                                    && record["output"].as_str() == Some(completion.output.as_str())
                            })
                            .count()
                            == 1
                })
        },
    );
    t.event(
        EventMatch::new("subagent.called")
            .data(ValueMatcher::object([(
                "name",
                ValueMatcher::from("workflow-marker"),
            )]))
            .count(1),
    );
    t.event(
        EventMatch::new("subagent.completed")
            .data(ValueMatcher::object([(
                "subagentName",
                ValueMatcher::from("workflow-marker"),
            )]))
            .count(1),
    );
    t.not_event(EventMatch::new("session.failed"));
    t.no_failed_actions();
    t.succeeded();
    Ok(())
}
