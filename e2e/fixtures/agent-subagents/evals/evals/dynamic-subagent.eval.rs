use adam_evals::EvalAssertions;
use adam_evals::r#match::EventMatch;

/// Dynamic subagents are advertised when their resolver returns an agent config and omitted when
/// it returns nil.
#[adam::eval(
    description: "Dynamic subagents are advertised when their resolver returns an agent config and omitted when it returns nil."
)]
async fn dynamic_subagent(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let selected = t.send_text("Call conditional-marker exactly once.").await?;
    selected.expect_ok()?;
    selected.event(
        EventMatch::new("action.result")
            .count(1)
            .data(adam::serde_json::json!({
                "result": {
                    "kind": "tool-result",
                    "toolName": "conditional-marker",
                    "output": { "status": "working" }
                }
            })),
    );

    const MARKER: &str = "DYNAMIC_SUBAGENT_ENABLED";
    let mut cursor = selected.session.clone();
    let mut completed = None;
    for _ in 0..5 {
        let index = cursor.client_state().stream_index;
        let turn = cursor.watch_turn(Some(index))?.result().await?;
        turn.expect_ok()?;
        let matched = turn.message.as_deref().is_some_and(|m| m.contains(MARKER));
        cursor = turn.session.clone();
        if matched {
            completed = Some(turn);
            break;
        }
    }
    let completed = completed.ok_or_else(|| {
        adam_evals::EvalAbort::failed(format!(
            "Dynamic subagent result did not include {MARKER} after five turns."
        ))
    })?;

    let omitted = completed
        .session
        .send_text("Call omitted-marker exactly once.")
        .await?;
    omitted.not_event(EventMatch::new("subagent.called").data(adam::serde_json::json!({
        "name": "omitted-marker"
    })));
    omitted.no_failed_actions();
    crate::golden::assert_conforms("agent-subagents", "dynamic-subagent", &omitted.events);
    Ok(())
}
