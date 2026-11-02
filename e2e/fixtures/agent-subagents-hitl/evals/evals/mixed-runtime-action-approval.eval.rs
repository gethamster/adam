use adam_evals::EvalAssertions;
use adam_evals::r#match::{
    EventMatch, InputRequestMatchOptions, SubagentCallMatchOptions, ToolCallMatchOptions,
};
use adam_evals::types::{ActionStatus, SubagentStatus};

const COLLISION_MARKER: &str = "MIXED-PARK-COMPLETE-7K2M";

/// Regression coverage for <https://github.com/vercel/eve/issues/1201>.
///
/// One model step requests an approval-gated tool and a subagent together. The background task
/// may return its receipt first, but the root turn must retain the approval and re-park instead
/// of resuming the model with an unanswered tool call.
#[adam::eval(
    description: "A root approval and subagent call from one model step both survive parking."
)]
async fn mixed_runtime_action_approval(
    t: adam_evals::EvalContext,
) -> Result<(), adam_evals::EvalAbort> {
    let parked = t
        .send_text(&format!(
            "Call the collision-gate tool with marker \"{COLLISION_MARKER}\" and the \
             collision-child subagent in the same assistant response.\nDo not wait for one call \
             before making the other.\nAfter both results arrive, reply with exactly \
             {COLLISION_MARKER}.",
        ))
        .await?;
    let session = parked.session.clone();

    parked.called_tool(
        "collision-gate",
        ToolCallMatchOptions::default()
            .count(1)
            .status(ActionStatus::Pending),
    );
    parked.called_subagent(
        "collision-child",
        SubagentCallMatchOptions {
            count: Some(1.into()),
            status: Some(SubagentStatus::Working),
            ..Default::default()
        },
    );
    parked.event_order([
        EventMatch::new("actions.requested"),
        EventMatch::new("action.result").data(adam::serde_json::json!({
            "result": {
                "kind": "tool-result",
                "toolName": "collision-child",
                "output": { "status": "working" }
            }
        })),
        EventMatch::new("input.requested"),
        EventMatch::new("session.waiting"),
    ]);
    session.require_input_request(InputRequestMatchOptions {
        display: Some("confirmation".into()),
        tool_name: Some("collision-gate".to_string()),
        ..Default::default()
    })?;

    let before_approval = session.client_state().stream_index;
    let resumed = session.respond_all("approve").await?;
    resumed.expect_ok()?;
    // The response stream can skip an intervening background delivery. Recover from the
    // pre-approval cursor when the child completion has not been observed yet.
    let has_completed_child = |session: &adam_evals::EvalSession| {
        session
            .snapshot()
            .derived
            .subagent_calls
            .iter()
            .any(|call| {
                call.call_id.as_deref() == Some("collision-child-call")
                    && call.status == SubagentStatus::Completed
            })
    };
    let has_completed_result = |turn: &adam_evals::EvalTurn| {
        turn.message
            .as_deref()
            .is_some_and(|message| message.contains(COLLISION_MARKER))
            && has_completed_child(&turn.session)
    };
    let completed = if has_completed_result(&resumed) {
        resumed
    } else {
        let mut found_turn = None;
        let mut cursor = resumed.session.clone();
        let mut index = if has_completed_child(&cursor) {
            cursor.client_state().stream_index
        } else {
            before_approval
        };
        for _ in 0..5 {
            let turn = cursor.watch_turn(Some(index))?.result().await?;
            index += turn.events.len() as i64;
            turn.no_failed_actions();
            let matched = has_completed_result(&turn);
            cursor = turn.session.clone();
            if matched {
                found_turn = Some(turn);
                break;
            }
        }
        found_turn.ok_or_else(|| {
            adam_evals::EvalAbort::failed(
                "Mixed approval result did not reach the parent after five turns.",
            )
        })?
    };
    completed.message_includes(COLLISION_MARKER);

    t.succeeded();
    t.no_failed_actions();
    t.called_tool(
        "collision-gate",
        ToolCallMatchOptions::default()
            .count(1)
            .status(ActionStatus::Completed),
    );
    t.called_subagent(
        "collision-child",
        SubagentCallMatchOptions {
            count: Some(1.into()),
            status: Some(SubagentStatus::Completed),
            ..Default::default()
        },
    );
    t.event(
        EventMatch::new("subagent.completed")
            .count(1)
            .data(adam::serde_json::json!({
                "callId": "collision-child-call",
                "subagentName": "collision-child"
            })),
    );
    Ok(())
}
