//! Port of `scheduled-export.quiet-launch.eval.ts`: a schedule-dispatched background export
//! acknowledges nothing on its launching turn and reports once on completion.

use adam_evals::assertions::EvalAssertions;
use adam_evals::r#match::{EventMatch, ValueMatcher};

const FINAL: &str = "SCHEDULED-EXPORT-DONE";

#[adam::eval(
    description: "Quiet scheduled launch: a schedule-dispatched background export acknowledges nothing and reports once on completion."
)]
async fn scheduled_export_quiet_launch(
    t: adam_evals::EvalContext,
) -> Result<(), adam_evals::EvalAbort> {
    if !t.target().capabilities().dev_routes {
        return Err(t.skip("Target has no dev routes; schedule dispatch is dev-only."));
    }

    // Scheduled root dispatch: the schedule, not an inbound turn, creates the session.
    let dispatch = t.target().dispatch_schedule("scheduled-export").await?;
    if dispatch.schedule_id != "scheduled-export" {
        return Err(adam_evals::EvalAbort::failed(format!(
            "expected scheduleId \"scheduled-export\", got {:?}",
            dispatch.schedule_id
        )));
    }
    if dispatch.session_ids.is_empty() {
        return Err(adam_evals::EvalAbort::failed(
            "schedule dispatch started no session",
        ));
    }
    let session_id = dispatch.session_ids[0].clone();

    // The launching turn: dispatches the background export, then delivers nothing — no launch
    // acknowledgement.
    let session = t.target().attach_session(&session_id, None).await?;
    session.succeeded();
    session.called_tool("export", Default::default());
    session.event(EventMatch::new("session.waiting"));
    session.event(
        EventMatch::new("message.completed")
            .data(ValueMatcher::predicate(|value| {
                value.is_some_and(|value| {
                    value.get("finishReason").and_then(|v| v.as_str()) != Some("tool-calls")
                        && value.get("message").is_some_and(|m| m.is_null())
                })
            }))
            .count(1),
    );
    session.not_event(EventMatch::new("message.completed").data(ValueMatcher::predicate(
        |value| {
            value.is_some_and(|value| {
                value.get("finishReason").and_then(|v| v.as_str()) != Some("tool-calls")
                    && !value.get("message").is_some_and(|m| m.is_null())
            })
        },
    )));

    let start_index = session.events().len() as i64;
    let done_live = t.target().watch_turn(&session_id, Some(start_index))?;
    let done_turn = done_live.result().await?;
    done_turn.expect_ok()?;
    done_turn.message_includes(FINAL);
    done_turn.event(
        EventMatch::new("message.completed")
            .data(ValueMatcher::predicate(|value| {
                value.is_some_and(|value| {
                    value.get("finishReason").and_then(|v| v.as_str()) != Some("tool-calls")
                        && !value.get("message").is_some_and(|m| m.is_null())
                })
            }))
            .count(1),
    );

    // Every observable task wake retains framework provenance.
    for event in &done_turn.events {
        let value = serde_json::to_value(event).unwrap_or_default();
        if value.get("type").and_then(|v| v.as_str()) == Some("message.received") {
            let kind_ok = value
                .get("data")
                .and_then(|data| data.get("kind"))
                .and_then(|kind| kind.as_str())
                == Some("execution.background_task");
            if !kind_ok {
                return Err(adam_evals::EvalAbort::failed(format!(
                    "message.received event without framework provenance: {value}"
                )));
            }
        }
    }

    t.no_failed_actions();
    t.succeeded();
    Ok(())
}
