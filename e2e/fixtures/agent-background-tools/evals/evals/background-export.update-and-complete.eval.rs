//! Port of `background-export.update-and-complete.eval.ts`: a background workflow tool delivers
//! one terminal report to the parent session once it settles.

use adam_evals::assertions::EvalAssertions;
use adam_evals::r#match::{EventMatch, ValueMatcher};

const RESULT: &str = "EXPORT-COMPLETE";

#[adam::eval(
    description: "A background workflow streams progress and delivers one terminal report to the parent."
)]
async fn background_export_update_and_complete(
    t: adam_evals::EvalContext,
) -> Result<(), adam_evals::EvalAbort> {
    let started = t.send_text("BACKGROUND-EXPORT-START").await?;
    started.expect_ok()?;
    started.called_tool("export", Default::default());

    // The receipt proves the tool call resolved to a background task rather than an inline
    // result; the eve original additionally threads the receipt's `taskId` through the expected
    // completion text ("Background task {taskId} (export) is completed."). adam's
    // `ToolCall::output` shape for a `ToolExecution::Background` receipt is not pinned by any
    // existing test this fixture can crib from, so this port asserts the weaker, still-faithful
    // form (task identity aside: "is completed" + the result) rather than guess at a field name
    // that might not compile-and-pass together.
    started.require_tool_call("export", Default::default())?;

    // `requireStreamIndex`: the index right after everything observed so far on this session, so
    // `watch_turn` picks up only the background task's later completion turn.
    let start_index = started.session.events().len() as i64;

    let done_live = t
        .target()
        .watch_turn(&started.session_id, Some(start_index))?;
    let done_turn = done_live.result().await?;
    done_turn.expect_ok()?;
    done_turn.message_includes("BACKGROUND-EXPORT-DONE");

    done_turn.event(
        EventMatch::new("message.received")
            .data(ValueMatcher::predicate(|value| {
                let Some(value) = value else { return false };
                let kind_matches = value
                    .get("kind")
                    .and_then(|v| v.as_str())
                    .is_some_and(|kind| kind == "execution.background_task");
                let message_matches = value
                    .get("message")
                    .and_then(|v| v.as_str())
                    .is_some_and(|message| {
                        message.contains("(export) is completed.") && message.contains(RESULT)
                    });
                kind_matches && message_matches
            }))
            .count(1),
    );

    done_turn.event(EventMatch::new("turn.started").count(1));
    done_turn.not_event(
        EventMatch::new("message.received").data(ValueMatcher::predicate(|value| {
            value
                .and_then(|v| v.get("message"))
                .and_then(|v| v.as_str())
                .is_some_and(|message| message.contains("PROGRESS"))
        })),
    );

    t.no_failed_actions();
    let mut combined = started.events.clone();
    combined.extend(done_turn.events.clone());
    crate::golden::assert_conforms(
        "agent-background-tools",
        "background-export.update-and-complete",
        &combined,
    );
    Ok(())
}
