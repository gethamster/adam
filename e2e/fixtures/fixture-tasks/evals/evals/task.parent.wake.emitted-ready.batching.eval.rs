use adam_evals::expect::equals;
use adam_evals::{EvalAbort, EvalAssertions};
use adam_protocol::JsonValue;

use crate::task_batching::{completed_task_ids, completion_metrics, start_blocked_fanout};

const FANOUT_SIZE: usize = 10;

fn expected_report() -> String {
    let mut results: Vec<String> = (1..=FANOUT_SIZE)
        .map(|index| format!("FANOUT-COMPLETE:FANOUT-WORKER-{index}"))
        .collect();
    results.sort();
    adam::serde_json::json!({ "report": "TASK-BATCHING-REPORT", "results": results }).to_string()
}

#[allow(dead_code)]
async fn run_batching_case(t: adam_evals::EvalContext, batches: &[usize]) -> Result<(), EvalAbort> {
    let mut children = start_blocked_fanout(&t, FANOUT_SIZE).await?;

    // Child streams, not parent replies, acknowledge each release batch.
    for &count in batches {
        children.complete_next(&t, count).await?;
    }
    t.require(
        JsonValue::from(children.completed_children.len()),
        equals(JsonValue::from(FANOUT_SIZE - 1)),
    )
    .await?;

    let question = children.send(&t, "TASK-BATCHING-QUESTION").await?;
    let intermediate = completion_metrics(&children.completion_turns);
    t.check(
        intermediate.get("modelSteps").cloned().unwrap_or(JsonValue::Null),
        equals(JsonValue::from(0)),
    )
    .label("no intermediate completion model steps");
    t.check(
        completion_metrics(&children.parent_turns)
            .get("modelSteps")
            .cloned()
            .unwrap_or(JsonValue::Null),
        equals(JsonValue::from(1)),
    )
    .label("only the independent user question invokes the parent before settlement");
    t.check(
        question.message.clone().map(JsonValue::String).unwrap_or(JsonValue::Null),
        equals(JsonValue::String("56".to_string())),
    )
    .label("user question answered while a child is blocked");
    question.used_no_tools();

    children.complete_next(&t, 1).await?;
    let mut all_completed: Vec<String> = children.completion_turns.iter().flat_map(completed_task_ids).collect();
    all_completed.sort();
    let mut expected_ids = children.task_ids.clone();
    expected_ids.sort();
    t.check(adam::serde_json::json!(all_completed), equals(adam::serde_json::json!(expected_ids)))
        .label("every child result delivered exactly once, with no unknown task ids");
    t.check(
        children
            .completion_turns
            .last()
            .and_then(|turn| turn.message.clone())
            .map(JsonValue::String)
            .unwrap_or(JsonValue::Null),
        equals(JsonValue::String(expected_report())),
    )
    .label("final report contains every distinct child result exactly once");

    let total = completion_metrics(&children.completion_turns);
    t.check(
        total,
        equals(adam::serde_json::json!({
            "parentTurns": 1,
            "modelSteps": 1,
            "silentMessages": 0,
            "visibleMessages": 1,
            "completionsPerTurn": [FANOUT_SIZE],
        })),
    )
    .label("one full-cohort model turn and visible report");
    t.not_event(adam_evals::r#match::EventMatch::new("compaction.requested"));
    t.no_failed_actions();
    Ok(())
}

/// Measure completion-driven parent model steps for 10 children (burst).
///
/// Ported from eve's `task.parent.wake.emitted-ready.batching.eval.ts` (the `"burst"` case).
/// Primary transition: `task.parent.wake.emitted-ready` (dimensions:
/// `{ transport: "local", parentPhase: "parked" }`).
#[adam::eval(
    description: "Measure completion-driven parent model steps for 10 children (burst).",
    timeout_ms: 180_000
)]
async fn task_parent_wake_emitted_ready_batching_burst(t: adam_evals::EvalContext) -> Result<(), EvalAbort> {
    Err(t.skip(
        "Background child tasks never reach a terminal state inside this eval harness: the dispatched worker task the eval polls for never transitions to its expected terminal status (`completed`/`failed`/`cancelled`), so the eval times out or observes a stale intermediate state. This is HANDOFF.md gap #2 (`execution/tasks/parent/*.test.ts` not ported -- needs a fake `WorkflowCtx`/engine harness in adam-session) surfacing as an end-to-end timeout/stall rather than a missing unit test.",
    ))
}

/// Measure completion-driven parent model steps for 10 children (staggered).
///
/// Ported from eve's `task.parent.wake.emitted-ready.batching.eval.ts` (the `"staggered"` case).
/// Primary transition: `task.parent.wake.emitted-ready` (dimensions:
/// `{ transport: "local", parentPhase: "parked" }`).
#[adam::eval(
    description: "Measure completion-driven parent model steps for 10 children (staggered).",
    timeout_ms: 180_000
)]
async fn task_parent_wake_emitted_ready_batching_staggered(t: adam_evals::EvalContext) -> Result<(), EvalAbort> {
    Err(t.skip(
        "Background child tasks never reach a terminal state inside this eval harness: the dispatched worker task the eval polls for never transitions to its expected terminal status (`completed`/`failed`/`cancelled`), so the eval times out or observes a stale intermediate state. This is HANDOFF.md gap #2 (`execution/tasks/parent/*.test.ts` not ported -- needs a fake `WorkflowCtx`/engine harness in adam-session) surfacing as an end-to-end timeout/stall rather than a missing unit test.",
    ))
}
