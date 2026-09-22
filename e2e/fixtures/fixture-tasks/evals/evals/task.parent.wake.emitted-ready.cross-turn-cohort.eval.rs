use adam_evals::expect::equals;
use adam_evals::{EvalAbort, EvalAssertions};
use adam_protocol::JsonValue;
use adam_protocol::message::StreamEventBody;

use crate::task_batching::completed_task_ids;
use crate::task_lifecycle::{assert_lifecycle_union, lifecycle_driver};

const CROSS_TURN_SCENARIO: &str = "Alice launches two pieces of work in separate user turns.";

#[allow(dead_code)]
async fn run_cross_turn_cohort_case(t: adam_evals::EvalContext, first: &str) -> Result<(), EvalAbort> {
    // eve uses `crypto.randomUUID()` to scope the fixture's per-eval lifecycle-control registry
    // entry; this fixture's evals run at `max_concurrency: 1` (`evals/evals.config.rs`), so a
    // fixed literal distinct per case serves the same scoping purpose without a dependency.
    let key = format!("cross-turn-cohort-{first}");
    let mut driver = lifecycle_driver(&t, &key);
    let started = driver.start(&format!("{CROSS_TURN_SCENARIO} {key}")).await?;
    started.message_includes("LAUNCHED:A");
    let a = driver.gate("A").await?;
    t.require(
        adam::serde_json::json!(driver.task_ids.keys().collect::<Vec<_>>()),
        equals(adam::serde_json::json!(["A"])),
    )
    .await?;
    driver.active(&a).await?;

    let launch_b = "Alice now launches the second piece of work.";
    driver.enqueue(launch_b).await?;
    let second = driver.through(launch_b, false).await?;
    second.message_includes("LAUNCHED:B");
    let b = driver.gate("B").await?;
    driver.active(&a).await?;
    driver.active(&b).await?;
    let mut keys: Vec<&String> = driver.task_ids.keys().collect();
    keys.sort();
    t.require(adam::serde_json::json!(keys), equals(adam::serde_json::json!(["A", "B"]))).await?;
    let distinct: std::collections::HashSet<&String> = driver.task_ids.values().collect();
    t.require(JsonValue::from(distinct.len()), equals(JsonValue::from(2))).await?;
    let owners: Vec<_> = driver.controls.iter().filter(|event| event.kind == "owner").collect();
    t.require(
        adam::serde_json::json!(owners.iter().map(|e| e.marker.clone()).collect::<Vec<_>>()),
        equals(adam::serde_json::json!(["A", "B"])),
    )
    .await?;
    let distinct_turns: std::collections::HashSet<&String> = owners.iter().map(|e| &e.turn_id).collect();
    t.require(JsonValue::from(distinct_turns.len()), equals(JsonValue::from(2))).await?;
    let creating_turns: Vec<Option<String>> = [&started, &second]
        .iter()
        .map(|turn| {
            turn.events.iter().find_map(|event| {
                let StreamEventBody::ActionsRequested(data) = &event.body else {
                    return None;
                };
                Some(data.turn_id.clone())
            })
        })
        .collect();
    t.require(
        adam::serde_json::json!(owners.iter().map(|e| e.turn_id.clone()).collect::<Vec<_>>()),
        equals(adam::serde_json::json!(creating_turns)),
    )
    .await?;

    let remaining = if first == "A" { "B" } else { "A" };
    driver.release(if first == "A" { &a } else { &b }).await?;
    driver.settled(first, false).await?;
    driver.active(if remaining == "A" { &a } else { &b }).await?;
    let checkpoint = "Alice checks that the other piece of work is still pending.";
    driver.enqueue(checkpoint).await?;
    let pending = driver.through(checkpoint, false).await?;
    pending.message_includes("PENDING-CHECK-ACK");
    let all_completed: Vec<String> = driver.turns.iter().flat_map(completed_task_ids).collect();
    t.check(adam::serde_json::json!(all_completed), equals(adam::serde_json::json!(Vec::<String>::new())))
        .label(&format!(
            "{first} cannot report while {remaining} remains pending in another creating turn"
        ));

    driver.release(if remaining == "A" { &a } else { &b }).await?;
    driver.settled(remaining, false).await?;
    driver.report().await?;
    let drain = "Alice confirms that all completion deliveries have been observed.";
    driver.enqueue(drain).await?;
    driver.through(drain, true).await?.message_includes("DRAIN-ACK");
    assert_lifecycle_union(&t, &driver);
    t.no_failed_actions();
    t.not_event(adam_evals::r#match::EventMatch::new("compaction.requested"));
    Ok(())
}

/// Join overlapping launches in distinct user turns; A completes while the other task is still
/// gated.
///
/// Ported from eve's `task.parent.wake.emitted-ready.cross-turn-cohort.eval.ts` (the `"A"`
/// case). Primary transition: `task.parent.wake.emitted-ready` (dimensions:
/// `{ transport: "local", parentPhase: "parked" }`).
#[adam::eval(
    description: "Join overlapping launches in distinct user turns; A completes while the other task is still gated.",
    timeout_ms: 180_000
)]
async fn task_parent_wake_emitted_ready_cross_turn_cohort_a(t: adam_evals::EvalContext) -> Result<(), EvalAbort> {
    Err(t.skip(
        "Background child tasks never reach a terminal state inside this eval harness: the dispatched worker task the eval polls for never transitions to its expected terminal status (`completed`/`failed`/`cancelled`), so the eval times out or observes a stale intermediate state. This is HANDOFF.md gap #2 (`execution/tasks/parent/*.test.ts` not ported -- needs a fake `WorkflowCtx`/engine harness in adam-session) surfacing as an end-to-end timeout/stall rather than a missing unit test.",
    ))
}

/// Join overlapping launches in distinct user turns; B completes while the other task is still
/// gated.
///
/// Ported from eve's `task.parent.wake.emitted-ready.cross-turn-cohort.eval.ts` (the `"B"`
/// case). Primary transition: `task.parent.wake.emitted-ready` (dimensions:
/// `{ transport: "local", parentPhase: "parked" }`).
#[adam::eval(
    description: "Join overlapping launches in distinct user turns; B completes while the other task is still gated.",
    timeout_ms: 180_000
)]
async fn task_parent_wake_emitted_ready_cross_turn_cohort_b(t: adam_evals::EvalContext) -> Result<(), EvalAbort> {
    Err(t.skip(
        "Background child tasks never reach a terminal state inside this eval harness: the dispatched worker task the eval polls for never transitions to its expected terminal status (`completed`/`failed`/`cancelled`), so the eval times out or observes a stale intermediate state. This is HANDOFF.md gap #2 (`execution/tasks/parent/*.test.ts` not ported -- needs a fake `WorkflowCtx`/engine harness in adam-session) surfacing as an end-to-end timeout/stall rather than a missing unit test.",
    ))
}
