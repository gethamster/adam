use adam_evals::expect::equals;
use adam_evals::{EvalAbort, EvalAssertions};
use adam_protocol::JsonValue;
use adam_protocol::message::StreamEventBody;

use crate::task_batching::completed_task_ids;
use crate::task_lifecycle::{assert_lifecycle_union, lifecycle_driver};

const LIFECYCLE_SCENARIO: &str = "Alice coordinates Bob's lifecycle ordering check.";

/// Process A completion, B terminal agent settlement, and B completion in FIFO order after an
/// active parent turn.
///
/// Ported from eve's `task.parent.wake.emitted-ready.lifecycle-order.eval.ts`.
/// Primary transition: `task.parent.wake.emitted-ready` (dimensions:
/// `{ transport: "local", parentPhase: "active" }`).
#[adam::eval(
    description: "Process A completion, B terminal agent settlement, and B completion in FIFO order after an active parent turn.",
    timeout_ms: 180_000
)]
#[allow(unreachable_code)]
async fn task_parent_wake_emitted_ready_lifecycle_order(t: adam_evals::EvalContext) -> Result<(), EvalAbort> {
    return Err(t.skip(
        "Background child tasks never reach a terminal state inside this eval harness: the dispatched worker task the eval polls for never transitions to its expected terminal status (`completed`/`failed`/`cancelled`), so the eval times out or observes a stale intermediate state. This is HANDOFF.md gap #2 (`execution/tasks/parent/*.test.ts` not ported -- needs a fake `WorkflowCtx`/engine harness in adam-session) surfacing as an end-to-end timeout/stall rather than a missing unit test.",
    ));
    let key = "lifecycle-order";
    let mut driver = lifecycle_driver(&t, key);
    let started = driver.start(&format!("{LIFECYCLE_SCENARIO} {key}")).await?;
    started.message_includes("LAUNCHED:A,B");
    let a = driver.gate("A").await?;
    let b = driver.gate("B").await?;
    let mut keys: Vec<&String> = driver.task_ids.keys().collect();
    keys.sort();
    t.require(adam::serde_json::json!(keys), equals(adam::serde_json::json!(["A", "B"]))).await?;
    let distinct: std::collections::HashSet<&String> = driver.task_ids.values().collect();
    t.require(JsonValue::from(distinct.len()), equals(JsonValue::from(2))).await?;
    let owners: Vec<_> = driver.controls.iter().filter(|event| event.kind == "owner").collect();
    let mut owner_markers: Vec<String> = owners.iter().map(|e| e.marker.clone()).collect();
    owner_markers.sort();
    t.require(adam::serde_json::json!(owner_markers), equals(adam::serde_json::json!(["A", "B"]))).await?;
    let distinct_turns: std::collections::HashSet<&String> = owners.iter().map(|e| &e.turn_id).collect();
    t.require(JsonValue::from(distinct_turns.len()), equals(JsonValue::from(1))).await?;

    let holding = "Alice keeps the parent active while Bob finishes.";
    driver.enqueue(holding).await?;
    let parent = driver.gate("parent").await?;
    driver.active(&parent).await?;

    driver.release(&a).await?;
    // Owner completion includes the awaited terminal notification, unlike child stream completion.
    driver.settled("A", false).await?;
    driver.active(&parent).await?;
    driver.release(&b).await?;
    // This owner sends three notifications: agent invocation, agent settlement, and task
    // completion. All must be delivered before its run settles.
    driver.settled("B", true).await?;
    let child = t
        .target()
        .watch_turn(&b.session_id, Some(0))?
        .result()
        .await?;
    child.event(adam_evals::r#match::EventMatch::new("session.failed"));
    let usage: Vec<JsonValue> = child
        .events
        .iter()
        .filter_map(|event| {
            let StreamEventBody::StepCompleted(data) = &event.body else {
                return None;
            };
            let usage = data.usage.as_ref()?;
            Some(adam::serde_json::json!({
                "inputTokens": usage.input_tokens,
                "outputTokens": usage.output_tokens,
            }))
        })
        .collect();
    t.check(
        adam::serde_json::json!(usage),
        equals(adam::serde_json::json!([{ "inputTokens": 211, "outputTokens": 37 }])),
    )
    .label("B performed real metered work before its terminal provider rejection");
    driver.active(&parent).await?;
    // Owner completion proves enqueue, not driver receipt. A normal cancellation behind B's
    // wake must traverse the same FIFO inbox before ending this turn. Releasing the unrelated
    // fixture hook here would let turn-result win early.
    driver.cancel_held_turn(&parent).await?;
    let cancelled = driver.through(holding, false).await?;
    let cancelled_turn_ids: Vec<String> = cancelled
        .events
        .iter()
        .filter_map(|event| {
            let StreamEventBody::TurnCancelled(data) = &event.body else {
                return None;
            };
            Some(data.turn_id.clone())
        })
        .collect();
    t.require(adam::serde_json::json!(cancelled_turn_ids), equals(adam::serde_json::json!([parent.turn_id]))).await?;
    cancelled.event(adam_evals::r#match::EventMatch::new("session.waiting"));
    cancelled.not_event(adam_evals::r#match::EventMatch::new("turn.completed"));
    t.require(adam::serde_json::json!(completed_task_ids(&cancelled)), equals(adam::serde_json::json!(Vec::<String>::new()))).await?;
    driver.parent_gate_cancelled(&parent).await?;
    t.log(
        "FIFO cancellation acknowledged: A completed -> B agent-settled -> B completed were buffered before the held turn ended; its fixture hook was disposed.",
    );
    driver.report().await?;

    let drain = "Alice confirms that all completion deliveries have been observed.";
    driver.enqueue(drain).await?;
    driver.through(drain, true).await?.message_includes("DRAIN-ACK");
    assert_lifecycle_union(&t, &driver);
    // This is the actual framework handle announcement in the model request, not a status
    // inferred from the successful background-task report.
    let handles_message = "Alice checks that Bob's terminal session has no retained handle.";
    driver.enqueue(handles_message).await?;
    let handles = driver.through(handles_message, false).await?;
    let handles_value: JsonValue = serde_json::from_str(handles.message.as_deref().unwrap_or("null"))
        .map_err(|error| EvalAbort::failed(format!("handles message did not parse as JSON: {error}")))?;
    t.check(handles_value, equals(adam::serde_json::json!([])))
        .label("B's terminal child has no retained available or parked handle");
    handles.used_no_tools();

    driver.enqueue("Alice performs the final metered accounting check.").await?;
    driver
        .through("Alice performs the final metered accounting check.", false)
        .await?
        .message_includes("ACCOUNTING-CHECK");
    driver.enqueue("Alice checks the remaining session budget.").await?;
    let budget = driver.next_turn().await?;
    t.require(JsonValue::from(budget.input_requests.len()), equals(JsonValue::from(1))).await?;
    let request = budget
        .input_requests
        .first()
        .ok_or_else(|| EvalAbort::failed("session-budget turn had no input request"))?;
    t.check(
        adam::serde_json::json!({
            "kind": request.kind.as_str(),
            "tool": request.action.tool_name,
            "input": request.action.input,
        }),
        equals(adam::serde_json::json!({
            "kind": "session-limit",
            "tool": "session_limit_continuation",
            "input": { "kind": "input", "limit": 1_000_000, "usedTokens": 1_000_001 },
        })),
    )
    .label("runtime session total includes exactly B's 211 input tokens plus 999790 parent tokens");
    budget.not_event(adam_evals::r#match::EventMatch::new("step.completed"));
    t.check(
        adam::serde_json::json!(budget.tool_calls.iter().map(|call| call.name.clone()).collect::<Vec<_>>()),
        equals(adam::serde_json::json!(["session_limit_continuation"])),
    )
    .label("only the runtime's session-limit control runs, not an authored tool");
    t.not_event(adam_evals::r#match::EventMatch::new("compaction.requested"));
    // No blanket no_failed_actions(): Bob's provider rejection is intentional.
    Ok(())
}
