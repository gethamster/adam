//! Actual public Compact and real automatic compaction hooks, paid Finish receipts and SQLite.
//! One outer test installs the single bundled model; helper journeys are not separate test counts.
//! Reopen means a fresh pool/runtime in this process, never an OS-process/crash claim.
#![allow(clippy::disallowed_methods)]

use std::sync::Arc;

use adam_harness::turn_tag_state::{TurnUsageState, get_turn_usage_state};
use adam_session::durable_session_store::DurableSessionState;
use adam_workflow::{RunStatus, Step, StepStatus, WorldStore};
use serde_json::Value;

#[path = "manual_compaction_usage/bundle.rs"]
mod bundle;
#[path = "manual_compaction_usage/host.rs"]
mod host;
#[path = "manual_compaction_usage/model.rs"]
mod model;
use host::Host;
use model::{Model, Scenario};

fn usage(state: &DurableSessionState) -> TurnUsageState {
    get_turn_usage_state(state.session_state()).expect("actual committed usage state")
}
fn event_count(events: &[Value], name: &str) -> usize {
    events.iter().filter(|event| event["type"] == name).count()
}
fn assert_summary_delta(before: &TurnUsageState, after: &TurnUsageState, count: usize) {
    assert_eq!(after.turn_id, before.turn_id, "maintenance has no new turn");
    assert_eq!(
        after.turn, before.turn,
        "do not attribute manual spend to the prior turn"
    );
    assert_eq!(
        after.session.input_tokens - before.session.input_tokens,
        14 * count as u64
    );
    assert_eq!(
        after.session.output_tokens - before.session.output_tokens,
        3 * count as u64
    );
    assert_eq!(
        after.session.cache_read_tokens - before.session.cache_read_tokens,
        2 * count as u64
    );
    assert_eq!(
        after.session.cache_write_tokens - before.session.cache_write_tokens,
        count as u64
    );
    assert_eq!(
        after.session.cost_usd - before.session.cost_usd,
        0.25 * count as f64
    );
}
fn directory(scenario: Scenario) -> tempfile::TempDir {
    let mut directory = tempfile::tempdir().unwrap();
    directory.disable_cleanup(true);
    eprintln!(
        "actual compaction {} journal: {}",
        scenario.name(),
        directory.path().display()
    );
    directory
}

// Successful maintenance commits its usage in the completed step checkpoint. Only
// failed-attempt adoption requires the separate v3 usage-handoff stream below.
async fn compact_checkpoints(host: &Host, id: &str) -> Vec<Step> {
    host.database
        .list_steps(id)
        .await
        .unwrap()
        .into_iter()
        .filter(|step| {
            step.step_name == "turnStep"
                && step.status == StepStatus::Completed
                && step
                    .input
                    .get("input")
                    .and_then(|input| input.get("control"))
                    == Some(&serde_json::json!("compact"))
        })
        .collect()
}

async fn manual(model: &Model, scenario: Scenario) {
    let directory = directory(scenario);
    let path = directory.path().join("session.sqlite");
    let host = Host::open(&path).await;
    let id = host.start(scenario).await;
    let before = host.checkpoint(&id, false).await;
    let before_usage = usage(&before);
    assert_eq!(model.observation(&id).ordinary, 1);
    let waiting_before = event_count(&host.events(&id).await, "session.waiting");
    if scenario == Scenario::TwoSummaries {
        let before_checkpoints = compact_checkpoints(&host, &id).await;
        assert!(before_checkpoints.is_empty());
        host.compact(&id).await;
        let first = host.checkpoint(&id, true).await;
        assert_eq!(
            model.observation(&id).summaries,
            1,
            "one generate fits the first Compact"
        );
        assert_summary_delta(&before_usage, &usage(&first), 1);
        let first_checkpoints = compact_checkpoints(&host, &id).await;
        assert_eq!(
            first_checkpoints.len(),
            1,
            "first actual Compact has its own completed native checkpoint"
        );
        let first_result: adam_session::session::turn_step_types::DurableStepResult =
            serde_json::from_value(first_checkpoints[0].output.clone().unwrap()).unwrap();
        assert_eq!(first_result.fields.session_state, first);
        // Explicitly request and adopt a second maintenance operation. A smaller tail must
        // never manufacture a second generate inside the first operation merely to fit it.
        host.compact(&id).await;
        let second = host.checkpoint(&id, true).await;
        assert_summary_delta(&usage(&first), &usage(&second), 1);
        let second_checkpoints = compact_checkpoints(&host, &id).await;
        assert_eq!(
            second_checkpoints.len(),
            2,
            "two real Compact commands commit distinct native checkpoints"
        );
        assert_eq!(second_checkpoints[0], first_checkpoints[0]);
        assert_ne!(second_checkpoints[0].step_id, second_checkpoints[1].step_id);
        let second_result: adam_session::session::turn_step_types::DurableStepResult =
            serde_json::from_value(second_checkpoints[1].output.clone().unwrap()).unwrap();
        assert_eq!(second_result.fields.session_state, second);
        assert!(
            host.receipts(&id).await.is_empty(),
            "successful maintenance needs no failed-attempt handoff"
        );
    } else {
        host.compact(&id).await;
    }
    let compacted = host.checkpoint(&id, true).await;
    let observed = model.observation(&id);
    let summaries = if scenario == Scenario::TwoSummaries {
        2
    } else {
        1
    };
    assert_eq!(
        observed.summaries, summaries,
        "count actual generate calls, not callback invocations"
    );
    assert_eq!(
        observed.ordinary, 1,
        "Compact is not an ordinary model turn"
    );
    let committed_compacts = compact_checkpoints(&host, &id).await;
    let compacted_receipts = host.receipts(&id).await;
    let compacted_usage = usage(&compacted);
    assert_summary_delta(&before_usage, &compacted_usage, summaries);
    let events = host.events(&id).await;
    assert_eq!(
        event_count(&events, "session.waiting"),
        waiting_before + summaries
    );
    assert_eq!(event_count(&events, "turn.cancelled"), 0);
    if scenario == Scenario::Blank {
        assert_eq!(
            observed.completed_hooks, 0,
            "blank validation fails before completed hooks"
        );
        assert_eq!(event_count(&events, "compaction.completed"), 0);
        assert_eq!(compacted.session().history, before.session().history);
    } else if scenario == Scenario::HookError {
        assert_eq!(observed.completed_hooks, 1);
        assert_eq!(
            observed.later_hooks, 0,
            "a thrown native hook error is not a cancellation request"
        );
        assert_eq!(event_count(&events, "compaction.completed"), 1);
        assert_eq!(compacted.session().history, before.session().history);
    } else {
        assert_eq!(observed.completed_hooks, summaries);
        assert_eq!(observed.later_hooks, summaries);
        assert_eq!(
            observed.ineligible, summaries,
            "manual hook must explicitly observe Ineligible"
        );
        assert_eq!(event_count(&events, "compaction.completed"), summaries);
    }
    let report_before = compacted
        .session_state()
        .unwrap()
        .get(adam_harness::turn_tag_state::REPORTED_SESSION_USAGE_STATE_KEY)
        .cloned();
    host.close().await;

    let host = Host::open(&path).await;
    host.drive(&id).await;
    let reopened = host.checkpoint(&id, true).await;
    assert_eq!(usage(&reopened), compacted_usage);
    assert_eq!(compact_checkpoints(&host, &id).await, committed_compacts);
    assert_eq!(host.receipts(&id).await, compacted_receipts);
    assert_eq!(
        reopened
            .session_state()
            .unwrap()
            .get(adam_harness::turn_tag_state::REPORTED_SESSION_USAGE_STATE_KEY)
            .cloned(),
        report_before
    );
    assert_eq!(
        host.events(&id).await,
        events,
        "reopen alone cannot republish or re-run a summary"
    );
    assert_eq!(model.observation(&id).summaries, summaries);
    host.send(
        &id,
        "A real later request after reopening manual compaction",
    )
    .await;
    assert_eq!(
        model.observation(&id).summaries,
        summaries,
        "a normal later turn must not rebill an old summary"
    );
    if scenario == Scenario::Limit {
        assert_eq!(
            model.observation(&id).ordinary,
            1,
            "manual paid spend must stop a subsequent provider admission"
        );
        assert!(
            event_count(&host.events(&id).await, "input.requested") > 0,
            "actual Session limit continuation, not only a numerical helper projection"
        );
    } else {
        assert_eq!(
            model.observation(&id).ordinary,
            2,
            "the native Session remains usable"
        );
        let later = usage(&host.checkpoint(&id, false).await);
        assert_eq!(
            later.session.input_tokens - compacted_usage.session.input_tokens,
            7
        );
        assert_eq!(
            later.session.output_tokens - compacted_usage.session.output_tokens,
            2
        );
        assert_eq!(
            later.session.cost_usd - compacted_usage.session.cost_usd,
            0.125
        );
        let events = host.events(&id).await;
        assert!(
            events
                .iter()
                .any(|event| event["type"] == "message.completed"
                    && event.to_string().contains("ACTUAL-REPLY-2"))
        );
    }
    host.close().await;
    directory.close().unwrap();
}

async fn paid_fault(model: &Model, unknown: bool) {
    let scenario = if unknown {
        Scenario::UnknownFault
    } else {
        Scenario::KnownFault
    };
    let directory = directory(scenario);
    let path = directory.path().join("session.sqlite");
    let host = Host::open(&path).await;
    let id = host.start(scenario).await;
    let before = usage(&host.checkpoint(&id, false).await);
    host.fault_completed(unknown);
    host.compact(&id).await;
    assert!(
        host.store
            .log()
            .iter()
            .any(|entry| entry.faulted && entry.token.as_deref() == Some("default")),
        "the actual completed-summary publication must reach the store fault"
    );
    let actual = model.observation(&id);
    let records = host.receipts(&id).await;
    if unknown {
        assert_eq!(
            actual.summaries, 1,
            "unconfirmed handoff cannot authorize another generate"
        );
        assert_eq!(host.status(&id).await, RunStatus::Failed);
        assert!(
            records.is_empty(),
            "the test must really prevent paid receipt confirmation"
        );
        assert!(host.store.log().iter().any(|entry| {
            entry.faulted
                && entry
                    .token
                    .as_ref()
                    .is_some_and(|name| name.contains("eve.internal.session-usage-handoff"))
        }));
        // No claim that this absent durable receipt means zero spend: one actual paid Finish happened.
    } else {
        assert_eq!(
            actual.summaries, 2,
            "one physical retry performs a second real paid generate"
        );
        let after = usage(&host.checkpoint(&id, true).await);
        assert_summary_delta(&before, &after, 2);
        assert_eq!(records.len(), 1);
        assert_eq!(records[0]["version"], 3);
        let observations = records[0]["observations"].as_array().unwrap();
        assert_eq!(observations.len(), 1);
        assert_eq!(observations[0]["session_only"], true);
        assert!(observations[0].get("turn_id").is_none());
        assert!(observations[0].get("step_index").is_none());
        assert!(observations[0].get("attempt_index").is_none());
        assert_eq!(observations[0]["cost_usd"], 0.25);
        assert_eq!(records[0]["models"], serde_json::json!([]));
    }
    let counts = (actual.ordinary, actual.summaries);
    host.close().await;
    let host = Host::open(&path).await;
    host.drive(&id).await;
    let after = model.observation(&id);
    assert_eq!(
        (after.ordinary, after.summaries),
        counts,
        "fresh pool/runtime does not replay a committed summary or bypass a terminal unknown receipt"
    );
    if !unknown {
        assert_summary_delta(&before, &usage(&host.checkpoint(&id, true).await), 2);
    }
    host.close().await;
    directory.close().unwrap();
}

async fn automatic(model: &Model, scenario: Scenario) {
    let directory = directory(scenario);
    let path = directory.path().join("session.sqlite");
    let host = Host::open(&path).await;
    let id = host.start(scenario).await;
    let first = usage(&host.checkpoint(&id, false).await);
    let events_before = host.events(&id).await.len();
    host.send(
        &id,
        "Second actual turn exercises the successful authored compaction hook",
    )
    .await;
    let observed = model.observation(&id);
    assert_eq!(observed.summaries, 1);
    let ordinary = if scenario == Scenario::AutoBatch {
        2
    } else {
        1
    };
    assert_eq!(
        observed.ordinary, ordinary,
        "hook cancellation precedes the next provider call"
    );
    assert_eq!(
        observed.effects,
        usize::from(scenario == Scenario::AutoBatch),
        "batched cancellation must preserve the real earlier tool effect"
    );
    assert_eq!((observed.completed_hooks, observed.later_hooks), (1, 1));
    assert_eq!(observed.ineligible, 0);
    let events = host.events(&id).await;
    let current = &events[events_before..];
    let completed = current
        .iter()
        .position(|event| event["type"] == "compaction.completed")
        .unwrap();
    let cancelled = current
        .iter()
        .position(|event| event["type"] == "turn.cancelled")
        .unwrap();
    let waiting = current
        .iter()
        .rposition(|event| event["type"] == "session.waiting")
        .unwrap();
    assert!(completed < cancelled && cancelled < waiting);
    assert_eq!(
        event_count(current, "step.completed"),
        usize::from(scenario == Scenario::AutoBatch),
        "the batched producer completed a real first call before the later summary was cancelled"
    );
    assert!(
        current
            .iter()
            .all(|event| event["type"] != "turn.failed" && event["type"] != "step.failed")
    );
    let checkpoint = host.checkpoint(&id, false).await;
    let after = usage(&checkpoint);
    let batch = scenario == Scenario::AutoBatch;
    assert_eq!(
        after.session.input_tokens - first.session.input_tokens,
        14 + if batch { 120_000 } else { 0 }
    );
    assert_eq!(
        after.session.output_tokens - first.session.output_tokens,
        3 + if batch { 2 } else { 0 }
    );
    assert_eq!(
        after.session.cost_usd - first.session.cost_usd,
        0.25 + if batch { 0.125 } else { 0.0 }
    );
    if batch {
        assert!(
            serde_json::to_string(&checkpoint.session().history)
                .unwrap()
                .contains("committed"),
            "selected real batch checkpoint retains the earlier inline result"
        );
    }
    host.close().await;
    let host = Host::open(&path).await;
    host.drive(&id).await;
    assert_eq!(usage(&host.checkpoint(&id, false).await), after);
    assert_eq!(host.events(&id).await, events);
    assert_eq!(model.observation(&id).summaries, 1);
    host.send(
        &id,
        "A real next input checks the paid total after authored hook cancellation",
    )
    .await;
    assert_eq!(
        model.observation(&id).ordinary,
        ordinary,
        "retained summary spend must enforce the next real Session budget before provider entry"
    );
    assert_eq!(model.observation(&id).summaries, 1);
    assert_eq!(model.observation(&id).effects, usize::from(batch));
    assert!(
        event_count(&host.events(&id).await, "input.requested") > 0,
        "real Session limit continuation must own this later input"
    );
    host.close().await;
    directory.close().unwrap();
}

#[tokio::test]
async fn actual_manual_and_automatic_compaction_keep_paid_usage_through_waiting_retry_and_reopen() {
    Box::pin(run_matrix()).await;
}

// Keep this newly authored orchestration future off the current-thread runtime's enclosing stack.
async fn run_matrix() {
    let model = Arc::new(Model::default());
    bundle::install(model.clone()).await;
    for scenario in [
        Scenario::Normal,
        Scenario::Blank,
        Scenario::HookError,
        Scenario::TwoSummaries,
        Scenario::Limit,
    ] {
        manual(&model, scenario).await;
    }
    paid_fault(&model, false).await;
    paid_fault(&model, true).await;
    automatic(&model, Scenario::AutoSingle).await;
    automatic(&model, Scenario::AutoBatch).await;
}
