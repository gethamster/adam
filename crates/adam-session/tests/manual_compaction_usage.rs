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
#[path = "support/drive_limit.rs"]
mod drive_limit;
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

// Private records are observed from the actual file-backed store, never installed by the fixture.
async fn assert_memory_bindings(host: &Host, model: &Model, id: &str, count: usize) -> Vec<Value> {
    let records = host.openings(id).await;
    let openings: Vec<_> = records
        .iter()
        .filter(|record| record["kind"] == "opening")
        .collect();
    assert_eq!(openings.len(), count);
    let memory = model.memory(id);
    assert!(!memory.is_empty());
    for operation in &memory {
        assert_eq!(operation.scope.namespace, "compaction-fixture");
        assert_eq!(
            operation.scope.value,
            adam_definitions::memory::MemoryScopeValue::One("alice-memory".into())
        );
        assert!(!operation.messages.is_empty());
        let phase = format!("compaction.{}", operation.phase);
        let opening = openings
            .iter()
            .find(|opening| {
                let prefix = format!(
                    "eve-memory-compaction-v1:{id}:{}:{}:{phase}:",
                    opening["step_id"].as_str().unwrap(),
                    opening["ordinal"].as_u64().unwrap()
                );
                operation.id.starts_with(&prefix)
            })
            .expect("callback key belongs to a physically accepted native opening");
        assert_eq!(opening["run_id"], id);
        assert_eq!(opening["session_id"], id);
        let native = host
            .database
            .get_step(id, opening["step_id"].as_str().unwrap())
            .await
            .unwrap();
        assert_eq!(native.input, opening["original_input"]);
        assert_eq!(native.step_name, "turnStep");
        assert!(
            records.iter().any(|record| {
                record["kind"] == "target"
                    && record["ordinal"] == opening["ordinal"]
                    && record["target"]["slot"] == operation.slot
                    && record["target"]["scope"] == serde_json::to_value(&operation.scope).unwrap()
                    && record["target"]["logicalPath"] == "memory/compaction.ts"
                    && record["target"]["nodeId"]
                        .as_str()
                        .is_some_and(|node| !node.is_empty())
                    && record["target"]["namespaceKey"]
                        .as_str()
                        .is_some_and(|key| key.starts_with("memns1_"))
                    && record["target"]["scopeKey"]
                        .as_str()
                        .is_some_and(|key| key.starts_with("memscope1_"))
                    && record["target"]["principal"] == opening["descriptor"]["principal"]
                    && record["target"]["principal"]["principalId"].as_str()
                        == operation.principal.as_deref()
            }),
            "callback uses its actual bound logical path and locked scope"
        );
    }
    records
}

fn assert_latest_memory(state: &DurableSessionState, latest: usize) {
    let projected = adam_context::memory_state::project_memory_history_from_session_state(
        &state.session().history,
        state.session_state(),
    )
    .unwrap();
    let text = serde_json::to_string(&projected).unwrap();
    assert!(text.contains(&format!("MEMORY-COMPACTION-{latest}")));
    if latest > 1 {
        assert!(
            !text.contains(&format!("MEMORY-COMPACTION-{}\"", latest - 1)),
            "new keyed recall replaces the earlier visible record"
        );
    }
}

async fn manual(model: &Model, scenario: Scenario) {
    let directory = directory(scenario);
    let path = directory.path().join("session.sqlite");
    let host = Host::open(&path).await;
    let id = host.start(scenario).await;
    let before = host.checkpoint(&id, false).await;
    let before_usage = usage(&before);
    let ordinary_receipts = host.receipts(&id).await;
    assert_eq!(ordinary_receipts.len(), 1);
    let ordinary_receipt = &ordinary_receipts[0];
    assert_eq!(ordinary_receipt["version"], 2);
    assert_eq!(ordinary_receipt["run_id"], id);
    assert_eq!(ordinary_receipt["session_id"], id);
    let ordinary_step = host
        .database
        .get_step(&id, ordinary_receipt["step_id"].as_str().unwrap())
        .await
        .unwrap();
    assert_eq!(ordinary_step.status, StepStatus::Completed);
    assert_eq!(ordinary_step.step_name, "turnStep");
    assert_eq!(ordinary_receipt["attempt"], ordinary_step.attempt);
    assert_eq!(ordinary_receipt["observations"][0]["input_tokens"], 7);
    assert_eq!(ordinary_receipt["observations"][0]["output_tokens"], 2);
    assert_eq!(ordinary_receipt["observations"][0]["cost_usd"], 0.125);
    assert_eq!(ordinary_receipt["models"][0]["outcome"], "completed");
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
        assert_eq!(host.receipts(&id).await, ordinary_receipts);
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
        let memory = model.memory(&id);
        let requested: Vec<_> = memory
            .iter()
            .filter(|operation| operation.phase == "requested")
            .collect();
        let completed: Vec<_> = memory
            .iter()
            .filter(|operation| operation.phase == "completed")
            .collect();
        assert_eq!((requested.len(), completed.len()), (2, 2));
        assert_eq!(requested[0].turn, requested[1].turn);
        assert_eq!(requested[0].sequence, requested[1].sequence);
        assert_eq!(requested[0].scope, requested[1].scope);
        assert_ne!(
            requested[0].id, requested[1].id,
            "new maintenance at unchanged public coordinates is not replay"
        );
        assert_ne!(completed[0].id, completed[1].id);
        assert_latest_memory(&second, 2);
        assert_memory_bindings(&host, model, &id, 2).await;
        assert_eq!(
            host.receipts(&id).await,
            ordinary_receipts,
            "successful maintenance adds no receipt to the original ordinary-body handoff"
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
    if !matches!(scenario, Scenario::Blank | Scenario::HookError) {
        assert_eq!(compacted_receipts, ordinary_receipts);
    }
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
    let memory_before = model.memory(&id);
    let openings_before = host.openings(&id).await;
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
    assert_eq!(
        model.memory(&id),
        memory_before,
        "cold committed replay adds no memory callback"
    );
    assert_eq!(host.openings(&id).await, openings_before);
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
    let ordinary_receipts = host.receipts(&id).await;
    assert_eq!(ordinary_receipts.len(), 1);
    assert_eq!(ordinary_receipts[0]["version"], 2);
    assert_eq!(ordinary_receipts[0]["models"][0]["outcome"], "completed");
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
    let all_records = host.receipts(&id).await;
    assert!(
        all_records.starts_with(&ordinary_receipts),
        "maintenance cannot change the original ordinary-body receipt"
    );
    let records = &all_records[ordinary_receipts.len()..];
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
    if !unknown {
        let memory = model.memory(&id);
        let requested: Vec<_> = memory
            .iter()
            .filter(|operation| operation.phase == "requested")
            .collect();
        let completed: Vec<_> = memory
            .iter()
            .filter(|operation| operation.phase == "completed")
            .collect();
        assert_eq!(
            (requested.len(), completed.len()),
            (2, 1),
            "physical completed publication fails before the first recall callback"
        );
        assert_eq!(
            requested[0].id, requested[1].id,
            "physical retry retains accepted capture key"
        );
        let openings = assert_memory_bindings(&host, model, &id, 1).await;
        let opening = openings
            .iter()
            .find(|record| record["kind"] == "opening")
            .unwrap();
        let step = host
            .database
            .get_step(&id, opening["step_id"].as_str().unwrap())
            .await
            .unwrap();
        assert_eq!(step.attempt, 2);
    }
    let memory_before = model.memory(&id);
    let openings_before = host.openings(&id).await;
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
    assert_eq!(model.memory(&id), memory_before);
    assert_eq!(host.openings(&id).await, openings_before);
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

// The ordinary failed-attempt handoff is v2; v3 above is only a paid manual-summary record.
async fn approved_window_retry(model: &Model) {
    use adam_harness::pending_input_batches::get_pending_input_batches;
    use adam_session::session::turn_step_types::TurnStepJournalInput;
    let directory = directory(Scenario::ApprovedRetry);
    let path = directory.path().join("session.sqlite");
    let host = Host::open(&path).await;
    let id = host.start(Scenario::ApprovedRetry).await;
    assert_eq!(model.observation(&id).ordinary, 1);
    host.send(&id, "Queued work must wait for the actual budget owner")
        .await;
    let parked = host.checkpoint(&id, false).await;
    let before = usage(&parked);
    assert_eq!(before.session.input_tokens, 10);
    assert!(before.usage_window.is_none());
    let pending = get_pending_input_batches(parked.session_state());
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].requester.as_ref().unwrap().principal_id, "alice");
    let request = pending[0].requests[0].request_id.clone();
    let held_origin = pending[0].event.clone().unwrap();
    assert_eq!(parked.emission_state.turn_id, held_origin.turn_id);
    assert_eq!(parked.emission_state.sequence, held_origin.sequence);
    assert_eq!(parked.emission_state.step_index, held_origin.step_index);
    let held_event_cut = host
        .events(&id)
        .await
        .iter()
        .position(|event| {
            event["type"] == "input.requested"
                && event["data"]["requests"]
                    .as_array()
                    .is_some_and(|requests| {
                        requests.iter().any(|entry| entry["requestId"] == request)
                    })
        })
        .unwrap();
    assert_no_turn_terminal(&host.events(&id).await[held_event_cut..]);
    assert_eq!(
        model.observation(&id).ordinary,
        1,
        "the exhausted window parks before another model"
    );
    host.close().await;

    // A fresh pool reconstructs the actual compiled callback and retains the same owned prompt.
    let host = Host::open(&path).await;
    host.drive(&id).await;
    assert_eq!(model.observation(&id).ordinary, 1);
    let cold = host.checkpoint(&id, false).await;
    assert_eq!(
        get_pending_input_batches(cold.session_state())[0].requests[0].request_id,
        request
    );
    host.answer(&id, &request, "alice").await;
    host.fault_ordinary_completed();
    host.drive(&id).await;
    assert!(
        host.store
            .log()
            .iter()
            .any(|entry| entry.faulted && entry.token.as_deref() == Some("default")),
        "the paid ordinary completion physically reached the injected refusal"
    );
    assert_eq!(
        model.observation(&id).ordinary,
        2,
        "retry must not forgive failed paid usage and admit model call three"
    );
    let after = host.checkpoint(&id, false).await;
    let total = usage(&after);
    assert_eq!(total.session.input_tokens, 20);
    let approved = total
        .usage_window
        .as_ref()
        .expect("one actual approved window");
    assert_eq!(approved.start.input_tokens, 10);
    assert_eq!(approved.index, 1);
    assert_eq!(total.session.input_tokens - approved.start.input_tokens, 10);
    let next = get_pending_input_batches(after.session_state());
    assert_eq!(next.len(), 1);
    assert_ne!(next[0].requests[0].request_id, request);
    assert_eq!(next[0].requester.as_ref().unwrap().principal_id, "alice");
    assert_eq!(next[0].event.as_ref().unwrap().turn_id, held_origin.turn_id);
    assert_eq!(
        next[0].event.as_ref().unwrap().sequence,
        held_origin.sequence
    );
    assert_eq!(after.emission_state.turn_id, held_origin.turn_id);
    assert_no_turn_terminal(&host.events(&id).await[held_event_cut..]);
    assert!(
        !serde_json::to_string(&after.session().history)
            .unwrap()
            .contains("ACTUAL-REPLY-2"),
        "failed paid history is not adopted with its usage"
    );

    let records = host.receipts(&id).await;
    let continuation_steps: Vec<_> = host
        .database
        .list_steps(&id)
        .await
        .unwrap()
        .into_iter()
        .filter(|step| step.run_id == id && step.step_name == "turnStep")
        .filter_map(|step| {
            let journal: TurnStepJournalInput = serde_json::from_value(step.input.clone()).unwrap();
            let delivery = journal.input.and_then(|input| input.delivery)?;
            let alice = delivery
                .auth
                .flatten()
                .is_some_and(|auth| auth.principal_id == "alice");
            let continues = delivery.payloads.iter().any(|payload| {
                payload.input_responses.as_ref().is_some_and(|responses| {
                    responses.iter().any(|response| {
                        response.request_id == request
                            && response.option_id.as_deref() == Some("continue")
                    })
                })
            });
            (alice && continues).then_some(step.step_id)
        })
        .collect();
    assert_eq!(continuation_steps.len(), 1);
    let paid: Vec<_> = records
        .iter()
        .filter(|record| {
            record["step_id"].as_str() == Some(continuation_steps[0].as_str())
                && record["attempt"] == 1
        })
        .collect();
    assert_eq!(paid.len(), 1);
    let record = paid[0];
    assert_eq!(record["version"], 2);
    assert_eq!(record["run_id"], id);
    assert_eq!(record["session_id"], id);
    assert_eq!(record["attempt"], 1);
    assert_eq!(record["input_sha256"].as_str().unwrap().len(), 64);
    let step_id = record["step_id"].as_str().unwrap();
    let step = host.database.get_step(&id, step_id).await.unwrap();
    assert_eq!(step.step_name, "turnStep");
    assert_eq!(step.status, StepStatus::Completed);
    assert_eq!(step.attempt, 2);
    // The receipt belongs to these exact native original input bytes, not a caller supplied
    // amount or a successful result synthesized for the retry.
    fn canonical(value: &Value) -> Value {
        match value {
            Value::Object(map) => {
                let sorted: std::collections::BTreeMap<_, _> = map
                    .iter()
                    .map(|(key, value)| (key.clone(), canonical(value)))
                    .collect();
                Value::Object(sorted.into_iter().collect())
            }
            Value::Array(values) => Value::Array(values.iter().map(canonical).collect()),
            other => other.clone(),
        }
    }
    use sha2::Digest;
    let digest = format!(
        "{:x}",
        sha2::Sha256::digest(serde_json::to_vec(&canonical(&step.input)).unwrap())
    );
    assert_eq!(record["input_sha256"], digest);
    let journal: TurnStepJournalInput = serde_json::from_value(step.input.clone()).unwrap();
    let original = usage(&journal.session_state);
    assert_eq!(original.session.input_tokens, 10);
    assert!(
        original.usage_window.is_none(),
        "native retry input retains its original pre-approval baseline/index"
    );
    let delivery = journal.input.unwrap().delivery.unwrap();
    assert_eq!(delivery.auth.flatten().unwrap().principal_id, "alice");
    assert!(
        delivery
            .payloads
            .iter()
            .any(
                |payload| payload.input_responses.as_ref().is_some_and(|responses| {
                    responses.iter().any(|response| {
                        response.request_id == request
                            && response.option_id.as_deref() == Some("continue")
                    })
                })
            )
    );
    let observation = &record["observations"].as_array().unwrap()[0];
    assert_eq!(observation["input_tokens"], 10);
    assert_eq!(observation["output_tokens"], 0);
    assert_eq!(observation["cost_usd"], 0.125);
    assert!(
        observation["turn_id"]
            .as_str()
            .is_some_and(|value| !value.is_empty())
    );
    assert!(observation.get("session_only").is_none());
    assert_eq!(observation["turn_id"], held_origin.turn_id);
    assert_eq!(observation["step_index"], held_origin.step_index);
    let checkpoint = step.output.clone();
    let events = host.events(&id).await;
    host.close().await;

    let host = Host::open(&path).await;
    host.drive(&id).await;
    assert_eq!(model.observation(&id).ordinary, 2);
    assert_eq!(usage(&host.checkpoint(&id, false).await), total);
    assert_eq!(
        host.database.get_step(&id, step_id).await.unwrap().output,
        checkpoint
    );
    assert_eq!(host.receipts(&id).await, records);
    assert_eq!(host.events(&id).await, events);
    host.close().await;
    directory.close().unwrap();
}

const HELD_WORK: &str = "Held budget work keeps its original turn";
const HELD_QUEUED: &str = "Queued budget work must run once after approval";

fn user_text_count(messages: &[adam_protocol::ModelMessage], text: &str) -> usize {
    messages.iter().filter(|message| matches!(message,
        adam_protocol::ModelMessage::User { content: adam_protocol::UserMessageContent::Text(value), .. }
            if value == text
    )).count()
}

fn budget_request(
    state: &DurableSessionState,
) -> adam_harness::pending_input_batches::PendingInputBatch {
    let mut batches =
        adam_harness::pending_input_batches::get_pending_input_batches(state.session_state())
            .into_iter()
            .filter(|batch| {
                batch
                    .requests
                    .iter()
                    .any(|request| request.kind == adam_protocol::InputRequestKind::SessionLimit)
            });
    let batch = batches.next().expect("a real pending Session usage prompt");
    assert!(batches.next().is_none());
    assert_eq!(batch.requester.as_ref().unwrap().principal_id, "alice");
    batch
}

fn assert_no_turn_terminal(events: &[Value]) {
    for name in ["turn.completed", "turn.cancelled", "result.completed"] {
        assert_eq!(
            event_count(events, name),
            0,
            "budget wait must not emit {name}"
        );
    }
}

fn resolutions<'a>(
    events: &'a [Value],
    request: &'a str,
) -> impl Iterator<Item = (&'a Value, &'a Value)> {
    events
        .iter()
        .filter(|event| event["type"] == "input.resolved")
        .flat_map(move |event| {
            event["data"]["resolutions"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(move |resolution| resolution["requestId"] == request)
                .map(move |resolution| (event, resolution))
        })
}

// Keep the new journey's concrete state machine out of the enclosing matrix stack.
fn held_budget_continue(model: &Model, scenario: Scenario) -> adam_definitions::BoxFuture<'_, ()> {
    Box::pin(async move {
        let directory = directory(scenario);
        let path = directory.path().join("session.sqlite");
        let host = Host::open(&path).await;
        let id = Box::pin(host.start(scenario)).await;
        let before = host.events(&id).await.len();
        host.send(&id, HELD_WORK).await;
        let held = host.checkpoint(&id, false).await;
        let batch = budget_request(&held);
        let original = batch.event.clone().unwrap();
        let request = batch.requests[0].request_id.clone();
        assert!(!original.turn_id.is_empty());
        assert_eq!(held.emission_state.turn_id, original.turn_id);
        assert_eq!(held.emission_state.sequence, original.sequence);
        assert_eq!(held.emission_state.step_index, original.step_index);
        assert_eq!(model.observation(&id).ordinary, 1);
        assert_eq!(model.observation(&id).effects, 0);
        assert_no_turn_terminal(&host.events(&id).await[before..]);

        let queued_at = host.events(&id).await.len();
        host.send(&id, HELD_QUEUED).await;
        let queued = host.checkpoint(&id, false).await;
        assert_eq!(budget_request(&queued).requests[0].request_id, request);
        assert_eq!(queued.emission_state, held.emission_state);
        let queued_events = host.events(&id).await;
        assert_no_turn_terminal(&queued_events[queued_at..]);
        assert_eq!(event_count(&queued_events[queued_at..], "turn.started"), 0);
        assert_eq!(event_count(&queued_events[queued_at..], "step.started"), 0);
        assert_eq!(model.observation(&id).ordinary, 1);
        assert_eq!(model.observation(&id).effects, 0);
        host.close().await;

        let host = Host::open(&path).await;
        host.drive(&id).await;
        assert_eq!(host.events(&id).await, queued_events);
        assert_eq!(
            host.checkpoint(&id, false).await.emission_state,
            original_emission(&held)
        );
        // A public request ID never lends Alice's budget authority to Bob or an explicit anonymous caller.
        for principal in [Some("bob"), None] {
            host.answer_as(&id, &request, principal).await;
            host.drive(&id).await;
            let refused = host.checkpoint(&id, false).await;
            assert_eq!(budget_request(&refused).requests[0].request_id, request);
            assert!(usage(&refused).usage_window.is_none());
            assert_eq!(model.observation(&id).ordinary, 1);
            assert_eq!(model.observation(&id).effects, 0);
            assert_no_turn_terminal(&host.events(&id).await[before..]);
        }
        if scenario == Scenario::HeldTyped {
            host.send(&id, "continue").await;
        } else {
            host.answer(&id, &request, "alice").await;
            host.drive(&id).await;
        }
        let after = host.checkpoint(&id, false).await;
        let events = host.events(&id).await;
        let observation = model.observation(&id);
        assert_eq!(
            (
                observation.ordinary,
                observation.effects,
                observation.summaries
            ),
            (3, 1, 0)
        );
        assert_eq!(
            event_count(&events[before..], "turn.started"),
            1,
            "Continue retains the original public turn"
        );
        assert_eq!(event_count(&events[before..], "turn.completed"), 1);
        assert_eq!(event_count(&events[before..], "turn.cancelled"), 0);
        let answers: Vec<_> = resolutions(&events, &request)
            .filter(|(_, resolution)| resolution["outcome"] == "answered")
            .collect();
        assert_eq!(answers.len(), 1);
        assert_eq!(answers[0].0["data"]["turnId"], original.turn_id);
        assert_eq!(answers[0].1["response"]["optionId"], "continue");
        for started in events[before..]
            .iter()
            .filter(|event| event["type"] == "step.started")
        {
            assert_eq!(started["data"]["turnId"], original.turn_id);
        }
        assert!(
            events[before..]
                .iter()
                .any(|event| event["type"] == "step.started"
                    && event["data"]["stepIndex"] == original.step_index)
        );
        let calls = events
            .iter()
            .filter(|event| event["type"] == "actions.requested")
            .flat_map(|event| event["data"]["actions"].as_array().into_iter().flatten())
            .filter(|action| action["callId"] == "held-budget-effect")
            .count();
        assert_eq!(calls, 1, "the actual inline call is introduced once");
        assert_eq!(user_text_count(&after.session().history, HELD_WORK), 1);
        assert_eq!(user_text_count(&after.session().history, HELD_QUEUED), 1);
        assert_eq!(user_text_count(&after.session().history, "continue"), 0);
        for prompt in &observation.prompts[1..] {
            assert_eq!(user_text_count(prompt, HELD_WORK), 1);
            assert_eq!(user_text_count(prompt, HELD_QUEUED), 1);
            assert_eq!(user_text_count(prompt, "continue"), 0);
        }
        let total = usage(&after);
        assert_eq!(total.session.input_tokens, 12);
        assert_eq!(total.usage_window.as_ref().unwrap().start.input_tokens, 10);
        assert_eq!(total.usage_window.as_ref().unwrap().index, 1);
        host.answer(&id, &request, "alice").await;
        host.drive(&id).await;
        assert_eq!(model.observation(&id).ordinary, 3);
        assert_eq!(model.observation(&id).effects, 1);
        assert_eq!(usage(&host.checkpoint(&id, false).await), total);
        let events = host.events(&id).await;
        host.close().await;
        let host = Host::open(&path).await;
        host.drive(&id).await;
        assert_eq!(host.events(&id).await, events);
        assert_eq!(usage(&host.checkpoint(&id, false).await), total);
        assert_eq!(
            (
                model.observation(&id).ordinary,
                model.observation(&id).effects
            ),
            (3, 1)
        );
        host.close().await;
        directory.close().unwrap();
    })
}

fn original_emission(
    state: &DurableSessionState,
) -> adam_harness::emission_state::HarnessEmissionState {
    state.emission_state.clone()
}

// Keep the new journey's concrete state machine out of the enclosing matrix stack.
fn held_budget_cancel(model: &Model, scenario: Scenario) -> adam_definitions::BoxFuture<'_, ()> {
    Box::pin(async move {
        let background = scenario == Scenario::HeldBackgroundCancel;
        let fault = scenario == Scenario::HeldCancelFault;
        let directory = directory(scenario);
        let path = directory.path().join("session.sqlite");
        let host = Host::open(&path).await;
        let id = Box::pin(host.start(scenario)).await;
        if !background {
            host.send(&id, HELD_WORK).await;
        }
        let held = host.checkpoint(&id, false).await;
        let batch = budget_request(&held);
        let original = batch.event.unwrap();
        let request = batch.requests[0].request_id.clone();
        if background {
            host.assert_working_background_task(&held).await;
        }
        host.send(&id, HELD_QUEUED).await;
        host.cancel(&id, "a-different-turn", background).await;
        assert_eq!(
            budget_request(&host.checkpoint(&id, false).await).requests[0].request_id,
            request,
            "a stale explicit turn selector cannot withdraw the held prompt"
        );
        if background {
            host.cancel_unknown_task(&id).await;
            let checkpoint = host.checkpoint(&id, false).await;
            assert_eq!(
                budget_request(&checkpoint).requests[0].request_id,
                request,
                "task-targeted cancellation must not become whole-turn budget cancellation"
            );
            host.assert_working_background_task(&checkpoint).await;
        }
        let before = host.events(&id).await.len();
        assert_eq!(
            usage(&host.checkpoint(&id, false).await)
                .session
                .input_tokens,
            10
        );
        assert_eq!(model.observation(&id).ordinary, 1);
        assert_eq!(model.observation(&id).effects, 0);
        if fault {
            host.fault_budget_withdrawal(&request);
        }
        host.cancel(&id, &original.turn_id, background).await;
        let events = host.events(&id).await;
        if fault {
            assert!(
                host.store
                    .log()
                    .iter()
                    .any(|entry| entry.faulted && entry.token.as_deref() == Some("default"))
            );
            assert_eq!(host.status(&id).await, RunStatus::Failed);
            assert_eq!(resolutions(&events[before..], &request).count(), 0);
            assert_eq!(event_count(&events[before..], "turn.cancelled"), 0);
            assert_eq!(
                budget_request(&host.checkpoint(&id, false).await).requests[0].request_id,
                request
            );
            assert!(
                !host
                    .database
                    .list_steps(&id)
                    .await
                    .unwrap()
                    .iter()
                    .any(|step| step.step_name == "settleCancelledTurn"
                        && step.status == StepStatus::Completed)
            );
        } else {
            let withdrawn: Vec<_> = resolutions(&events[before..], &request).collect();
            assert_eq!(withdrawn.len(), 1);
            assert_eq!(withdrawn[0].1["outcome"], "ignored");
            assert!(withdrawn[0].1["response"].is_null());
            assert_eq!(withdrawn[0].0["data"]["turnId"], original.turn_id);
            let resolved = events[before..]
                .iter()
                .position(|event| event["type"] == "input.resolved")
                .unwrap();
            let cancelled = events[before..]
                .iter()
                .position(|event| event["type"] == "turn.cancelled")
                .unwrap();
            assert!(resolved < cancelled);
            assert_eq!(event_count(&events[before..], "turn.cancelled"), 1);
            assert_eq!(
                events[before + cancelled]["data"]["turnId"],
                original.turn_id
            );
            let checkpoint = host.cancelled_checkpoint(&id).await;
            assert!(
                adam_harness::pending_input_batches::get_pending_input_batches(
                    checkpoint.session_state()
                )
                .iter()
                .flat_map(|batch| &batch.requests)
                .all(|entry| entry.request_id != request)
            );
            assert!(
                adam_harness::pending_input_batches::get_deferred_step_input(
                    &adam_harness::types::HarnessSession {
                        session_id: checkpoint.session_id.clone(),
                        state: checkpoint.session().state.clone(),
                        ..Default::default()
                    }
                )
                .is_none(),
                "cancelled held text must not survive as runnable deferred work"
            );
            assert!(checkpoint.emission_state.turn_id.is_empty());
            assert_eq!(usage(&checkpoint).session.input_tokens, 10);
            assert!(
                usage(&checkpoint).usage_window.is_none(),
                "cancellation grants no budget window"
            );
            host.answer(&id, &request, "alice").await;
            host.drive(&id).await;
            assert_eq!(
                event_count(&host.events(&id).await[before..], "input.requested"),
                0
            );
        }
        assert_eq!(
            (
                model.observation(&id).ordinary,
                model.observation(&id).effects
            ),
            (1, 0)
        );
        let events = host.events(&id).await;
        let status = host.status(&id).await;
        host.close().await;
        let host = Host::open(&path).await;
        if background {
            host.drive_all().await;
        } else {
            host.drive(&id).await;
        }
        assert_eq!(host.events(&id).await, events);
        assert_eq!(host.status(&id).await, status);
        assert_eq!(
            (
                model.observation(&id).ordinary,
                model.observation(&id).effects
            ),
            (1, 0)
        );
        host.close().await;
        directory.close().unwrap();
    })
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
    approved_window_retry(&model).await;
    host::memory_automatic(&model).await;
    host::memory_retry_after_recall(&model).await;
    for scenario in [
        Scenario::OpeningBefore,
        Scenario::OpeningAfter,
        Scenario::OpeningUnknown,
    ] {
        host::opening_ack(&model, scenario).await;
    }
    held_budget_continue(&model, Scenario::HeldTyped).await;
    held_budget_continue(&model, Scenario::HeldStructured).await;
    for scenario in [
        Scenario::HeldCancel,
        Scenario::HeldCancelFault,
        Scenario::HeldBackgroundCancel,
    ] {
        held_budget_cancel(&model, scenario).await;
    }
}
