//! Actual SessionRuntime -> SQLite turnStep retry -> native instrumentation model settlement.
//!
//! One outer test owns the process-global bundle/model/instrumentation installations and runs
//! scenarios sequentially. These are in-process engine/store reopens, not new OS processes.

#[path = "model_abandoned_retry/bundle.rs"]
mod bundle;
mod model_abandoned_retry {
    pub mod host;
    pub mod model;
    pub mod provider_failure;
}

use std::sync::atomic::Ordering;
use std::time::Duration;

use adam_harness::turn_tag_state::get_turn_usage_state;
use adam_instrumentation::lifecycle::InstrumentationEvent;
use adam_session::durable_session_store::read_durable_session;
use adam_session::session::turn_step_types::DurableStepResult;
use adam_workflow::{EventData, SqliteStore, Step, StepStatus, WorldStore};
use model_abandoned_retry::host::{self, Capture, Case};
use serde_json::Value;

fn event_type(event: &Value) -> &str {
    event["type"].as_str().expect("actual Session event type")
}

fn target_index(events: &[Value], target: &str) -> usize {
    events
        .iter()
        .position(|event| event_type(event) == target)
        .unwrap_or_else(|| panic!("the successful native baseline did not produce {target}"))
}

fn model_terminals(events: &[InstrumentationEvent]) -> Vec<(&str, &str)> {
    events
        .iter()
        .filter_map(|event| match event {
            InstrumentationEvent::ModelCallAbandoned(data) => {
                Some(("abandoned", data.idempotency_key.as_str()))
            }
            InstrumentationEvent::ModelCallCompleted(data) => {
                Some(("completed", data.idempotency_key.as_str()))
            }
            InstrumentationEvent::ModelCallFailed(data) => {
                Some(("failed", data.idempotency_key.as_str()))
            }
            _ => None,
        })
        .collect()
}

async fn turn_step(case: &Case) -> Step {
    let mut steps: Vec<_> = case
        .database
        .list_steps(&case.session_id)
        .await
        .unwrap()
        .into_iter()
        .filter(|step| step.step_name == "turnStep")
        .collect();
    assert_eq!(
        steps.len(),
        1,
        "one actual durable turnStep, retried in place"
    );
    let step = steps.remove(0);
    assert_eq!(step.status, StepStatus::Completed, "{:?}", step.error);
    step
}

async fn assert_real_retry(case: &Case) -> Step {
    assert_eq!(
        case.chaos.failures(),
        1,
        "one actual public physical append failed"
    );
    let step = turn_step(case).await;
    assert_eq!(step.attempt, 2);
    let events = adam_workflow::load_all_events(case.database.as_ref(), &case.session_id)
        .await
        .unwrap();
    let starts: Vec<_> = events
        .iter()
        .filter_map(|event| match &event.data {
            EventData::StepStarted {
                step_name, attempt, ..
            } if step_name.as_deref() == Some("turnStep") => *attempt,
            _ => None,
        })
        .collect();
    assert_eq!(starts, [1, 2]);
    assert_eq!(
        events
            .iter()
            .filter(|event| {
                event.correlation_id.as_deref() == Some(step.step_id.as_str())
                    && matches!(event.data, EventData::StepRetrying { .. })
            })
            .count(),
        1
    );
    step
}

fn assert_keys_and_settlements(case: &Case, step: &Step, cut: bool) {
    let events = case.events.lock();
    let starts: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            InstrumentationEvent::ModelCallStarted(data) => Some(data),
            _ => None,
        })
        .collect();
    assert_eq!(
        starts.len(),
        if cut { 2 } else { 1 },
        "native model start keys={:?}; terminals={:?}",
        starts
            .iter()
            .map(|event| (&event.scope.attempt_id, &event.idempotency_key))
            .collect::<Vec<_>>(),
        model_terminals(&events),
    );
    for (index, started) in starts.iter().enumerate() {
        let durable_attempt = if cut { index as u32 + 1 } else { 2 };
        let expected = adam_harness::usage_handoff::model_attempt_id(
            &case.session_id,
            &step.step_id,
            durable_attempt,
            &started.scope.turn_id,
            u64::from(started.scope.step_index),
            started.scope.attempt_index,
        );
        assert_eq!(started.scope.attempt_id, expected);
        assert_eq!(
            started.idempotency_key,
            format!("model:{expected}:{}", started.scope.step_index)
        );
    }
    let expected = if cut {
        vec![
            ("abandoned", starts[0].idempotency_key.as_str()),
            ("completed", starts[1].idempotency_key.as_str()),
        ]
    } else {
        vec![("completed", starts[0].idempotency_key.as_str())]
    };
    assert_eq!(model_terminals(&events), expected);
    if cut {
        assert_ne!(starts[0].scope.attempt_id, starts[1].scope.attempt_id);
        let abandoned = events
            .iter()
            .position(|event| matches!(event, InstrumentationEvent::ModelCallAbandoned(_)))
            .unwrap();
        let failed_step = events
            .iter()
            .position(|event| matches!(event, InstrumentationEvent::StepAttemptFailed(_)))
            .unwrap();
        assert!(
            abandoned < failed_step,
            "model ends before enclosing step failure drains spans"
        );
    }
}

fn assert_completed_body_receipt(case: &Case, step: &Step, receipt: &Value) {
    assert_eq!(receipt["version"], 2);
    assert_eq!(receipt["run_id"], case.session_id);
    assert_eq!(receipt["session_id"], case.session_id);
    assert_eq!(receipt["step_id"], step.step_id);
    assert_eq!(receipt["attempt"], step.attempt);
    let models = receipt["models"].as_array().unwrap();
    assert_eq!(models.len(), 1);
    assert_eq!(models[0]["outcome"], "completed");
    let fact: adam_harness::usage_handoff::ModelAttemptFact =
        serde_json::from_value(models[0].clone()).unwrap();
    assert_eq!(
        fact.attempt_id,
        adam_harness::usage_handoff::model_attempt_id(
            &case.session_id,
            &step.step_id,
            step.attempt,
            &fact.turn_id,
            fact.step_index,
            fact.attempt_index
        )
    );
    let result: DurableStepResult = serde_json::from_value(step.output.clone().unwrap()).unwrap();
    let session = read_durable_session(&result.fields.session_state).unwrap();
    let usage = get_turn_usage_state(session.state.as_ref()).unwrap();
    let observations = receipt["observations"].as_array().unwrap();
    assert_eq!(observations.len(), 1);
    let calls = case.model.calls.load(Ordering::SeqCst) as u64;
    assert_eq!(observations[0]["input_tokens"], calls * 10);
    assert_eq!(observations[0]["output_tokens"], calls * 2);
    assert_eq!(observations[0]["cost_usd"], calls as f64 / 8.0);
    let paid = calls * (calls + 1) / 2;
    assert_eq!(usage.session.input_tokens, paid * 10);
    assert_eq!(usage.session.output_tokens, paid * 2);
    assert_eq!(usage.session.cost_usd, paid as f64 / 8.0);
}

async fn assert_private_facts(case: &Case, step: &Step, started: bool) {
    let records = host::failed_receipts(case).await;
    assert_eq!(records.len(), 2);
    assert_eq!(records[1]["input_sha256"], records[0]["input_sha256"]);
    assert_completed_body_receipt(case, step, &records[1]);
    assert_eq!(records[0]["version"], 2);
    assert_eq!(records[0]["run_id"], case.session_id);
    assert_eq!(records[0]["step_id"], step.step_id);
    assert_eq!(records[0]["attempt"], 1);
    let models = records[0]["models"].as_array().unwrap();
    assert_eq!(models.len(), usize::from(started));
    if started {
        assert_eq!(models[0]["outcome"], "abandoned");
        let fact: adam_harness::usage_handoff::ModelAttemptFact =
            serde_json::from_value(models[0].clone()).unwrap();
        assert_eq!(
            fact.attempt_id,
            adam_harness::usage_handoff::model_attempt_id(
                &case.session_id,
                &step.step_id,
                1,
                &fact.turn_id,
                fact.step_index,
                fact.attempt_index,
            )
        );
    }
}

async fn assert_reopen_does_not_repeat(case: &Case, path: &std::path::Path) {
    let calls = case.model.calls.load(Ordering::SeqCst);
    let terminals = model_terminals(&case.events.lock()).len();
    let independent = std::sync::Arc::new(SqliteStore::open(path).await.unwrap());
    let fresh = host::engine(independent.clone());
    #[expect(
        clippy::disallowed_methods,
        reason = "native test host wait, outside workflow bodies"
    )]
    tokio::time::timeout(Duration::from_secs(20), fresh.drive(&case.session_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(case.model.calls.load(Ordering::SeqCst), calls);
    assert_eq!(model_terminals(&case.events.lock()).len(), terminals);
    let public = host::chunks(&independent, &case.session_id, "default").await;
    assert_eq!(
        public
            .iter()
            .filter(|event| event_type(event) == "turn.completed")
            .count(),
        1
    );
    drop(fresh);
    independent.pool().close().await;
}

async fn paid_finish_is_not_lifecycle_completion(case: &Case, step: &Step) {
    let result: DurableStepResult = serde_json::from_value(step.output.clone().unwrap()).unwrap();
    let session = read_durable_session(&result.fields.session_state).unwrap();
    let usage = get_turn_usage_state(session.state.as_ref()).unwrap();
    assert_eq!(usage.session.input_tokens, 30);
    assert_eq!(usage.session.output_tokens, 6);
    assert_eq!(usage.session.cost_usd, 0.375);
    let receipts = host::failed_receipts(case).await;
    assert_eq!(receipts[0]["models"][0]["outcome"], "abandoned");
    assert_eq!(receipts[0]["observations"][0]["input_tokens"], 10);
    assert_eq!(receipts[0]["observations"][0]["output_tokens"], 2);
    assert_eq!(receipts[0]["observations"][0]["cost_usd"], 0.125);
}

async fn repeated_cuts_settle_every_started_key(dir: &std::path::Path) {
    for failures in [2, adam_workflow::DEFAULT_STEP_MAX_RETRIES as usize + 1] {
        eprintln!("MODEL_REPEATED_CUTS count={failures}");
        let path = dir.join(format!("repeated-{failures}.sqlite"));
        let case = host::run_repeated(&path, failures).await;
        let exhausted = failures > adam_workflow::DEFAULT_STEP_MAX_RETRIES as usize;
        let steps = case.database.list_steps(&case.session_id).await.unwrap();
        let step = steps
            .iter()
            .find(|step| step.step_name == "turnStep")
            .unwrap();
        assert_eq!(
            step.status,
            if exhausted {
                StepStatus::Failed
            } else {
                StepStatus::Completed
            }
        );
        assert_eq!(step.attempt as usize, failures + usize::from(!exhausted));
        assert_eq!(case.chaos.failures(), failures);
        assert_eq!(
            case.model.calls.load(Ordering::SeqCst),
            step.attempt as usize
        );
        {
            let events = case.events.lock();
            let keys: Vec<_> = events
                .iter()
                .filter_map(|event| match event {
                    InstrumentationEvent::ModelCallStarted(data) => {
                        Some(data.idempotency_key.as_str())
                    }
                    _ => None,
                })
                .collect();
            assert_eq!(keys.len(), step.attempt as usize);
            assert_eq!(
                keys.iter().collect::<std::collections::BTreeSet<_>>().len(),
                keys.len()
            );
            let expected: Vec<_> = keys
                .iter()
                .enumerate()
                .map(|(index, key)| {
                    (
                        if !exhausted && index == failures {
                            "completed"
                        } else {
                            "abandoned"
                        },
                        *key,
                    )
                })
                .collect();
            assert_eq!(
                model_terminals(&events),
                expected,
                "each cut native key settles exactly once, even without a successor"
            );
        }
        let receipts = host::failed_receipts(&case).await;
        assert_eq!(receipts.len(), failures + usize::from(!exhausted));
        for (index, receipt) in receipts[..failures].iter().enumerate() {
            assert_eq!(receipt["attempt"], index as u32 + 1);
            assert_eq!(receipt["models"][0]["outcome"], "abandoned");
        }
        if !exhausted {
            assert_eq!(
                receipts[failures]["input_sha256"],
                receipts[0]["input_sha256"]
            );
            assert_completed_body_receipt(&case, step, &receipts[failures]);
            assert_reopen_does_not_repeat(&case, &path).await;
        }
        drop(case.runtime);
        drop(case.engine);
        case.database.pool().close().await;
    }
}

#[tokio::test]
async fn actual_native_writer_retry_settles_cut_models_and_preserves_paid_receipts() {
    bundle::install_bundle().await;
    // Retain a failed native journal until the quiescent process can preserve it; successful
    // runs retire only this fresh fixture-owned directory after every pool is closed.
    let dir = tempfile::tempdir().unwrap().keep();
    eprintln!("MODEL_NATIVE_SQLITE_DIR={}", dir.display());
    let baseline_path = dir.join("baseline.sqlite");
    let baseline = host::run(&baseline_path, None, Capture::Registered).await;
    let public = host::chunks(&baseline.database, &baseline.session_id, "default").await;
    assert_eq!(baseline.model.calls.load(Ordering::SeqCst), 1);
    // Active native sinks also issue empty owned-writer probes. Faults below select a real
    // JSON event type, never the raw probe/write ordinal. These are committed root chunks.
    assert!(!public.is_empty());
    let ids: std::collections::HashSet<_> = public
        .iter()
        .map(|event| {
            let id = event["meta"]["id"]
                .as_str()
                .expect("actual stamped root event id");
            assert!(!id.is_empty());
            assert!(
                event["meta"]["at"]
                    .as_str()
                    .is_some_and(|at| !at.is_empty())
            );
            id
        })
        .collect();
    assert_eq!(
        ids.len(),
        public.len(),
        "each committed root event has one identity"
    );
    assert_eq!(baseline.chaos.failures(), 0);
    let baseline_types: Vec<_> = public
        .iter()
        .map(|event| event_type(event).to_string())
        .collect();
    eprintln!("MODEL_BASELINE_PUBLIC_TYPES={baseline_types:?}");
    assert!(baseline_types.iter().any(|kind| kind == "turn.completed"));
    for (index, (target, mode)) in [
        ("message.appended", Capture::Registered),
        ("step.completed", Capture::Registered),
        ("step.started", Capture::Registered),
        ("step.completed", Capture::Filtered),
        ("step.completed", Capture::Unregistered),
    ]
    .into_iter()
    .enumerate()
    {
        eprintln!("MODEL_NATIVE_CASE index={index} target={target}");
        let target_index = target_index(&public, target);
        let expected_target = event_type(&public[target_index]);
        assert_eq!(expected_target, target);
        let path = dir.join(format!("case-{index}.sqlite"));
        let case = host::run(&path, Some(expected_target), mode).await;
        let actual = host::chunks(&case.database, &case.session_id, "default").await;
        let prefix: Vec<_> = actual
            .iter()
            .take(target_index)
            .map(|event| event_type(event).to_string())
            .collect();
        assert_eq!(
            prefix,
            baseline_types[..target_index],
            "fault is at exact observed {expected_target} stage"
        );
        let step = assert_real_retry(&case).await;
        let started = target != "step.started";
        assert_eq!(
            case.model.calls.load(Ordering::SeqCst),
            if started { 2 } else { 1 }
        );
        assert_private_facts(&case, &step, started).await;
        if matches!(mode, Capture::Registered) {
            assert_keys_and_settlements(&case, &step, started);
        } else {
            assert!(
                case.events.lock().is_empty(),
                "handler/policy does not grant native fact authority"
            );
        }
        if target == "step.completed" {
            paid_finish_is_not_lifecycle_completion(&case, &step).await;
        }
        assert_reopen_does_not_repeat(&case, &path).await;
        drop(case.runtime);
        drop(case.engine);
        case.database.pool().close().await;
    }
    repeated_cuts_settle_every_started_key(&dir).await;
    model_abandoned_retry::provider_failure::run_all(&dir).await;
    drop(baseline.runtime);
    drop(baseline.engine);
    baseline.database.pool().close().await;
    adam_instrumentation_runtime::reset_instrumentation_runtime();
    adam_session::reset_session_instrumentation();
    std::fs::remove_dir_all(&dir).unwrap();
}
