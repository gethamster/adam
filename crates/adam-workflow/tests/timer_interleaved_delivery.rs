//! An event another writer appends while a run's timer comes due is still delivered.
//!
//! The executor appends `wait_completed` when a timer is due. A hook delivery appended by
//! another writer between the executor's last read and that append (a person answering while the
//! run waits on a timer) must come back to the executor; before the fix its next read started
//! after its own `wait_completed`, so the answer was never seen and the run waited forever.
#![allow(clippy::disallowed_methods)]

use std::sync::Arc;
use std::time::Duration;

use adam_workflow::testing::{ChaosMode, ChaosStore};
use adam_workflow::*;
use chrono::{TimeZone, Utc};
use serde_json::json;

#[tokio::test]
async fn a_hook_delivery_appended_while_a_timer_fires_is_not_lost() {
    let clock = ManualClock::new(Utc.with_ymd_and_hms(2026, 12, 4, 0, 0, 0).unwrap());
    let shared: SharedClock = Arc::new(clock.clone());
    let chaos = Arc::new(ChaosStore::new(
        Arc::new(MemoryStore::with_clock(shared.clone())),
        usize::MAX,
        ChaosMode::BeforeCommit,
    ));
    let registry = WorkflowRegistry::new();
    let name = workflow_id("adam", "answer-during-timer");
    registry.register_fn(name.clone(), |ctx, _input| {
        Box::pin(async move {
            let answer = ctx.create_hook(HookOptions {
                token: Some("answer-token".into()),
                ..Default::default()
            });
            ctx.sleep(chrono::Duration::seconds(1)).await?;
            answer.next().await
        })
    });
    let engine = Engine::with_clock(
        chaos.clone(),
        registry,
        EngineConfig {
            deployment_id: "dpl_test".into(),
            park_after: Duration::ZERO,
            ..Default::default()
        },
        shared,
    );
    let run = engine
        .start(&name, json!({}), StartOptions::default())
        .await
        .unwrap();

    // The run registers its answer hook, starts its one-second wait and parks.
    let parked = engine.execute_once(run.run_id()).await.unwrap();
    assert!(
        matches!(parked, ExecutionOutcome::Parked { wake_at: Some(_) }),
        "{parked:?}"
    );

    // The deadline passes. Just before the executor appends this run's `wait_completed`, the
    // answer arrives from another writer.
    clock.advance(chrono::Duration::seconds(2));
    let answering = engine.clone();
    chaos.arm_before_event(run.run_id(), EventType::WaitCompleted, move || {
        Box::pin(async move {
            answering
                .resume_hook("answer-token", json!({"approved": true}))
                .await
                .unwrap();
        })
    });

    let outcome = engine.execute_once(run.run_id()).await.unwrap();
    let events = load_all_events(chaos.as_ref(), run.run_id()).await.unwrap();
    let types: Vec<_> = events.iter().map(|e| e.event_type().as_str()).collect();
    let received = types.iter().position(|t| *t == "hook_received");
    let completed = types.iter().position(|t| *t == "wait_completed");
    assert!(
        received.is_some() && received < completed,
        "the answer was appended between the last read and wait_completed: {types:?}"
    );
    assert_eq!(
        outcome,
        ExecutionOutcome::Terminal(RunStatus::Completed),
        "the executor must see the answer appended before its wait_completed: {types:?}"
    );
    assert_eq!(run.return_value().await.unwrap(), json!({"approved": true}));
}
