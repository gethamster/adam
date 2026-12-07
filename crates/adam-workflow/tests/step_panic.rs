//! A step body that panics is treated like a crashed attempt: the step runs again, and the run
//! moves on instead of staying leased with the step marked running forever.

#![allow(clippy::disallowed_methods)]

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use adam_workflow::*;
use serde_json::json;

#[tokio::test]
async fn a_panicked_step_runs_again_and_the_run_completes() {
    let attempts = Arc::new(AtomicU32::new(0));
    let registry = WorkflowRegistry::new();
    let seen = Arc::clone(&attempts);
    registry.register_fn(workflow_id("adam", "panicOnce"), move |ctx, _| {
        let seen = Arc::clone(&seen);
        Box::pin(async move {
            let out = ctx
                .step("work", json!({}), move |step, _| {
                    let seen = Arc::clone(&seen);
                    async move {
                        seen.fetch_add(1, Ordering::SeqCst);
                        if step.attempt == 1 {
                            panic!("step body panicked on its first attempt");
                        }
                        Ok(json!({ "attempt": step.attempt }))
                    }
                })
                .await?;
            Ok(out)
        })
    });
    let engine = Engine::new(
        Arc::new(MemoryStore::new()),
        registry,
        EngineConfig {
            poll_interval: Duration::from_millis(5),
            step_retry_delay: Duration::from_millis(1),
            ..Default::default()
        },
    );
    let run = engine
        .start(
            &workflow_id("adam", "panicOnce"),
            json!({}),
            StartOptions::default(),
        )
        .await
        .unwrap();
    let outcome = tokio::time::timeout(Duration::from_secs(10), engine.drive(run.run_id()))
        .await
        .expect("the run must not hang after a step panics")
        .unwrap();
    assert_eq!(outcome, ExecutionOutcome::Terminal(RunStatus::Completed));
    let output = run.return_value().await.unwrap();

    assert_eq!(output, json!({ "attempt": 2 }));
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
}
