//! Port of eve's `execution/activity-collector.test.ts` `activityCollectorWorkflow` cases against
//! a real [`adam_workflow::Engine`].
//!
//! eve mocks `createHook`/`sleep` and the two renderer-step functions directly; adam's engine has
//! no such seam over its durable hook/sleep primitives, so these cases run
//! [`adam_session::activity_collector::run_activity_collector`] as a real workflow body on an
//! in-memory engine, using [`ActivityCollectorSteps::fake`] only for the render/dispose seam (the
//! same seam the module itself defines to keep collector tests off a compiled channel bundle).
//! `expiresAt` is set a few hundred milliseconds out and driven with [`Engine::drive`], which
//! sleeps in real time until a run's timer is due, matching how `adam-workflow`'s own
//! `sleeps_durably_and_resumes_after_the_deadline` exercises `ctx.sleep`.
//!
//! Not ported: "flushes the final buffered snapshot when the activity stream closes". eve's mock
//! hook is a finite async generator whose iterator completes (`done: true`) after two yields, and
//! the workflow treats that completion as a clean shutdown distinct from expiry. adam's
//! [`HookHandle::next`] has no such "closed" outcome: a real hook is durable and only stops
//! producing payloads on disposal or run end, both of which the collector already handles (via
//! expiry and the `finally`-equivalent dispose). The eve behavior is therefore an artifact of its
//! test double, not a reachable production path.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration as StdDuration;

use adam_protocol::JsonObject;
use adam_session::activity_collector::{
    ActivityCollectorInput, ActivityCollectorSteps, activity_collector_hook_token,
    run_activity_collector,
};
use adam_workflow::{
    Engine, EngineConfig, ExecutionOutcome, MemoryStore, RunStatus, StartOptions, workflow_id,
};
use chrono::Utc;
use serde_json::json;

struct Recorder {
    render_calls: Arc<AtomicUsize>,
    dispose_calls: Arc<AtomicUsize>,
    dispose_states: Arc<parking_lot::Mutex<Vec<JsonObject>>>,
}

fn steps(recorder: &Recorder) -> ActivityCollectorSteps {
    let render_calls = recorder.render_calls.clone();
    let dispose_calls = recorder.dispose_calls.clone();
    let dispose_states = recorder.dispose_states.clone();
    ActivityCollectorSteps::fake(
        move |_renderer_states, _serialized_context, _snapshot| {
            let render_calls = render_calls.clone();
            Box::pin(async move {
                render_calls.fetch_add(1, Ordering::SeqCst);
                Ok(JsonObject::new())
            })
        },
        move |renderer_states, _serialized_context| {
            let dispose_calls = dispose_calls.clone();
            let dispose_states = dispose_states.clone();
            Box::pin(async move {
                dispose_calls.fetch_add(1, Ordering::SeqCst);
                dispose_states.lock().push(renderer_states);
                Ok(())
            })
        },
    )
}

fn engine() -> Arc<Engine> {
    Engine::new(
        Arc::new(MemoryStore::new()),
        adam_workflow::WorkflowRegistry::new(),
        EngineConfig {
            park_after: StdDuration::ZERO,
            poll_interval: StdDuration::from_millis(15),
            ..EngineConfig::for_deployment("dpl_test")
        },
    )
}

/// eve: "expires with a pending hook read (debouncing: false)".
#[tokio::test(flavor = "multi_thread")]
async fn expires_with_a_pending_hook_read_debouncing_false() {
    let engine = engine();
    let recorder = Recorder {
        render_calls: Arc::new(AtomicUsize::new(0)),
        dispose_calls: Arc::new(AtomicUsize::new(0)),
        dispose_states: Arc::new(parking_lot::Mutex::new(Vec::new())),
    };
    let collector_steps = steps(&recorder);
    engine.registry().register_fn(
        workflow_id("adam", "activity-collector-test"),
        move |ctx, input| {
            let collector_steps = collector_steps.clone();
            Box::pin(async move { run_activity_collector(ctx, input, collector_steps).await })
        },
    );

    let input = ActivityCollectorInput {
        expires_at: Utc::now() + chrono::Duration::milliseconds(200),
        serialized_context: JsonObject::new(),
        token: "activity".to_string(),
    };
    let run = engine
        .start(
            &workflow_id("adam", "activity-collector-test"),
            serde_json::to_value(&input).unwrap(),
            StartOptions::default(),
        )
        .await
        .unwrap();

    let outcome = engine.drive(run.run_id()).await.unwrap();
    assert_eq!(outcome, ExecutionOutcome::Terminal(RunStatus::Completed));
    assert_eq!(run.return_value().await.unwrap(), serde_json::Value::Null);

    assert_eq!(recorder.render_calls.load(Ordering::SeqCst), 0);
    assert_eq!(recorder.dispose_calls.load(Ordering::SeqCst), 1);
    assert_eq!(recorder.dispose_states.lock()[0], JsonObject::new());
}

/// eve: "expires with a pending hook read (debouncing: true)".
#[tokio::test(flavor = "multi_thread")]
async fn expires_with_a_pending_hook_read_debouncing_true() {
    let engine = engine();
    let recorder = Recorder {
        render_calls: Arc::new(AtomicUsize::new(0)),
        dispose_calls: Arc::new(AtomicUsize::new(0)),
        dispose_states: Arc::new(parking_lot::Mutex::new(Vec::new())),
    };
    let collector_steps = steps(&recorder);
    engine.registry().register_fn(
        workflow_id("adam", "activity-collector-test"),
        move |ctx, input| {
            let collector_steps = collector_steps.clone();
            Box::pin(async move { run_activity_collector(ctx, input, collector_steps).await })
        },
    );

    let token = "activity";
    // Wide enough that the run reliably parks on both the hook and the deadline before the
    // deadline fires, but well inside the RENDER_DEBOUNCE_MS (350ms) window so the debounce timer
    // never has a chance to win the race, matching eve's `debouncing: true` case.
    let input = ActivityCollectorInput {
        expires_at: Utc::now() + chrono::Duration::milliseconds(220),
        serialized_context: JsonObject::new(),
        token: token.to_string(),
    };
    let run = engine
        .start(
            &workflow_id("adam", "activity-collector-test"),
            serde_json::to_value(&input).unwrap(),
            StartOptions::default(),
        )
        .await
        .unwrap();

    // Park on the hook + deadline, then deliver one presentation-changing batch so the run enters
    // its debounce buffering loop before the deadline fires.
    assert!(matches!(
        engine.execute_once(run.run_id()).await.unwrap(),
        ExecutionOutcome::Parked { .. }
    ));
    engine
        .resume_hook(
            &activity_collector_hook_token(token),
            json!({
                "events": [{
                    "eventId": "start",
                    "kind": "work.started",
                    "startedAt": "1",
                    "work": {
                        "id": "root:work",
                        "kind": "root-turn",
                        "rootSessionId": "session",
                        "rootTurnId": "turn",
                    },
                }],
                "version": 1,
            }),
        )
        .await
        .unwrap();

    let outcome = engine.drive(run.run_id()).await.unwrap();
    assert_eq!(outcome, ExecutionOutcome::Terminal(RunStatus::Completed));
    assert_eq!(run.return_value().await.unwrap(), serde_json::Value::Null);

    assert_eq!(recorder.render_calls.load(Ordering::SeqCst), 0);
    assert_eq!(recorder.dispose_calls.load(Ordering::SeqCst), 1);
    assert_eq!(recorder.dispose_states.lock()[0], JsonObject::new());
}
