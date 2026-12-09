//! Native continuation execution, separate from the real Session/harness acceptance workload.
#![allow(clippy::disallowed_methods)] // Real elapsed time is the subject of these storage tests.
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::{Duration, Instant};

use adam_workflow::*;
use futures::future::BoxFuture;
use serde_json::json;

struct Counter {
    calls: Arc<AtomicUsize>,
}

struct Current {
    next: u64,
    previous: JournalValueRef,
}

impl Workflow for Counter {
    fn id(&self) -> &str {
        "native-counter"
    }
    fn supports_session_continuations(&self) -> bool {
        true
    }
    fn prepare_session_resume(
        &self,
        engine: Arc<Engine>,
        run: String,
        resume: SessionResume,
    ) -> BoxFuture<'static, Result<PreparedSessionResume, WorldError>> {
        Box::pin(async move {
            let value = engine
                .store()
                .get_journal_value(&run, &resume.application)
                .await?;
            let next = value["next"]
                .as_u64()
                .ok_or_else(|| WorldError::Storage("missing counter phase".into()))?;
            Ok(Arc::new(Current {
                next,
                previous: resume.state,
            }) as PreparedSessionResume)
        })
    }
    fn run(
        &self,
        ctx: WorkflowCtx,
        input: JsonValue,
    ) -> BoxFuture<'static, Result<JsonValue, WorkflowError>> {
        let calls = self.calls.clone();
        Box::pin(async move {
            let token = input["startToken"]
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| format!("counter-{}", ctx.run_id()));
            let (mut next, mut previous, hook) =
                if let Some(saved) = ctx.session_resume::<Current>() {
                    let hook = ctx.resume_session_hook(&token, HookPurpose::SessionInbox)?;
                    (saved.next, Some(saved.previous.clone()), hook)
                } else {
                    let hook = if input["startToken"].is_string() {
                        ctx.adopt_start_hook(&token, HookPurpose::SessionInbox)?
                    } else {
                        ctx.create_hook(HookOptions {
                            token: Some(token),
                            purpose: Some(HookPurpose::SessionInbox),
                            is_system: true,
                            ..Default::default()
                        })
                    };
                    assert_eq!(hook.get_conflict().await?, None);
                    (0, None, hook)
                };
            // The explicit phase is "await input" on resume; boot runs the first step.
            if next > 0 {
                hook.next().await?;
            }
            loop {
                if next == 128 {
                    return Ok(json!(next));
                }
                let calls = calls.clone();
                let value = ctx
                    .step_once("count", json!({"index":next}), move |_step, input| {
                        let calls = calls.clone();
                        async move {
                            calls.fetch_add(1, Ordering::SeqCst);
                            Ok(json!({"index":input["index"], "text":"x".repeat(4096)}))
                        }
                    })
                    .await?;
                next += 1;
                let parent = previous.clone();
                let written = Arc::new(std::sync::Mutex::new(None));
                let result = written.clone();
                ctx.checkpoint_session(move |store, owner| async move {
                    let run = &owner.lease.run_id;
                    let state = store
                        .put_journal_value_owned(
                            run,
                            json!({"previous":parent,"value":value}),
                            &owner,
                        )
                        .await?;
                    let application = store
                        .put_journal_value_owned(run, json!({"next":next}), &owner)
                        .await?;
                    *result.lock().unwrap() = Some(state.clone());
                    Ok(SessionContinuationDraft {
                        state,
                        application,
                        effects: vec![],
                    })
                })
                .await?;
                previous = written.lock().unwrap().take();
                let reference = previous.clone().unwrap();
                let saved = ctx
                    .read_session_state(move |store, run_id| async move {
                        store.get_journal_value(&run_id, &reference).await
                    })
                    .await
                    .map_err(|error| WorkflowError::failed(error.to_string()))?;
                assert_eq!(saved["value"]["index"], next - 1);
                hook.next().await?;
            }
        })
    }
}

#[tokio::test]
async fn start_hook_delivery_after_cursor_is_not_mistaken_for_hook_creation() {
    let store = Arc::new(SqliteStore::in_memory().await.unwrap());
    let calls = Arc::new(AtomicUsize::new(0));
    let runtime = engine(store.clone(), calls.clone());
    let run = runtime
        .start(
            "native-counter",
            json!({"startToken":"admitted-inbox"}),
            StartOptions {
                start_hook: Some(StartHook {
                    token: "admitted-inbox".into(),
                    purpose: HookPurpose::SessionInbox,
                    metadata: None,
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        runtime.execute_once(run.run_id()).await.unwrap(),
        ExecutionOutcome::Parked { wake_at: None }
    );
    runtime
        .resume_hook_for_purpose(
            "admitted-inbox",
            json!({"answer":"1. Yes"}),
            &[HookPurpose::SessionInbox],
        )
        .await
        .unwrap();
    assert_eq!(
        runtime.execute_once(run.run_id()).await.unwrap(),
        ExecutionOutcome::Parked { wake_at: None }
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

fn engine(store: Arc<dyn WorldStore>, calls: Arc<AtomicUsize>) -> Arc<Engine> {
    let registry = WorkflowRegistry::new();
    registry.register(Arc::new(Counter { calls }));
    Engine::new(
        store,
        registry,
        EngineConfig {
            park_after: Duration::ZERO,
            lease_ms: 60_000,
            ..Default::default()
        },
    )
}

#[tokio::test]
async fn native_continuation_runs_128_steps_across_cold_reopens_without_replay() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("world.sqlite");
    let calls = Arc::new(AtomicUsize::new(0));
    let mut store = Arc::new(SqliteStore::open(&path).await.unwrap());
    let mut runtime = engine(store.clone(), calls.clone());
    let run = runtime
        .start("native-counter", json!({}), StartOptions::default())
        .await
        .unwrap();
    let run_id = run.run_id().to_owned();
    drop(run);
    let token = format!("counter-{run_id}");
    for index in 0..128 {
        if index > 0 {
            runtime
                .resume_hook_for_purpose(
                    &token,
                    json!({"index":index}),
                    &[HookPurpose::SessionInbox],
                )
                .await
                .unwrap();
        }
        let began = Instant::now();
        assert_eq!(
            runtime.execute_once(&run_id).await.unwrap(),
            ExecutionOutcome::Parked { wake_at: None }
        );
        println!(
            "native_continuation step={} elapsed_us={}",
            index + 1,
            began.elapsed().as_micros()
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            index + 1,
            "completed effects must never be re-invoked"
        );
        let current = store.load_session_cursor(&run_id).await.unwrap().unwrap();
        assert_eq!(current.revision, (index + 1) as u64);
        store.release_run_caches(&run_id);
        if index % 8 == 7 {
            drop(runtime);
            drop(store);
            store = Arc::new(SqliteStore::open(&path).await.unwrap());
            runtime = engine(store.clone(), calls.clone());
        }
    }
    runtime
        .resume_hook_for_purpose(&token, json!({"done":true}), &[HookPurpose::SessionInbox])
        .await
        .unwrap();
    assert_eq!(
        runtime.execute_once(&run_id).await.unwrap(),
        ExecutionOutcome::Terminal(RunStatus::Completed)
    );
    assert_eq!(calls.load(Ordering::SeqCst), 128);
}

#[tokio::test]
async fn worker_without_native_continuation_refuses_saved_session_without_failing_it() {
    let store = Arc::new(MemoryStore::new());
    let runtime = engine(store.clone(), Arc::new(AtomicUsize::new(0)));
    let run = runtime
        .start("native-counter", json!({}), StartOptions::default())
        .await
        .unwrap();
    runtime.execute_once(run.run_id()).await.unwrap();
    let registry = WorkflowRegistry::new();
    registry.register_fn("native-counter", |_, _| {
        Box::pin(async { panic!("must not replay") })
    });
    let incapable = Engine::new(store.clone(), registry, EngineConfig::default());
    assert!(matches!(
        incapable.execute_once(run.run_id()).await,
        Err(WorldError::InvalidRequest(_))
    ));
    assert_eq!(
        store.get_run(run.run_id()).await.unwrap().status,
        RunStatus::Running
    );
}
