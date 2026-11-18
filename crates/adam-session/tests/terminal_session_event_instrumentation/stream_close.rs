//! The terminal publisher must close the live stream before its owning run ends.
#![allow(clippy::disallowed_methods)]

use super::*;
use adam_channel::adapter::ChannelAdapter;
use adam_channel::runtime::Runtime;
use adam_protocol::{GetEventStreamOptions, StreamEvent, StreamEventBody, TurnFailedData};
use adam_session::session::event_sink::{
    NoSessionEventSinkExtensions, SessionEventSinkInput, create_session_event_sink,
};
use adam_session::workflow_runtime::{SessionRuntime, SessionRuntimeConfig};
use adam_workflow::{
    Engine, EngineConfig, ExecutionOutcome, HookOptions, MemoryStore, RunStatus, SharedStore,
    SqliteStore, StartOptions, StepError, WorkflowRegistry, WorldError, WorldStore,
};
use futures::{StreamExt, TryStreamExt};
use std::time::Duration;

const SESSION: &str = "child-session";

async fn stores() -> Vec<(SharedStore, Option<tempfile::TempDir>)> {
    let directory = tempfile::tempdir().unwrap();
    let sqlite = SqliteStore::open(directory.path().join("terminal-close.db"))
        .await
        .unwrap();
    vec![
        (Arc::new(MemoryStore::new()), None),
        (Arc::new(sqlite), Some(directory)),
    ]
}

fn engine(store: SharedStore, registry: WorkflowRegistry) -> Arc<Engine> {
    Engine::new(
        store,
        registry,
        EngineConfig {
            park_after: Duration::ZERO,
            ..EngineConfig::for_deployment("terminal-close-test")
        },
    )
}

fn parked_terminal_registry(context: JsonObject, completion: bool) -> WorkflowRegistry {
    let registry = WorkflowRegistry::new();
    registry.register_fn("terminal-owner", move |ctx, _| {
        let context = context.clone();
        Box::pin(async move {
            if completion {
                emit_terminal_session_completion(&ctx, &context, &ctx.writable(None)).await
            } else {
                emit_terminal_session_failure(
                    &ctx,
                    &context,
                    &ctx.writable(None),
                    &json!({"name":"Error","message":"owned terminal failure"}),
                    Some("turn-1"),
                )
                .await
            }
            .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
            ctx.create_hook(HookOptions::default()).next().await
        })
    });
    registry
}

async fn start(engine: &Arc<Engine>) {
    engine
        .start(
            "terminal-owner",
            json!(null),
            StartOptions {
                run_id: Some(SESSION.into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
}

async fn closed_events(reader: adam_channel::runtime::EventStream) -> Vec<StreamEvent> {
    tokio::time::timeout(Duration::from_secs(2), reader.try_collect())
        .await
        .expect("terminal publication must end the live reader while its owner is parked")
        .expect("terminal stream remains valid")
}

fn fallback(mut context: JsonObject) -> JsonObject {
    // Registered bundle codec rejects this value, so this exercises the actual restore failure.
    context.insert(
        BUNDLE_KEY.name().into(),
        json!("invalid-owned-fixture-bundle"),
    );
    context
}

#[tokio::test]
async fn terminal_records_close_live_readers_while_owner_remains_running() {
    let _guard = INSTALLER_LOCK.lock().await;
    let (valid, _) = serialized_context(None).await;
    for (store, _directory) in stores().await {
        for restored in [true, false] {
            for completion in [false, true] {
                let installer = Arc::new(RecordingInstaller::default());
                adam_session::install_session_instrumentation(installer.clone());
                let id = adam_workflow::create_run_id();
                let mut context = if restored {
                    valid.clone()
                } else {
                    fallback(valid.clone())
                };
                context.insert(SESSION_ID_KEY.name().into(), json!(id));
                let engine = engine(store.clone(), parked_terminal_registry(context, completion));
                let handle = engine
                    .start(
                        "terminal-owner",
                        json!(null),
                        StartOptions {
                            run_id: Some(id.clone()),
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap();
                let runtime = SessionRuntime::new(engine.clone(), SessionRuntimeConfig::default());
                let reader = runtime
                    .get_event_stream(&id, GetEventStreamOptions::default())
                    .await
                    .unwrap();
                let reading = tokio::spawn(closed_events(reader));
                tokio::task::yield_now().await;
                assert_eq!(
                    engine.execute_once(&id).await.unwrap(),
                    ExecutionOutcome::Parked { wake_at: None }
                );
                assert_eq!(handle.get().await.unwrap().status, RunStatus::Running);
                let events = reading.await.unwrap();
                assert_eq!(events.len(), 1);
                let expected = if completion {
                    "session.completed"
                } else {
                    "session.failed"
                };
                assert_eq!(events[0].event_type(), expected);
                assert!(
                    engine
                        .store()
                        .stream_info(&id, &adam_workflow::stream_name(None))
                        .await
                        .unwrap()
                        .done
                );
                assert!(matches!(
                    engine.writable(&id, None).write("late owned write").await,
                    Err(WorldError::EntityConflict(_))
                ));
                assert_eq!(installer.binds.lock().len(), usize::from(restored));
                assert_eq!(installer.wrapped.lock().len(), usize::from(restored));
                assert_eq!(
                    installer.flushes.load(Ordering::SeqCst),
                    usize::from(restored)
                );
                if restored {
                    assert_eq!(
                        installer.wrapped.lock()[0],
                        (expected.into(), Some(id.clone()))
                    );
                }
                assert_eq!(
                    handle.get().await.unwrap().status,
                    RunStatus::Running,
                    "EOF must precede run termination"
                );
                engine.cancel_run(&id, None).await.unwrap();
                adam_session::reset_session_instrumentation();
            }
        }
    }
}

#[tokio::test]
async fn a_failed_terminal_write_is_swallowed_and_leaves_the_stream_open() {
    let _guard = INSTALLER_LOCK.lock().await;
    let (valid, _) = serialized_context(None).await;
    for (native, _directory) in stores().await {
        for restored in [true, false] {
            for completion in [false, true] {
                let observed = support::observed_store::ObservedStore::new(native.clone());
                observed.fail_stream_writes("owned terminal writer outage");
                let installer = Arc::new(RecordingInstaller::default());
                adam_session::install_session_instrumentation(installer.clone());
                let id = adam_workflow::create_run_id();
                let mut context = if restored {
                    valid.clone()
                } else {
                    fallback(valid.clone())
                };
                context.insert(SESSION_ID_KEY.name().into(), json!(id));
                let engine = engine(
                    observed.clone(),
                    parked_terminal_registry(context, completion),
                );
                let handle = engine
                    .start(
                        "terminal-owner",
                        json!(null),
                        StartOptions {
                            run_id: Some(id.clone()),
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap();
                let id = handle.run_id();
                assert_eq!(
                    engine.execute_once(id).await.unwrap(),
                    ExecutionOutcome::Parked { wake_at: None },
                    "the write failure must not escape its durable publication step"
                );
                assert_eq!(handle.get().await.unwrap().status, RunStatus::Running);
                let info = observed
                    .stream_info(id, &adam_workflow::stream_name(None))
                    .await
                    .unwrap();
                assert!(!info.done);
                assert_eq!(
                    info.tail_index, -1,
                    "failed write must not commit a terminal record"
                );
                observed.disarm();
                engine
                    .writable(id, None)
                    .write("later owned write\n")
                    .await
                    .expect("failed terminal write must not close the writer");
                assert!(
                    !observed
                        .stream_info(id, &adam_workflow::stream_name(None))
                        .await
                        .unwrap()
                        .done
                );
                assert_eq!(installer.binds.lock().len(), usize::from(restored));
                assert_eq!(installer.wrapped.lock().len(), usize::from(restored));
                assert_eq!(
                    installer.flushes.load(Ordering::SeqCst),
                    usize::from(restored)
                );
                engine.cancel_run(id, None).await.unwrap();
                adam_session::reset_session_instrumentation();
            }
        }
    }
}

#[tokio::test]
async fn ordinary_turn_failure_keeps_the_session_stream_readable_and_writable() {
    let _guard = INSTALLER_LOCK.lock().await;
    let (context, _) = serialized_context(None).await;
    for (store, _directory) in stores().await {
        let registry = WorkflowRegistry::new();
        let context = context.clone();
        registry.register_fn("terminal-owner", move |ctx, _| {
            let context = context.clone();
            Box::pin(async move {
                ctx.step("ordinary-turn-failure", json!(null), move |step, _| {
                    let context = context.clone();
                    async move {
                        let container = adam_context::deserialize_context(context)
                            .await
                            .map_err(|error| StepError::failed(error.to_string()))?;
                        let sink = create_session_event_sink(SessionEventSinkInput {
                            adapter: ChannelAdapter::bare("http"),
                            ctx: adam_context::share(container),
                            agent_id: "owned-fixture".into(),
                            agent_name: None,
                            hook_registry: Arc::default(),
                            session_writable: step.engine().writable(&step.run_id, None),
                            session_id: SESSION.into(),
                            extensions: Arc::new(NoSessionEventSinkExtensions),
                            is_first_turn: false,
                        });
                        (sink.handle_event)(
                            StreamEventBody::TurnFailed(TurnFailedData {
                                failure: None,
                                code: "OWNED_TURN_FAILURE".into(),
                                details: None,
                                message: "owned failed turn".into(),
                                sequence: 0,
                                turn_id: "turn-1".into(),
                            }),
                            None,
                        )
                        .await
                        .map_err(|error| StepError::failed(error.to_string()))?;
                        Ok(json!(null))
                    }
                })
                .await?;
                ctx.create_hook(HookOptions::default()).next().await
            })
        });
        let engine = engine(store, registry);
        start(&engine).await;
        let runtime = SessionRuntime::new(engine.clone(), SessionRuntimeConfig::default());
        let mut reader = runtime
            .get_event_stream(SESSION, GetEventStreamOptions::default())
            .await
            .unwrap();
        assert_eq!(
            engine.execute_once(SESSION).await.unwrap(),
            ExecutionOutcome::Parked { wake_at: None }
        );
        let event = tokio::time::timeout(Duration::from_secs(2), reader.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(event.event_type(), "turn.failed");
        assert!(
            !engine
                .store()
                .stream_info(SESSION, &adam_workflow::stream_name(None))
                .await
                .unwrap()
                .done
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(50), reader.next())
                .await
                .is_err(),
            "a turn failure must not end its session's live stream"
        );
        let next = adam_protocol::stamp_message_stream_event(
            adam_protocol::create_message_completed_event(
                None,
                Some("safe next turn".into()),
                1,
                1,
                "turn-2",
            ),
            None,
        );
        engine
            .writable(SESSION, None)
            .write(adam_protocol::encode_message_stream_event(&next))
            .await
            .unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), reader.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .event_type(),
            "message.completed"
        );
        assert_eq!(
            engine.get_run(SESSION).get().await.unwrap().status,
            RunStatus::Running
        );
        engine.cancel_run(SESSION, None).await.unwrap();
    }
    adam_session::reset_session_instrumentation();
}
