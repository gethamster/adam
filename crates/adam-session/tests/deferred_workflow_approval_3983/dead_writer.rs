//! Actual public Session writer failure and existing Workflow retry around a completed workflow.
use super::*;
use adam_channel::ChannelAdapter;
use adam_harness::session_stream_write_error::find_session_stream_write_error;
use adam_runtime::hook_registry::create_runtime_hook_registry;
use adam_session::session::event_sink::{
    NoSessionEventSinkExtensions, SessionEventSinkInput, create_session_event_sink,
};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

// Real SQLite engine retry timing is bounded only by this native test driver.
#[allow(clippy::disallowed_methods)]
#[tokio::test]
async fn dead_session_writer_retry_uses_a_fresh_sink_and_memoized_workflow_outcome() {
    let mut fixture = Fixture::new(
        "dead-session-writer",
        &[("deploy", Some(Approval::always()))],
        false,
    )
    .await;
    fixture.begin().await;
    fixture
        .step(Some(fixture.answer(&[("deploy", "approve")])))
        .await;
    fixture.dispatch().await;
    assert_eq!(fixture.world.admissions("deploy").await, 1);
    assert_eq!(fixture.world.bodies("deploy"), 1);
    fixture.reopen().await;
    let model_calls_before = fixture.model.prompts.lock().unwrap().len();
    let outcomes = fixture.world.outcomes().await;
    assert_eq!(outcomes.len(), 1);
    let observed = support::observed_store::ObservedStore::new(fixture.world.store.clone());
    let died = Arc::new(AtomicBool::new(false));
    let first = died.clone();
    observed.observe_stream_writes_with_fault(
        "arbitrary storage outage, not an HTTP signature",
        move |entry| {
            entry.token.as_deref() == Some("default")
                && entry
                    .payload
                    .as_ref()
                    .and_then(JsonValue::as_array)
                    .is_some_and(|chunks| {
                        chunks
                            .iter()
                            .any(|event| event["type"] == "message.appended")
                    })
                && !first.swap(true, Ordering::SeqCst)
        },
    );
    let workflow = "workflow//dead-session-writer//retry";
    let registry = WorkflowRegistry::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let parent = adam_definitions::context::CancelToken::new();
    let tools = fixture.tools.clone();
    let prompts = fixture.model.clone();
    let attempts = Arc::new(Mutex::new(Vec::new()));
    let seen_attempts = attempts.clone();
    let seen_store = observed.clone();
    let seen_calls = calls.clone();
    let seen_parent = parent.clone();
    registry.register_fn(workflow, move |ctx, input| {
        let store = seen_store.clone();
        let calls = seen_calls.clone();
        let parent = seen_parent.clone();
        let tools = tools.clone();
        let model = prompts.clone();
        let attempts = seen_attempts.clone();
        Box::pin(async move {
            let writer = ctx.writable(None);
            ctx.step("turnStep", input, move |step, input| {
                let (store, calls, parent, tools, model, attempts, writer) = (
                    store.clone(),
                    calls.clone(),
                    parent.clone(),
                    tools.clone(),
                    model.clone(),
                    attempts.clone(),
                    writer.clone(),
                );
                async move {
                    attempts.lock().unwrap().push(step.attempt);
                    store.mark(&format!("writer-attempt-{}", step.attempt));
                    let session: HarnessSession =
                        serde_json::from_value(input["session"].clone()).unwrap();
                    let delivered: StepInput =
                        serde_json::from_value(input["input"].clone()).unwrap();
                    let native_context = context(&session.session_id);
                    let sink = create_session_event_sink(SessionEventSinkInput {
                        adapter: ChannelAdapter::bare("writer-fixture"),
                        ctx: native_context.clone(),
                        agent_id: "writer-fixture".into(),
                        agent_name: None,
                        hook_registry: Arc::new(create_runtime_hook_registry(&[])),
                        session_writable: writer,
                        session_id: session.session_id.clone(),
                        extensions: Arc::new(NoSessionEventSinkExtensions),
                        is_first_turn: false,
                    });
                    let resolved_model = model.clone();
                    let resolve: ResolveModelFn = Arc::new(move |_, _| {
                        let model = resolved_model.clone() as adam_model::SharedModel;
                        Box::pin(async move { Ok(model) })
                    });
                    let mut config =
                        ToolLoopHarnessConfig::new(RunMode::Conversation, tools, resolve);
                    config.abort = Some(parent.clone());
                    let emit = sink.handle_event.clone();
                    let count = calls.clone();
                    config.handle_event = Some(Arc::new(move |event, messages| {
                        let (emit, count) = (emit.clone(), count.clone());
                        Box::pin(async move {
                            if matches!(event, StreamEventBody::StepStarted(_)) {
                                count.fetch_add(1, Ordering::SeqCst);
                            }
                            emit(event, messages).await
                        })
                    }));
                    let result = adam_context::scoped(
                        native_context,
                        ToolLoopHarness::new(config).run_step(session, Some(delivered)),
                    )
                    .await;
                    assert!(
                        !parent.is_cancelled(),
                        "dead call must not cancel the reusable parent"
                    );
                    match result {
                        Ok(result) => Ok(serde_json::to_value(result.session).unwrap()),
                        Err(error) => {
                            let original = find_session_stream_write_error(&error)
                                .expect("actual writer error must stay native");
                            let probe = (sink.handle_event)(
                                adam_harness::emission::session_waiting_event("probe"),
                                None,
                            )
                            .await
                            .unwrap_err();
                            assert!(
                                find_session_stream_write_error(&probe)
                                    .unwrap()
                                    .same_failure(&original)
                            );
                            Err(adam_workflow::StepError::failed(error.to_string()))
                        }
                    }
                }
            })
            .await
        })
    });
    let engine = Engine::new(
        observed.clone(),
        registry,
        EngineConfig {
            step_retry_delay: std::time::Duration::from_millis(1),
            ..EngineConfig::for_deployment("writer-retry-native")
        },
    );
    let input = StepInput {
        runtime_action_results: Some(outcomes),
        ..Default::default()
    };
    let run = engine
        .start(
            workflow,
            json!({"session":fixture.session,"input":input}),
            StartOptions::default(),
        )
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            engine.execute_once(run.run_id()).await.unwrap();
            if run.status().await.unwrap().is_terminal() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("existing durable retry should reopen a fresh sink");
    assert_eq!(run.status().await.unwrap(), RunStatus::Completed);
    let restored: HarnessSession =
        serde_json::from_value(run.return_value().await.unwrap()).unwrap();
    assert_eq!(results(&restored, "deploy").len(), 1);
    assert_eq!(fixture.world.bodies("deploy"), 1);
    assert_eq!(fixture.world.admissions("deploy").await, 1);
    assert_eq!(attempts.lock().unwrap().len(), 2);
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "one model per durable attempt; no same-writer retry"
    );
    assert!(!parent.is_cancelled());
    assert_eq!(
        fixture.model.prompts.lock().unwrap().len() - model_calls_before,
        2,
        "actual provider openings, not merely step event count"
    );
    let log = observed.log();
    let failed = log
        .iter()
        .position(|entry| entry.kind == "stream_write" && entry.faulted)
        .unwrap();
    let next = log
        .iter()
        .enumerate()
        .skip(failed + 1)
        .find(|(_, entry)| entry.kind.starts_with("writer-attempt-"))
        .map(|(i, _)| i)
        .unwrap();
    assert!(
        !log[failed + 1..next]
            .iter()
            .any(|entry| entry.kind == "stream_write"),
        "no physical writes after the first failure in that sink"
    );
    assert_eq!(
        log.iter()
            .filter(|entry| entry.kind == "stream_write" && entry.faulted)
            .count(),
        1
    );
    let runs = fixture
        .world
        .store
        .list_runs(adam_workflow::ListRunsParams {
            workflow_name: Some(workflow_tool_run_workflow_id()),
            limit: 10,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(runs.data.len(), 1);
    assert_eq!(
        runs.data[0].input["session"]["auth"]["current"],
        serde_json::to_value(actor()).unwrap()
    );
}

struct ReentrantAdapter {
    callback: parking_lot::Mutex<Option<adam_harness::types::HarnessEmitFn>>,
    calls: AtomicUsize,
}

impl adam_channel::AdapterBehavior for ReentrantAdapter {
    fn event_types(&self) -> Vec<&'static str> {
        vec!["session.waiting"]
    }
    fn on_event<'a>(
        &'a self,
        _event: &'a StreamEventBody,
        _ctx: &'a adam_channel::AdapterContext,
    ) -> adam_definitions::BoxFuture<'a, Result<(), adam_definitions::BoxError>> {
        Box::pin(async move {
            if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                let callback = self.callback.lock().clone().unwrap();
                callback(
                    adam_harness::emission::session_waiting_event("nested"),
                    None,
                )
                .await
                .map_err(|error| Box::new(error) as adam_definitions::BoxError)?;
            }
            Ok(())
        })
    }
}

// The bound tests a real adapter reentry; no authored callback runs under the append gate.
#[allow(clippy::disallowed_methods)]
#[tokio::test]
async fn dead_session_writer_reentrant_adapter_keeps_first_failure_without_later_callbacks_or_appends()
 {
    let observed =
        support::observed_store::ObservedStore::new(Arc::new(adam_workflow::MemoryStore::new()));
    observed.observe_stream_writes_with_fault("non-HTTP storage failure", |_| true);
    let behavior = Arc::new(ReentrantAdapter {
        callback: parking_lot::Mutex::new(None),
        calls: AtomicUsize::new(0),
    });
    let sink = create_session_event_sink(SessionEventSinkInput {
        adapter: ChannelAdapter::new("reentrant-writer", None, behavior.clone()),
        ctx: adam_context::share(adam_context::ContextContainer::default()),
        agent_id: "fixture".into(),
        agent_name: None,
        hook_registry: Arc::new(create_runtime_hook_registry(&[])),
        session_writable: adam_workflow::RunWritable::new(
            observed.clone(),
            "reentrant".into(),
            None,
        ),
        session_id: "reentrant".into(),
        extensions: Arc::new(NoSessionEventSinkExtensions),
        is_first_turn: false,
    });
    *behavior.callback.lock() = Some(sink.handle_event.clone());
    let outcome = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        (sink.handle_event)(adam_harness::emission::session_waiting_event("outer"), None),
    )
    .await;
    behavior.callback.lock().take(); // Retire the test's explicit callback cycle.
    let error = outcome
        .expect("adapter reentry must not hold the append gate")
        .unwrap_err();
    let first = find_session_stream_write_error(&error).unwrap();
    assert_eq!(behavior.calls.load(Ordering::SeqCst), 2);
    let later = (sink.handle_event)(
        adam_harness::emission::session_waiting_event("after failure"),
        None,
    )
    .await
    .unwrap_err();
    assert!(
        find_session_stream_write_error(&later)
            .unwrap()
            .same_failure(&first)
    );
    assert!(
        find_session_stream_write_error(&sink.close().await.unwrap_err())
            .unwrap()
            .same_failure(&first)
    );
    assert_eq!(
        behavior.calls.load(Ordering::SeqCst),
        2,
        "known dead sink stops before adapter side effects"
    );
    assert_eq!(
        observed
            .log()
            .iter()
            .filter(|entry| entry.kind == "stream_write")
            .count(),
        1,
        "only the first physical append reaches storage"
    );
}
