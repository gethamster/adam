use super::*;

use std::sync::atomic::{AtomicUsize, Ordering};

use adam_context::{scoped, share};
use adam_harness::ToolLoopHarness;
use adam_harness::types::{
    HarnessSession, HarnessToolMap, SessionAgent, StepInput, ToolLoopHarnessConfig,
};
use adam_model::mock::{MockModel, MockModelResponse};
use adam_protocol::{RunMode, UserContent};
use adam_workflow::{
    Engine, EngineConfig, MemoryStore, SharedStore, SqliteStore, WorkflowRegistry,
};

fn log(store: SharedStore, run_id: &str) -> CompletionLog {
    CompletionLog {
        native: None,
        writable: RunWritable::new(store, run_id.to_string(), Some(NAMESPACE)),
    }
}

fn binding(run_id: &str, lease_id: &str) -> Binding {
    Binding {
        lease_id: lease_id.into(),
        run_id: run_id.into(),
        session_id: run_id.into(),
        node_id: "__root__".into(),
        source: ModuleSourceRef::new("fixture:mount-a/tools/gh.rs", "mount-a/tools/gh.rs"),
        tool_name: "mount_a__gh".into(),
        tool_call_id: "call-1".into(),
    }
}

#[tokio::test]
async fn only_the_complete_original_binding_can_acknowledge_a_begin() {
    for field in ["run", "session", "node", "source", "tool", "call", "lease"] {
        let log = log(Arc::new(MemoryStore::new()), "session-1");
        let original = binding("session-1", "native-lease-1");
        log.append(Record::Begin {
            binding: original.clone(),
        })
        .await
        .unwrap();
        let mut foreign = original;
        match field {
            "run" => foreign.run_id = "another-run".into(),
            "session" => foreign.session_id = "another-session".into(),
            "node" => foreign.node_id = "another-node".into(),
            "source" => foreign.source.source_id = "another-mount".into(),
            "tool" => foreign.tool_name = "another-tool".into(),
            "call" => foreign.tool_call_id = "another-call".into(),
            "lease" => foreign.lease_id = "another-lease".into(),
            _ => unreachable!(),
        }
        log.append(Record::Acknowledge { binding: foreign })
            .await
            .unwrap();
        let error = log.check_admission().await.unwrap_err();
        assert!(error.is_boundary_hook(), "foreign {field} acknowledgement");
        assert_eq!(error.to_string(), INVALID_MESSAGE);
    }
}

#[tokio::test]
async fn folding_pages_retains_the_last_unacknowledged_operation() {
    let log = log(Arc::new(MemoryStore::new()), "paged-session");
    for index in 0..70 {
        let binding = binding("paged-session", &format!("lease-{index}"));
        log.append(Record::Begin {
            binding: binding.clone(),
        })
        .await
        .unwrap();
        if index < 69 {
            log.append(Record::Acknowledge { binding }).await.unwrap();
        }
    }
    assert_eq!(
        log.check_admission().await.unwrap_err().to_string(),
        PENDING_MESSAGE
    );
    let binding = binding("paged-session", "lease-69");
    log.append(Record::Acknowledge {
        binding: binding.clone(),
    })
    .await
    .unwrap();
    // A lost write acknowledgement can cause the same retained capability to repeat its ack.
    log.append(Record::Acknowledge { binding }).await.unwrap();
    log.check_admission().await.unwrap();
}

#[tokio::test]
async fn corrupt_private_records_fail_closed_without_exposing_their_contents() {
    let log = log(Arc::new(MemoryStore::new()), "corrupt-session");
    log.writable
        .write(br#"{"record":"begin","rawCredential":"private-marker"}"#.to_vec())
        .await
        .unwrap();
    let error = log.check_admission().await.unwrap_err();
    assert!(error.is_boundary_hook());
    assert_eq!(error.to_string(), INVALID_MESSAGE);
    assert!(!error.to_string().contains("private-marker"));
}

pub(super) async fn harness_admission(log: CompletionLog, should_block: bool, compact: bool) {
    if should_block {
        assert!(log.check_admission().await.unwrap_err().is_boundary_hook());
    }
    let mut context = ContextContainer::new();
    context.set(&SESSION_ID_KEY, "cold-session".into());
    let context = share(context);
    let journal: Arc<dyn InlineCompletionJournal> = Arc::new(SessionJournal {
        log,
        context: Arc::downgrade(&context),
    });
    context
        .lock()
        .set_virtual_context(&INLINE_COMPLETION_JOURNAL_KEY, journal);
    let calls = Arc::new(AtomicUsize::new(0));
    let requests = Arc::new(Mutex::new(Vec::new()));
    let observed = requests.clone();
    let counter = calls.clone();
    let model = Arc::new(MockModel::respond(move |request| {
        let prompt = format!("{request:?}");
        observed.lock().push(prompt.clone());
        for private in [
            NAMESPACE,
            "retained-native-capability",
            "mount_a__gh",
            "call-1",
        ] {
            assert!(
                !prompt.contains(private),
                "private marker reached model: {private}"
            );
        }
        counter.fetch_add(1, Ordering::SeqCst);
        MockModelResponse::from("Safe model admission")
    })) as adam_model::SharedModel;
    let mut config = ToolLoopHarnessConfig::new(
        RunMode::Conversation,
        HarnessToolMap::new(),
        Arc::new(move |_, _| {
            let model = model.clone();
            Box::pin(async move { Ok(model) })
        }),
    );
    let events = Arc::new(Mutex::new(Vec::new()));
    let output = events.clone();
    config.handle_event = Some(Arc::new(move |event, _| {
        output.lock().push(serde_json::to_string(&event).unwrap());
        Box::pin(async { Ok(()) })
    }));
    let harness = ToolLoopHarness::new(config);
    let session = HarnessSession {
        session_id: "cold-session".into(),
        compaction: adam_harness::types::CompactionConfig {
            threshold: if compact { 0 } else { 100_000 },
            ..Default::default()
        },
        agent: SessionAgent {
            model_reference: Some(adam_context::keys::RuntimeModelReference {
                model: adam_compiler::manifest::CompiledRuntimeModelReference {
                    id: "mock/test".into(),
                    routing: adam_definitions::agent::ModelRouting::Gateway {
                        target: "mock".into(),
                        byok: None,
                    },
                    context_window_tokens: Some(100_000),
                    max_output_tokens: None,
                    provider_options: None,
                    prompt_cache_ttl: None,
                    source: None,
                },
                reasoning: None,
            }),
            ..Default::default()
        },
        ..Default::default()
    };
    let outcome = scoped(
        context,
        harness.run_step(
            session,
            Some(StepInput {
                message: Some(UserContent::Text("Continue safely".into())),
                ..Default::default()
            }),
        ),
    )
    .await;
    if should_block {
        match outcome {
            Ok(result) => assert_eq!(result.settled_turn.unwrap().is_error, Some(true)),
            Err(error) => assert!(error.is_boundary_hook()),
        }
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "requests: {:?}",
            requests.lock()
        );
    } else {
        assert!(outcome.is_ok(), "acknowledged journal: {outcome:?}");
        assert!(calls.load(Ordering::SeqCst) >= 1);
    }
    let public = events.lock().join("\n");
    for private in [
        NAMESPACE,
        "retained-native-capability",
        "mount_a__gh",
        "call-1",
    ] {
        assert!(
            !public.contains(private),
            "private marker reached stream: {private}"
        );
    }
}

#[tokio::test]
#[ignore = "launched in a fresh process by the durable begin fixture"]
async fn cold_admission_probe() {
    let path = std::env::var("ADAM_INLINE_JOURNAL_PROBE_DB").expect("subprocess fixture database");
    let store = Arc::new(SqliteStore::open(path).await.unwrap());
    let blocked = std::env::var("ADAM_INLINE_JOURNAL_EXPECT_BLOCKED").unwrap() == "true";
    let compact = std::env::var("ADAM_INLINE_JOURNAL_COMPACT").unwrap() == "true";
    // This fresh process has no Git definition, mount, callback or resource registry.
    harness_admission(log(store, "cold-session"), blocked, compact).await;
}

pub(super) fn probe(path: &std::path::Path, blocked: bool, compact: bool) {
    let result = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            "inline_completion::tests::cold_admission_probe",
            "--nocapture",
        ])
        .env("ADAM_INLINE_JOURNAL_PROBE_DB", path)
        .env("ADAM_INLINE_JOURNAL_EXPECT_BLOCKED", blocked.to_string())
        .env("ADAM_INLINE_JOURNAL_COMPACT", compact.to_string())
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "cold admission probe failed: {} {}",
        String::from_utf8_lossy(&result.stdout),
        String::from_utf8_lossy(&result.stderr)
    );
}

#[tokio::test]
async fn durable_begin_precedes_checkpoint_and_cold_admission_requires_exact_ack() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("journal.sqlite");
    let store: SharedStore = Arc::new(SqliteStore::open(&path).await.unwrap());
    let engine = Engine::new(
        store.clone(),
        WorkflowRegistry::new(),
        EngineConfig::for_deployment("inline-journal-test"),
    );
    let log = log(store.clone(), "cold-session");
    let binding = binding("cold-session", "retained-native-capability");
    log.append(Record::Begin {
        binding: binding.clone(),
    })
    .await
    .unwrap();
    assert!(store.list_steps("cold-session").await.unwrap().is_empty());
    assert_eq!(
        engine
            .writable("cold-session", None)
            .tail_index()
            .await
            .unwrap(),
        -1
    );
    probe(&path, true, false);
    probe(&path, true, true);
    let lease = Arc::new(CompletionLease {
        binding,
        log,
        acknowledged: tokio::sync::Mutex::new(false),
    });
    let debug = format!("{lease:?}");
    assert!(!debug.contains("retained-native-capability"));
    lease.acknowledge().await.unwrap();
    lease.acknowledge().await.unwrap();
    probe(&path, false, false);
    probe(&path, false, true);
    assert_eq!(
        engine
            .writable("cold-session", None)
            .tail_index()
            .await
            .unwrap(),
        -1
    );
}

#[tokio::test]
async fn missing_bundle_and_failed_hydration_cannot_bypass_the_session_journal() {
    let engine = Engine::new(
        Arc::new(MemoryStore::new()),
        WorkflowRegistry::new(),
        EngineConfig::for_deployment("inline-journal-hydration"),
    );
    engine
        .registry()
        .register_fn("inline-admission", |workflow, _| {
            Box::pin(async move {
                let inner = workflow.clone();
                workflow
                    .step(
                        "admission-without-bundle",
                        serde_json::Value::Null,
                        move |_, _| {
                            let workflow = inner.clone();
                            async move {
                                let run_id = workflow.run_id();
                                let log = CompletionLog::for_workflow(&workflow);
                                log.append(Record::Begin {
                                    binding: binding(&run_id, "uncheckpointed-begin"),
                                })
                                .await
                                .unwrap();
                                let mut container = ContextContainer::new();
                                container.set(&SESSION_ID_KEY, run_id.clone());
                                let context = share(container);
                                install_inline_completion_journal(&context, &workflow);
                                let serialized =
                                    adam_context::serialize_context(&context.lock()).unwrap();
                                assert!(
                                    !serialized
                                        .contains_key("eve.internal.inlineCompletionJournal")
                                );
                                let public = serde_json::to_string(&serialized).unwrap();
                                for private in [NAMESPACE, "uncheckpointed-begin", "mount_a__gh"] {
                                    assert!(
                                        !public.contains(private),
                                        "private marker serialized: {private}"
                                    );
                                }
                                // No Git registration, channel or bundle has been retained by this new deployment.
                                let input = crate::session::turn_step_types::TurnStepInput {
                                    abort: None,
                                    steering: None,
                                    input: None,
                                    serialized_context: serialized,
                                    session_state:
                                        crate::durable_session_store::create_durable_session_state(
                                            &HarnessSession {
                                                session_id: run_id,
                                                ..Default::default()
                                            },
                                        ),
                                };
                                let dependencies =
                                    crate::session::turn_step::TurnStepDependencies::new(
                                        workflow.writable(None),
                                    );
                                let error = crate::session::turn_step::run_session_step(
                                    &input,
                                    &dependencies,
                                    &workflow,
                                )
                                .await
                                .unwrap_err();
                                assert!(error.is_boundary_hook());
                                assert_eq!(error.to_string(), PENDING_MESSAGE);
                                Ok(serde_json::Value::Bool(true))
                            }
                        },
                    )
                    .await
            })
        });
    let run = engine
        .start(
            "inline-admission",
            serde_json::Value::Null,
            Default::default(),
        )
        .await
        .unwrap();
    engine.drive(run.run_id()).await.unwrap();
    assert_eq!(
        run.return_value().await.unwrap(),
        serde_json::Value::Bool(true)
    );
}

#[path = "inline_completion_http_tests.rs"]
mod http;

#[tokio::test]
async fn dead_session_writer_does_not_acknowledge_or_hide_an_existing_pending_inline_operation() {
    let store: SharedStore = Arc::new(MemoryStore::new());
    let log = log(store.clone(), "cold-session");
    log.append(Record::Begin {
        binding: binding("cold-session", "pending-before-writer-failure"),
    })
    .await
    .unwrap();
    let public = RunWritable::new(store, "cold-session".into(), None);
    public.close().await.unwrap();
    let sink = crate::session::event_sink::create_session_event_sink(
        crate::session::event_sink::SessionEventSinkInput {
            adapter: adam_channel::ChannelAdapter::bare("dead-writer-journal"),
            ctx: share(ContextContainer::default()),
            agent_id: "fixture".into(),
            agent_name: None,
            hook_registry: Arc::new(adam_runtime::hook_registry::create_runtime_hook_registry(
                &[],
            )),
            session_writable: public,
            session_id: "cold-session".into(),
            extensions: Arc::new(crate::session::event_sink::NoSessionEventSinkExtensions),
            is_first_turn: false,
        },
    );
    let error = (sink.handle_event)(
        adam_harness::emission::session_waiting_event("fixture"),
        None,
    )
    .await
    .unwrap_err();
    assert!(
        adam_harness::session_stream_write_error::find_session_stream_write_error(&error).is_some()
    );
    assert_eq!(
        log.check_admission().await.unwrap_err().to_string(),
        PENDING_MESSAGE
    );
    assert_eq!(log.records().await.unwrap().len(), 1);
    harness_admission(log, true, false).await;
}

#[tokio::test]
async fn native_effects_keep_only_pending_operations_and_exact_acknowledgements() {
    use adam_workflow::{SessionCursorCommit, StartOptions};
    for store in [
        Arc::new(MemoryStore::new()) as SharedStore,
        Arc::new(SqliteStore::in_memory().await.unwrap()) as SharedStore,
    ] {
        let registry = WorkflowRegistry::new();
        registry.register_fn("native-inline-test", |ctx, _| {
            Box::pin(async move {
                ctx.step("turnStep", serde_json::json!({}), |step, _| async move {
                    let store = step.engine().store();
                    let owner = step.owner.as_ref().unwrap();
                    let value = store
                        .put_journal_value_owned(
                            &step.run_id,
                            serde_json::json!({"current":true}),
                            owner,
                        )
                        .await
                        .unwrap();
                    store
                        .commit_session_cursor_owned(
                            &step.run_id,
                            SessionCursorCommit {
                                key: "initial".into(),
                                expected_revision: 0,
                                state: value.clone(),
                                continuation: value,
                                effects: Vec::new(),
                            },
                            owner,
                        )
                        .await
                        .unwrap();
                    let native = CompletionLog {
                        writable: step.writable(Some(NAMESPACE)).unwrap(),
                        native: Some(step.clone()),
                    };
                    for index in 0..128 {
                        let mut original = binding(&step.run_id, &format!("lease-{index}"));
                        original.tool_call_id = format!("call-{index}");
                        native.validate_tool_begin(&original).await.unwrap();
                        native
                            .append(Record::Begin {
                                binding: original.clone(),
                            })
                            .await
                            .unwrap();
                        assert_eq!(native.records().await.unwrap().len(), 1);
                        assert!(native.check_admission().await.is_err());
                        let mut foreign = original.clone();
                        foreign.lease_id.push_str("-foreign");
                        assert!(
                            native
                                .append(Record::Acknowledge { binding: foreign })
                                .await
                                .is_err()
                        );
                        native
                            .append(Record::Acknowledge {
                                binding: original.clone(),
                            })
                            .await
                            .unwrap();
                        native
                            .append(Record::Acknowledge {
                                binding: original.clone(),
                            })
                            .await
                            .unwrap();
                        native.check_admission().await.unwrap();
                        assert!(native.records().await.unwrap().is_empty());
                        assert!(native.validate_tool_begin(&original).await.is_err());
                    }
                    assert_eq!(
                        native.writable.tail_index().await.unwrap(),
                        -1,
                        "native operations do not write a second completion journal"
                    );
                    Ok(serde_json::json!("indexed"))
                })
                .await
            })
        });
        let engine = Engine::new(
            store,
            registry,
            EngineConfig::for_deployment("native-inline-test"),
        );
        let run = engine
            .start(
                "native-inline-test",
                serde_json::json!({}),
                StartOptions::default(),
            )
            .await
            .unwrap();
        engine.drive(run.run_id()).await.unwrap();
        assert_eq!(
            run.return_value().await.unwrap(),
            serde_json::json!("indexed")
        );
    }
}

#[tokio::test]
async fn legacy_import_refuses_unconfirmed_operations_without_changing_evidence() {
    for store in [
        Arc::new(MemoryStore::new()) as SharedStore,
        Arc::new(SqliteStore::in_memory().await.unwrap()) as SharedStore,
    ] {
        let log = log(store.clone(), "legacy-import");
        let original = binding("legacy-import", "unknown-lease");
        log.append(Record::Begin {
            binding: original.clone(),
        })
        .await
        .unwrap();
        let before = log.writable.read_chunks(0, 16).await.unwrap().chunks;
        assert!(
            verify_legacy_boundary(store.clone(), "legacy-import")
                .await
                .is_err()
        );
        assert_eq!(
            log.writable.read_chunks(0, 16).await.unwrap().chunks,
            before
        );
        assert!(
            store
                .load_session_cursor("legacy-import")
                .await
                .unwrap()
                .is_none()
        );
        log.append(Record::Acknowledge { binding: original })
            .await
            .unwrap();
        verify_legacy_boundary(store, "legacy-import")
            .await
            .unwrap();
    }
}
