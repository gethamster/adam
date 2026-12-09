//! Actual SessionTurn gate + real Harness/Session sink, paid Finish, and independent SQLite replay.
use super::*;
use crate::session::event_sink::{
    NoSessionEventSinkExtensions, SessionEventSinkInput, create_session_event_sink,
};
use crate::session::turn_step_result::resolve_session_step_result;
use adam_channel::ChannelAdapter;
use adam_context::keys::{AUTH_KEY, SESSION_ID_KEY, SESSION_KEY, Session};
use adam_context::{ContextContainer, share};
use adam_harness::types::{HarnessToolMap, SessionAgent, StepInput};
use adam_harness::{HarnessSession, ToolLoopHarness, ToolLoopHarnessConfig};
use adam_model::{FinishReason, LanguageModel, ModelRequest, ModelStream, ModelStreamPart};
use adam_protocol::{
    DeliverHookPayload, DeliverPayload, ModelMessage, RunMode, SessionAuth, SessionTurn,
    UserContent,
};
use adam_workflow::{
    Engine, EngineConfig, EventData, SqliteStore, StartOptions, WorkflowRegistry, WorldStore,
};
use std::sync::atomic::{AtomicUsize, Ordering};

#[path = "../../../tests/support/observed_store.rs"]
#[allow(dead_code)]
mod observed_store;

struct PaidModel {
    calls: AtomicUsize,
}
impl LanguageModel for PaidModel {
    fn provider(&self) -> &str {
        "fixture"
    }
    fn model_id(&self) -> &str {
        "paid-writer-retry"
    }
    fn is_mock(&self) -> bool {
        true
    }
    fn stream(
        &self,
        _request: ModelRequest,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<ModelStream>> {
        let n = self.calls.fetch_add(1, Ordering::SeqCst) as u64 + 1;
        Box::pin(async move {
            let parts = vec![
                ModelStreamPart::TextStart {
                    id: "reply".into(),
                    provider_metadata: None,
                },
                ModelStreamPart::TextDelta {
                    id: "reply".into(),
                    delta: "A paid reply, retained once.".into(),
                },
                ModelStreamPart::TextEnd {
                    id: "reply".into(),
                    provider_metadata: None,
                },
                ModelStreamPart::Finish {
                    finish_reason: FinishReason::Stop,
                    usage: adam_model::ModelUsage {
                        input_tokens: n * 10,
                        output_tokens: n * 2,
                        ..Default::default()
                    },
                    provider_metadata: Some(
                        serde_json::json!({"gateway":{"cost":n as f64/8.0}})
                            .as_object()
                            .unwrap()
                            .clone(),
                    ),
                },
            ];
            Ok(Box::pin(futures::stream::iter(parts.into_iter().map(Ok))) as ModelStream)
        })
    }
}

fn actor() -> adam_protocol::SessionAuthContext {
    serde_json::from_value(
        serde_json::json!({"attributes":{},"authenticator":"fixture",
        "issuer":"fixture","principalId":"alice","principalType":"user"}),
    )
    .unwrap()
}

fn session(id: &str, summary: bool) -> HarnessSession {
    let mut session = HarnessSession {
        session_id: id.into(),
        continuation_token: format!("http:{id}"),
        agent: SessionAgent {
            model_reference: Some(adam_context::keys::RuntimeModelReference {
                model: adam_compiler::manifest::CompiledRuntimeModelReference {
                    id: "paid-writer-retry".into(),
                    routing: adam_definitions::ModelRouting::External {
                        provider: "fixture".into(),
                    },
                    context_window_tokens: Some(200_000),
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
    if summary {
        session.history = vec![
            ModelMessage::user_text("Earlier notes"),
            ModelMessage::assistant_text("Earlier work"),
        ]
        .into();
        session.compaction.last_known_input_tokens = Some(150_000);
        session.compaction.last_known_prompt_message_count = Some(session.history.len());
        session.compaction.recent_window_size = 1;
        session.compaction.threshold = 100_000;
    }
    session
}

fn registry(
    model: Arc<PaidModel>,
    effects: Arc<AtomicUsize>,
    summary: bool,
    lag: bool,
) -> WorkflowRegistry {
    let registry = WorkflowRegistry::new();
    registry.register_fn("workflow//paid-handoff//session",move |ctx,_| {
        let (model,effects)=(model.clone(),effects.clone());
        Box::pin(async move {
            // This real durable workflow outcome is memoized before the SessionTurn retry.
            ctx.step("memoized-workflow",serde_json::Value::Null,move |_,_| {
                let effects=effects.clone();
                async move { effects.fetch_add(1,Ordering::SeqCst); Ok(serde_json::json!("once")) }
            }).await?;
            let run=ctx.run_id();
            let initial=session(&run,summary);
            let writable=ctx.writable(None);
            let mut deps=TurnStepDependencies::new(writable.clone());
            deps.step_runner=Some(Arc::new(move |input| {
                let (model,writable,initial)=(model.clone(),writable.clone(),initial.clone());
                Box::pin(async move {
                    let mut session=initial.clone();
                    // The gate's usage-only adoption is authoritative for this exact input.
                    let durable=crate::durable_session_store::read_durable_session(&input.session_state)?;
                    session.state=durable.state;
                    let delivery=input.input.as_ref().unwrap().delivery.as_ref().unwrap();
                    assert_eq!(delivery.auth,Some(Some(actor())));
                    assert_eq!(delivery.payloads[0].message,Some(UserContent::text("original input")));
                    let mut context=ContextContainer::new();
                    context.set(&AUTH_KEY,Some(actor()));
                    context.set(&SESSION_ID_KEY,session.session_id.clone());
                    context.set_virtual_context(&SESSION_KEY,Session {
                        auth:SessionAuth{current:Some(actor()),initiator:Some(actor())},parent:None,
                        session_id:session.session_id.clone(),turn:SessionTurn{id:"origin".into(),sequence:0},
                    });
                    let context=share(context);
                    let sink=create_session_event_sink(SessionEventSinkInput {
                        adapter:ChannelAdapter::bare("paid-writer"),ctx:context.clone(),agent_id:"paid".into(),agent_name:None,
                        hook_registry:Arc::new(adam_runtime::hook_registry::create_runtime_hook_registry(&[])),
                        session_writable:writable,session_id:session.session_id.clone(),
                        extensions:Arc::new(NoSessionEventSinkExtensions),is_first_turn:true,
                    });
                    let shared=model as adam_model::SharedModel;
                    let mut config=ToolLoopHarnessConfig::new(RunMode::Conversation,HarnessToolMap::new(),Arc::new(move |_,_| {
                        let model=shared.clone();Box::pin(async move{Ok(model)})
                    }));
                    config.abort=input.abort.clone();
                    config.handle_event=Some(sink.handle_event.clone());
                    let outcome=adam_context::scoped(context,ToolLoopHarness::new(config).run_step(session,Some(StepInput {
                        message:delivery.payloads[0].message.clone(),..Default::default()
                    }))).await;
                    if let Err(error)=&outcome {
                        assert!(adam_harness::session_stream_write_error::find_session_stream_write_error(error).is_some());
                        assert!(!input.abort.as_ref().is_some_and(CancelToken::is_cancelled));
                    }
                    let result=outcome.map_err(|error|SessionError::from_box(Box::new(error)))?;
                    resolve_session_step_result(&result,input.serialized_context.clone(),RunMode::Conversation,&input.serialized_context)
                })
            }));
            let execution=SessionExecution {
                capabilities:None,ctx:ctx.clone(),inbox:SessionInbox::new(ctx.clone(),run.clone()),
                mode:RunMode::Conversation,session_id:run.clone(),children:Arc::new(crate::child_session_runtime::RootOnlyChildSessionRuntime),deps,
            };
            let input=TurnStepInput {
                abort:Some(CancelToken::new()),steering:None,serialized_context:Default::default(),
                session_state:crate::durable_session_store::create_durable_session_state(&session(&run,summary)),
                input:Some(TurnStepPayload::delivery(DeliverHookPayload {
                    auth:Some(Some(actor())),payloads:vec![DeliverPayload{message:Some(UserContent::text("original input")),..Default::default()}],..Default::default()
                })),
            };
            let (result,source)=execution.run_turn_step(input).await.map_err(|error|adam_workflow::WorkflowError::failed(error.to_string()))?;
            assert_eq!(source.output,serde_json::to_value(&result).unwrap());
            if lag { ctx.sleep(chrono::Duration::seconds(60)).await?; }
            Ok(serde_json::to_value(result).unwrap())
        })
    });
    registry
}

// Native test host waits/Engine retries; never workflow-body sleeps.
#[allow(clippy::disallowed_methods)]
#[derive(Clone, Copy, PartialEq)]
enum Restart {
    None,
    BeforeRetryRecord,
    BeforeCursorAdoption,
}

async fn paid_case(failures: usize, summary: bool, restart: Restart) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("paid.sqlite");
    let clock = Arc::new(adam_workflow::ManualClock::new(chrono::Utc::now()));
    let store = Arc::new(
        SqliteStore::open(&path)
            .await
            .unwrap()
            .with_clock(clock.clone()),
    );
    let observed = observed_store::ObservedStore::new(store.clone());
    let faults = Arc::new(AtomicUsize::new(0));
    let fail = faults.clone();
    observed.observe_stream_writes_with_fault("actual public writer failed", move |entry| {
        entry.token.as_deref() == Some("default")
            && entry
                .payload
                .as_ref()
                .and_then(serde_json::Value::as_array)
                .is_some_and(|chunks| chunks.iter().any(|event| event["type"] == "step.completed"))
            && fail.fetch_add(1, Ordering::SeqCst) < failures
    });
    let model = Arc::new(PaidModel {
        calls: AtomicUsize::new(0),
    });
    let effects = Arc::new(AtomicUsize::new(0));
    if restart == Restart::BeforeRetryRecord {
        observed.fail_when("process lost before retry record", |entry| {
            entry.kind == "step_retrying"
        });
    }
    let engine = Engine::with_clock(
        observed.clone(),
        registry(
            model.clone(),
            effects.clone(),
            summary,
            restart == Restart::BeforeCursorAdoption,
        ),
        EngineConfig {
            step_retry_delay: if restart == Restart::BeforeRetryRecord {
                std::time::Duration::from_secs(3600)
            } else {
                std::time::Duration::from_millis(1)
            },
            ..EngineConfig::for_deployment("paid-handoff")
        },
        clock.clone(),
    );
    let run = engine
        .start(
            "workflow//paid-handoff//session",
            serde_json::Value::Null,
            StartOptions::default(),
        )
        .await
        .unwrap();
    match restart {
        Restart::None => {
            tokio::time::timeout(
                std::time::Duration::from_secs(15),
                engine.drive(run.run_id()),
            )
            .await
            .unwrap()
            .unwrap();
        }
        Restart::BeforeRetryRecord => {
            let running = engine.clone();
            let id = run.run_id().to_string();
            let task = tokio::spawn(async move { running.drive(&id).await });
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                while !observed
                    .log()
                    .iter()
                    .any(|event| event.kind == "step_retrying" && event.faulted)
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
            let events = adam_workflow::load_all_events(store.as_ref(), run.run_id())
                .await
                .unwrap();
            assert!(
                !events
                    .iter()
                    .any(|event| matches!(&event.data, EventData::StepRetrying { .. }))
            );
        }
        Restart::BeforeCursorAdoption => {
            engine.execute_once(run.run_id()).await.unwrap();
            let events = adam_workflow::load_all_events(store.as_ref(), run.run_id())
                .await
                .unwrap();
            assert!(events.iter().any(|event| matches!(&event.data, EventData::StepCompleted { step_name, .. } if step_name.as_deref() == Some("turnStep"))));
            assert!(
                !store
                    .get_run(run.run_id())
                    .await
                    .unwrap()
                    .status
                    .is_terminal()
            );
        }
    }
    let id = run.run_id().to_string();
    drop(run);
    drop(engine);
    drop(observed);
    store.pool().close().await;
    drop(store);
    // Independent connection/Engine sees the actual stored checkpoint, not an AppliedSession Arc.
    clock.advance(chrono::Duration::hours(2));
    let reopened = Arc::new(
        SqliteStore::open(&path)
            .await
            .unwrap()
            .with_clock(clock.clone()),
    );
    if restart != Restart::None {
        let recovery = Engine::with_clock(
            reopened.clone(),
            registry(
                model.clone(),
                effects.clone(),
                summary,
                restart == Restart::BeforeCursorAdoption,
            ),
            EngineConfig::for_deployment("paid-handoff"),
            clock.clone(),
        );
        tokio::time::timeout(std::time::Duration::from_secs(15), recovery.drive(&id))
            .await
            .unwrap()
            .unwrap();
        drop(recovery);
    }
    let independently_read = SqliteStore::open(&path).await.unwrap();
    let record = independently_read.get_run(&id).await.unwrap();
    independently_read.pool().close().await;
    assert_eq!(
        record.status,
        adam_workflow::RunStatus::Completed,
        "{:?}",
        record.error
    );
    let result: DurableStepResult = serde_json::from_value(record.output.unwrap()).unwrap();
    let state =
        crate::durable_session_store::read_durable_session(&result.fields.session_state).unwrap();
    let usage = adam_harness::turn_tag_state::get_turn_usage_state(state.state.as_ref()).unwrap();
    let calls = (failures + 1) * if summary { 2 } else { 1 };
    let n = (calls * (calls + 1) / 2) as u64;
    assert_eq!(usage.session.input_tokens, n * 10);
    assert_eq!(usage.session.output_tokens, n * 2);
    assert_eq!(usage.session.cost_usd, n as f64 / 8.0);
    assert_eq!(model.calls.load(Ordering::SeqCst), calls);
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    let events = adam_workflow::load_all_events(reopened.as_ref(), &id)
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
    assert_eq!(starts, (1..=failures as u32 + 1).collect::<Vec<_>>());
    let fresh = Engine::new(
        reopened.clone(),
        registry(
            model.clone(),
            effects.clone(),
            summary,
            restart == Restart::BeforeCursorAdoption,
        ),
        EngineConfig::for_deployment("paid-handoff"),
    );
    fresh.execute_once(&id).await.unwrap();
    assert_eq!(model.calls.load(Ordering::SeqCst), calls);
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    drop(fresh);
    reopened.pool().close().await;
}

#[tokio::test]
async fn paid_handoff_session_turn_paid_finish_survives_sqlite_retry_30_6_0375() {
    paid_case(1, false, Restart::None).await;
}
#[tokio::test]
async fn paid_handoff_session_turn_multiple_failures_do_not_reexport_prior_spend() {
    paid_case(2, false, Restart::None).await;
}
#[tokio::test]
async fn paid_handoff_session_turn_collects_summary_and_ordinary_calls_before_failure() {
    paid_case(1, true, Restart::None).await;
}

#[tokio::test]
async fn paid_handoff_reopens_after_handoff_before_retry_record_using_actual_started_attempt() {
    paid_case(1, false, Restart::BeforeRetryRecord).await;
}
#[tokio::test]
async fn paid_handoff_success_is_memoized_before_cursor_adoption_without_reapplying_receipts() {
    paid_case(1, false, Restart::BeforeCursorAdoption).await;
}
