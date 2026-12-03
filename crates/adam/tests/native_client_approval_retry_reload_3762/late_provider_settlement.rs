//! Real Session sink/ToolLoop provider calls survive later responses and cold SQLite ownership.
use super::delivery_outcomes::{chunks as raw, native};
use super::*;
use adam_channel::adapter::{AdapterBehavior, ChannelAdapter};
use adam_channel::adapter_context::AdapterContext;
use adam_context::ContextReaderExt;
use adam_context::keys::SESSION_ID_KEY;
use adam_definitions::BoxFuture;
use adam_definitions::agent::{AgentDefinition, Experimental, WorkflowConfig, WorkflowRetention};
use adam_model::{
    FinishReason, LanguageModel, ModelRequest, ModelResult, ModelStream, ModelStreamPart,
    ModelUsage,
};
use adam_protocol::StreamEventBody;
use adam_session::session::turn_step_types::DurableStepResult;
use adam_workflow::{EventData, PUBLICATION_RECEIPTS_STREAM, SessionJournalRecord, WorldStore};
use std::collections::BTreeMap;
use std::sync::atomic::AtomicBool;
const PROVIDER_ID: &str = "provider-P";
const PROVIDER_TOOL: &str = "web_search";
const LOCAL_TOOL: &str = "counted_local";
#[derive(Clone, Copy, Debug, Default)]
enum Case {
    #[default]
    Success,
    Error,
    RetrySuccess,
    RetryError,
    ColdPending,
    HookAbandoned,
    Collision,
    Fresh,
    Abandoned,
    OldBaseline,
    UnsupportedStore,
    LostAck,
    CheckpointFailed,
}
#[derive(Default)]
struct Trace {
    calls: usize,
    paid_input: u64,
    paid_output: u64,
}
#[derive(Default)]
struct Scenario {
    case: Case,
    traces: Mutex<BTreeMap<String, Trace>>,
    callback_events: Mutex<Vec<Value>>,
    lookups: Mutex<Vec<Value>>,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    hook_once: AtomicBool,
    fault: Mutex<Option<Arc<adam_workflow::testing::ChaosStore>>>,
}
impl Scenario {
    fn new(case: Case) -> Arc<Self> {
        Arc::new(Self {
            case,
            ..Default::default()
        })
    }
    fn trace(&self, id: &str) -> (usize, u64, u64) {
        let traces = self.traces.lock().unwrap();
        let t = &traces[id];
        (t.calls, t.paid_input, t.paid_output)
    }
}
#[path = "late_provider_settlement/model.rs"]
mod model;
use model::Model;

struct Adapter(Arc<Scenario>);
impl AdapterBehavior for Adapter {
    fn event_types(&self) -> Vec<&'static str> {
        vec!["actions.requested", "action.result"]
    }
    fn on_event<'a>(
        &'a self,
        event: &'a StreamEventBody,
        ctx: &'a AdapterContext,
    ) -> adam_channel::BoxFuture<'a, Result<(), adam_channel::BoxError>> {
        Box::pin(async move {
            self.0
                .callback_events
                .lock()
                .unwrap()
                .push(json!({"sessionId":ctx.session.id(),"event":event}));
            Ok(())
        })
    }
}
/// The system clock, except that the harness's pauses between reissues of a failed model call
/// end at once. A late result nobody owns is reissued five times (2 to 32 s apart, about a
/// minute) before it settles as unknown; these tests check that settlement, not the pauses.
struct InstantPauses;

impl adam_harness::HarnessClock for InstantPauses {
    fn now_ms(&self) -> u64 {
        adam_harness::SystemClock.now_ms()
    }
    fn sleep(&self, _ms: u64) -> adam_definitions::BoxFuture<'static, ()> {
        Box::pin(async {})
    }
    fn random_unit(&self) -> f64 {
        adam_harness::SystemClock.random_unit()
    }
}

async fn fixture(state: Arc<Scenario>, directory: Option<tempfile::TempDir>) -> Fixture {
    adam_session::install_default_harness_clock(Arc::new(InstantPauses));
    let adapter = ChannelAdapter::new(
        "native-late-provider-fixture",
        None,
        Arc::new(Adapter(state.clone())),
    );
    let declared = adapter.clone();
    let unbound =
        directory.is_none() && matches!(state.case, Case::OldBaseline | Case::UnsupportedStore);
    Fixture::start_with_routes_and_adapter(move |app,observed| {
        let effect=observed.clone();
        let local=ToolDefinition::new("One actual controlled local effect",json!({"type":"object","properties":{"query":{"type":"string"}},"required":["query"],"additionalProperties":false}).as_object().unwrap().clone(),
            Arc::new(move |input,_| {let effect=effect.clone();Box::pin(async move {assert_eq!(input,json!({"query":"original native input"}));effect.effects.fetch_add(1,Ordering::SeqCst);Ok(ToolOutcome::Value(json!({"local":"committed once"})))})}));
        let model=Arc::new(Model(state.clone())) as SharedModel;
        let mut app=app.with_model(model).with_tool(LOCAL_TOOL,local);
        let agent=AgentDefinition {experimental:Some(Experimental {workflow:Some(WorkflowConfig {retention:Some(WorkflowRetention::Default),..Default::default()})}),..AgentDefinition::new(app.model.clone())};
        app=app.with_agent(agent);
        let original=routes(true)[0].definition.as_ref().unwrap().clone();
        let authored=Arc::new(adam_channel::compiled_channel::CompiledChannel::new(original.routes.clone(),declared.clone(),original.cors.clone(),original.receive.clone(),original.turn_policy));
        app=app.with_module(adam_compiler::source_graph::ProgrammaticAgentModule::default_export("channels/late-provider-fixture.rs",move ||Ok(adam_definitions::Export::Channel(authored.clone()))));
        if unbound {
            let original=app.store_wrapper.take().unwrap();
            app=app.with_store(move |inner|Arc::new(adam_workflow::testing::ChaosStore::new(original(inner),usize::MAX,adam_workflow::testing::ChaosMode::BeforeCommit).without_atomic_publication()));
        }
        if matches!(state.case,Case::LostAck|Case::CheckpointFailed) {
            let original=app.store_wrapper.take().unwrap();let faults=state.clone();
            app=app.with_store(move |inner| {
                let late=matches!(faults.case,Case::LostAck);
                let mode=if late {adam_workflow::testing::ChaosMode::AfterCommit} else {adam_workflow::testing::ChaosMode::BeforeCommit};
                let store=adam_workflow::testing::ChaosStore::new(original(inner),usize::MAX,mode);
                let store=if late {store.with_stream_event_failures("default","action.result",1)} else {store};
                let store=Arc::new(store);*faults.fault.lock().unwrap()=Some(store.clone());store
            });
        }
        let hooks=state.clone();
        let hook=Arc::new(adam_definitions::hook::HookDefinition {events:std::collections::BTreeMap::from([(
            adam_definitions::hook::HookEventKey::Event("action.result"),Arc::new(move |event:adam_protocol::StreamEvent,ctx:adam_definitions::hook::HookContext| {
                let state=hooks.clone();Box::pin(async move {
                    let value=serde_json::to_value(&event).unwrap();
                    if matches!(state.case,Case::CheckpointFailed) && value["data"]["result"]["callId"]==PROVIDER_ID && !state.hook_once.swap(true,Ordering::SeqCst) {
                        let fault=state.fault.lock().unwrap().as_ref().unwrap().clone();
                        fault.arm_event_failure(&ctx.session.session().id,adam_workflow::EventType::StepCompleted,1);
                    }
                    if matches!(state.case,Case::HookAbandoned) && value["data"]["result"]["callId"]==PROVIDER_ID && !state.hook_once.swap(true,Ordering::SeqCst) {
                        state.entered.notify_one();
                        state.release.notified().await;
                        return Err(Box::new(std::io::Error::other("actual authored late provider action.result hook failed")) as adam_definitions::BoxError);
                    }
                    Ok(())
                }) as adam_definitions::BoxFuture<'static,Result<(),adam_definitions::BoxError>>
            }) as adam_definitions::hook::HookHandler)])});
        app.with_module(adam_compiler::source_graph::ProgrammaticAgentModule::default_export("hooks/late_provider_result.rs",move ||Ok(adam_definitions::Export::Hook(hook.clone()))))
    },true,directory.or_else(||Some(tempfile::tempdir().unwrap())),Some(adapter)).await
}
async fn records(fixture: &Fixture, id: &str) -> Vec<SessionJournalRecord> {
    raw(fixture, id, PUBLICATION_RECEIPTS_STREAM)
        .await
        .iter()
        .enumerate()
        .map(|(index, bytes)| SessionJournalRecord::decode(bytes, index as u64).unwrap())
        .collect()
}
fn http() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap()
}
async fn create(fixture: &Fixture, modern: bool, message: &str) -> String {
    let http = http();
    let mut request = http
        .post(format!("{}/eve/v1/session", fixture.host))
        .header(HEADER, "alice")
        .json(&json!({"message":message}));
    if modern {
        request = request.header("x-eve-stream-version", "27");
    }
    let response = bounded(request.send()).await.unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::ACCEPTED);
    if modern {
        assert_eq!(response.headers()["x-eve-stream-version"], "27");
    }
    let body: Value = response.json().await.unwrap();
    let id = body["sessionId"].as_str().unwrap().to_string();
    super::end_control::owner_is_alice(fixture, &id).await;
    let url = format!("{}/eve/v1/session/{id}/stream?follow=false", fixture.host);
    let stream = bounded(http.get(url).header(HEADER, "alice").send())
        .await
        .unwrap();
    assert_eq!(stream.headers()["x-eve-stream-version"], "25");
    id
}
/// Reads strict owned publications, including records written by failed/abandoned attempts.
async fn calls(fixture: &Fixture, id: &str) -> Vec<Value> {
    let records = records(fixture, id).await;
    let steps = fixture.database.list_steps(id).await.unwrap();
    let native = native(fixture, id).await;
    let bindings: Vec<_> = records
        .iter()
        .filter_map(|record| match record {
            SessionJournalRecord::Publication(record) => Some((
                record,
                serde_json::from_slice::<Value>(&record.binding).unwrap(),
            )),
            _ => None,
        })
        .collect();
    let mut output = Vec::new();
    for (record, binding) in &bindings {
        assert_eq!(binding["run_id"], id);
        assert_eq!(binding["publisher_step_id"], record.key.step_id);
        let publisher = steps
            .iter()
            .find(|step| step.step_id == record.key.step_id)
            .unwrap();
        assert_eq!(binding["original_input"], publisher.input);
        let detail = &binding["detail"];
        let Some(provider) = detail["calls"]["provider"].as_array() else {
            continue;
        };
        for descriptor in provider {
            let owner = &descriptor["owner"];
            let source = &descriptor["source"];
            assert_eq!(owner["runId"], id);
            assert_eq!(source["request"]["toolName"], PROVIDER_TOOL);
            assert!(source["request"].get("parentCallId").is_none());
            let step = owner["stepId"].as_str().unwrap();
            let attempt = owner["attempt"].as_u64().unwrap();
            assert!(native.iter().any(|event| event.correlation_id.as_deref()==Some(step)
                && matches!(&event.data,EventData::StepStarted {attempt:Some(actual),..} if u64::from(*actual)==attempt)));
            let mut position = None;
            for (append, range) in record.appends.iter().zip(&record.receipt.ranges) {
                assert_eq!(append.name, range.name);
                assert_eq!(append.chunks.len() as u64, range.chunk_count);
                if range.chunk_count > 0 {
                    let actual = raw(fixture, id, &range.name).await;
                    let start = range.first_index as usize;
                    let end = start + range.chunk_count as usize;
                    assert_eq!(
                        actual[start..end]
                            .iter()
                            .map(|bytes| bytes.to_vec())
                            .collect::<Vec<_>>(),
                        append.chunks
                    );
                    if range.name == "default" {
                        assert_eq!(range.chunk_count, 1);
                        assert_eq!(
                            serde_json::from_slice::<Value>(&actual[start]).unwrap(),
                            detail["event"]
                        );
                        position = Some(range.first_index);
                    }
                }
            }
            assert!(position.is_some() || detail["kind"] == "call-suppressed");
            let acknowledged = bindings.iter().any(|(_, ack)| {
                ack["detail"]["kind"] == "call-acknowledged"
                    && ack["detail"]["owner"]["runId"] == id
                    && ack["detail"]["owner"]["stepId"] == record.key.step_id
                    && ack["detail"]["owner"]["attempt"] == record.receipt.committed_attempt
                    && ack["detail"]["ordinal"] == record.key.ordinal
            });
            output.push(json!({"source":source,"owner":owner,"original":detail["calls"]["original"],"event":detail["event"],
                "publisher":record.key.step_id,"attempt":record.receipt.committed_attempt,"ordinal":record.key.ordinal,"position":position,"acknowledged":acknowledged}));
        }
    }
    eprintln!(
        "late_provider_private={}",
        json!({"sessionId":id,"nativeEvents":native,"records":records,"calls":output})
    );
    output
}
fn assert_pair(rows: &[Value], settled: bool, error: bool) -> Value {
    let introduced: Vec<_> = rows
        .iter()
        .filter(|row| row["original"]["kind"] == "requested")
        .collect();
    let terminals: Vec<_> = rows
        .iter()
        .filter(|row| row["original"]["kind"] == "result")
        .collect();
    assert_eq!(introduced.len(), 1);
    assert_eq!(terminals.len(), usize::from(settled));
    let original = introduced[0];
    let source = &original["source"];
    assert_eq!(
        source["request"]["input"],
        json!({"query":"original native input"})
    );
    assert!(
        original["original"]["actions"]
            .as_array()
            .unwrap()
            .contains(&source["request"])
    );
    if let Some(terminal) = terminals.first() {
        assert_eq!(terminal["owner"], original["owner"]);
        assert_eq!(terminal["source"], *source);
        for key in ["sequence", "stepIndex", "turnId"] {
            assert_eq!(terminal["original"][key], source[key]);
            assert_eq!(terminal["event"]["data"][key], source[key]);
        }
        assert_eq!(
            terminal["original"]["result"]["callId"],
            source["request"]["callId"]
        );
        assert_eq!(terminal["original"]["result"]["toolName"], PROVIDER_TOOL);
        assert_eq!(
            terminal["event"]["data"]["status"],
            if error { "failed" } else { "completed" }
        );
    }
    source.clone()
}
#[expect(
    clippy::disallowed_methods,
    reason = "a cold native owner may recover through its real 30-second lease; no owner/clock rewrite"
)]
async fn park(fixture: &Fixture, id: &str, after: u64) -> Value {
    tokio::time::timeout(Duration::from_secs(65), async {
        loop {
            for event in native(fixture, id).await.into_iter().rev() {
                if event.slot <= after {
                    continue;
                }
                if let EventData::StepCompleted { result, .. } = event.data
                    && let Ok(durable) = serde_json::from_value::<DurableStepResult>(result.clone())
                    && durable.is_park()
                {
                    return result;
                }
            }
            crate::poll_pause().await;
        }
    })
    .await
    .expect("actual native settled checkpoint")
}
fn paid(checkpoint: &Value, state: &Scenario, id: &str) {
    let (_, input, output) = state.trace(id);
    let usage = &checkpoint["sessionState"]["snapshot"]["session"]["state"]["eve.harness.turnUsage"]
        ["session"];
    assert_eq!(usage["inputTokens"], input);
    assert_eq!(usage["outputTokens"], output);
}
async fn send(fixture: &Fixture, id: &str, message: &str) {
    let response = bounded(
        http()
            .post(format!("{}/eve/v1/session/{id}", fixture.host))
            .header(HEADER, "alice")
            .json(&json!({"message":message}))
            .send(),
    )
    .await
    .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::ACCEPTED);
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["sessionId"], id);
}
async fn end(fixture: &Fixture, id: &str) {
    let response = bounded(
        http()
            .post(format!("{}/eve/v1/session/{id}/end", fixture.host))
            .header(HEADER, "alice")
            .json(&json!({}))
            .send(),
    )
    .await
    .unwrap();
    assert!(response.status().is_success());
    super::end_control::terminal(fixture, id).await;
}
async fn reopen(mut host: Fixture, state: Arc<Scenario>) -> Fixture {
    let directory = host._directory.take().unwrap();
    host.close().await;
    fixture(state, Some(directory)).await
}
fn callback_count(state: &Scenario, id: &str, source: &Value, kind: &str) -> usize {
    state
        .callback_events
        .lock()
        .unwrap()
        .iter()
        .filter(|entry| {
            entry["sessionId"] == id
                && entry["event"]["type"] == kind
                && if kind == "actions.requested" {
                    entry["event"]["data"]["actions"]
                        .as_array()
                        .unwrap()
                        .contains(&source["request"])
                } else {
                    entry["event"]["data"]["result"]["callId"] == source["request"]["callId"]
                }
        })
        .count()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_late_success_error_retry_and_abandonment_keep_one_original_owner_in_25_and_27() {
    for modern in [false, true] {
        for case in [
            Case::Success,
            Case::Error,
            Case::RetrySuccess,
            Case::RetryError,
            Case::Abandoned,
            Case::Collision,
        ] {
            let state = Scenario::new(case);
            let host = fixture(state.clone(), None).await;
            let id = create(&host, modern, "CASE:LATE").await;
            eprintln!("late_provider_scenario={case:?} modern={modern} session={id}");
            let checkpoint = park(&host, &id, 0).await;
            paid(&checkpoint, &state, &id);
            let retried = matches!(case, Case::RetrySuccess | Case::RetryError);
            assert_eq!(state.trace(&id).0, 2 + usize::from(retried));
            let error = matches!(
                case,
                Case::Error | Case::RetryError | Case::Abandoned | Case::Collision
            );
            let rows = calls(&host, &id).await;
            let source = assert_pair(&rows, true, error);
            assert_eq!(callback_count(&state, &id, &source, "actions.requested"), 1);
            assert_eq!(callback_count(&state, &id, &source, "action.result"), 1);
            assert!(rows.iter().all(|row| row["acknowledged"] == true));
            assert_eq!(
                host.observed.effects.load(Ordering::SeqCst),
                usize::from(!matches!(case, Case::Collision))
            );
            if matches!(case, Case::Abandoned) {
                model::assert_local_result_checkpoint_once(&host, &id).await;
            }
            if matches!(case, Case::Collision) {
                model::assert_no_local_operation(&checkpoint);
            }
            if matches!(case, Case::Abandoned | Case::Collision) {
                assert!(rows.iter().any(|row| row["original"]["kind"] == "result"
                    && row.to_string().contains("MODEL_CALL_ATTEMPT_ABANDONED")));
            }
            {
                let lookups = state.lookups.lock().unwrap();
                let preparation = lookups
                    .iter()
                    .find(|read| read["sessionId"] == id && read["modelCall"] == 0)
                    .expect("the actual first model preparation lookup");
                // The driver has no Session sink task-local. Native ownership is proved
                // by the actual parent publications, not by this ambient observer.
                assert_eq!(preparation["lookup"]["state"], "unavailable");
                assert!(
                    lookups
                        .iter()
                        .filter(|read| read["sessionId"] == id)
                        .all(|read| read["lookup"]["state"] == "unavailable")
                );
            }
            if matches!(case, Case::Success) {
                let before = calls(&host, &id).await;
                let foreign = create(&host, modern, "FOREIGN-LATE-ONLY").await;
                let refused = park(&host, &foreign, 0).await;
                assert_eq!(refused["settled"]["isError"], true);
                assert!(
                    refused["settled"]["output"]
                        .as_str()
                        .unwrap()
                        .contains("unknown or ambiguous")
                );
                let foreign_rows = calls(&host, &foreign).await;
                assert!(
                    foreign_rows.is_empty(),
                    "a foreign result has no introduced owner"
                );
                assert!(
                    state
                        .callback_events
                        .lock()
                        .unwrap()
                        .iter()
                        .all(|entry| entry["sessionId"] != foreign)
                );
                assert_eq!(calls(&host, &id).await, before);
                assert_eq!(host.observed.effects.load(Ordering::SeqCst), 1);
                end(&host, &foreign).await;
            }
            end(&host, &id).await;
            if matches!(case, Case::Success) {
                let before = calls(&host, &id).await;
                let host = reopen(host, state.clone()).await;
                assert_eq!(calls(&host, &id).await, before);
                assert_eq!(host.observed.effects.load(Ordering::SeqCst), 0);
                host.close().await;
            } else {
                host.close().await;
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cold_pending_and_physical_terminal_before_abandoned_checkpoint_are_reconstructed_from_private_bytes()
 {
    for case in [Case::ColdPending, Case::HookAbandoned] {
        let state = Scenario::new(case);
        let host = fixture(state.clone(), None).await;
        let id = create(&host, false, "CASE:COLD").await;
        if matches!(case, Case::ColdPending) {
            let checkpoint = park(&host, &id, 0).await;
            paid(&checkpoint, &state, &id);
        } else {
            bounded(state.entered.notified()).await;
        }
        let rows = calls(&host, &id).await;
        let source = assert_pair(&rows, matches!(case, Case::HookAbandoned), false);
        let events = native(&host, &id).await;
        let steps = host.database.list_steps(&id).await.unwrap();
        let introducing = rows[0]["owner"]["stepId"].as_str().unwrap();
        assert!(steps.iter().any(|step| step.step_id == introducing
            && step.status == adam_workflow::StepStatus::Completed));
        if matches!(case, Case::HookAbandoned) {
            let terminal = rows
                .iter()
                .find(|row| row["original"]["kind"] == "result")
                .unwrap();
            assert_eq!(terminal["acknowledged"], false);
            assert!(!events.iter().any(|event| event.correlation_id.as_deref()
                == terminal["publisher"].as_str()
                && matches!(event.data, EventData::StepCompleted { .. })));
            // Finish is actually read while the authored result callback holds its ACK.
            bounded(async {
                while state.trace(&id).1 < 15 {
                    crate::poll_pause().await;
                }
            })
            .await;
            state.release.notify_one();
            let checkpoint = park(&host, &id, 0).await;
            paid(&checkpoint, &state, &id);
        }
        assert_eq!(
            host.observed.effects.load(Ordering::SeqCst),
            usize::from(matches!(case, Case::HookAbandoned))
        );
        let trace_before_cold = state.trace(&id);
        let before_cold = calls(&host, &id).await;
        let host = reopen(host, state.clone()).await;
        assert_eq!(calls(&host, &id).await, before_cold);
        assert_eq!(state.trace(&id), trace_before_cold);
        assert_eq!(host.observed.effects.load(Ordering::SeqCst), 0);
        let cut = native(&host, &id).await.last().unwrap().slot;
        send(
            &host,
            &id,
            "COMPLETE-COLD-PENDING-OR-REPEAT-ORIGINAL-TERMINAL",
        )
        .await;
        let checkpoint = park(&host, &id, cut).await;
        paid(&checkpoint, &state, &id);
        assert_eq!(state.trace(&id).0, trace_before_cold.0 + 1);
        let after = calls(&host, &id).await;
        assert_eq!(assert_pair(&after, true, false), source);
        assert_eq!(callback_count(&state, &id, &source, "actions.requested"), 1);
        assert_eq!(callback_count(&state, &id, &source, "action.result"), 1);
        assert_eq!(host.observed.effects.load(Ordering::SeqCst), 0);
        if matches!(case, Case::HookAbandoned) {
            assert_eq!(
                after
                    .iter()
                    .find(|row| row["original"]["kind"] == "result")
                    .unwrap()["acknowledged"],
                false
            );
        }
        end(&host, &id).await;
        host.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn settled_fresh_raw_reuse_and_wrong_tool_never_borrow_an_earlier_call_owner() {
    for case in [Case::Success, Case::Fresh] {
        let state = Scenario::new(case);
        let host = fixture(state.clone(), None).await;
        let id = create(&host, false, "CASE:CONTROL").await;
        park(&host, &id, 0).await;
        let rows = calls(&host, &id).await;
        let old = assert_pair(&rows, true, false);
        let cut = native(&host, &id).await.last().unwrap().slot;
        send(
            &host,
            &id,
            if matches!(case, Case::Fresh) {
                "FRESH-RAW-REUSE"
            } else {
                "REPEAT-SETTLED"
            },
        )
        .await;
        let checkpoint = park(&host, &id, cut).await;
        paid(&checkpoint, &state, &id);
        assert_eq!(state.trace(&id).0, 3);
        if matches!(case, Case::Fresh) {
            let pending = calls(&host, &id).await;
            let newer: Vec<_> = pending
                .iter()
                .filter(|row| row["source"]["request"]["callId"] != old["request"]["callId"])
                .cloned()
                .collect();
            assert_pair(&newer, false, false);
            let cut = native(&host, &id).await.last().unwrap().slot;
            send(&host, &id, "COMPLETE-THE-FRESH-PROVIDER-CALL").await;
            let checkpoint = park(&host, &id, cut).await;
            paid(&checkpoint, &state, &id);
            assert_eq!(state.trace(&id).0, 4);
        }
        let after = calls(&host, &id).await;
        if matches!(case, Case::Fresh) {
            let newer: Vec<_> = after
                .iter()
                .filter(|row| row["source"]["request"]["callId"] != old["request"]["callId"])
                .cloned()
                .collect();
            let fresh = assert_pair(&newer, true, false);
            assert_ne!(fresh["request"]["callId"], old["request"]["callId"]);
            assert_ne!(fresh["turnId"], old["turnId"]);
        } else {
            assert_eq!(assert_pair(&after, true, false), old);
            assert_eq!(after, rows);
        }
        assert_eq!(host.observed.effects.load(Ordering::SeqCst), 1);
        end(&host, &id).await;
        host.close().await;
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "actual cold native owner retains its lease; external fixture failure observation"
)]
async fn refused(host: &Fixture, id: &str, _after: u64) {
    tokio::time::timeout(Duration::from_secs(65), async {
        loop {
            let failed = host
                .database
                .list_steps(id)
                .await
                .unwrap()
                .iter()
                .any(|step| {
                    step.status == adam_workflow::StepStatus::Failed
                        || step.output.as_ref().is_some_and(|result| {
                            result["isError"] == true
                                || result["settled"]["isError"] == true
                                || result.to_string().contains("unavailable")
                        })
                });
            if failed
                || host.database.get_run(id).await.unwrap().status
                    == adam_workflow::RunStatus::Failed
            {
                return;
            }
            crate::poll_pause().await;
        }
    })
    .await
    .expect("actual native unavailable late-result failure");
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_actual_uncovered_legacy_baseline_and_an_unsupported_store_report_unavailable() {
    for case in [Case::OldBaseline, Case::UnsupportedStore] {
        let state = Scenario::new(case);
        let host = fixture(state.clone(), None).await;
        let id = create(&host, false, "CASE:UNAVAILABLE").await;
        let host = if matches!(case, Case::OldBaseline) {
            park(&host, &id, 0).await;
            let host = reopen(host, state.clone()).await;
            let cut = native(&host, &id).await.last().unwrap().slot;
            send(&host, &id, "LATE-OLD-BASELINE").await;
            refused(&host, &id, cut).await;
            host
        } else {
            refused(&host, &id, 0).await;
            host
        };
        assert!(
            records(&host, &id)
                .await
                .iter()
                .all(|record| !matches!(record, SessionJournalRecord::NativeStart(_)))
        );
        assert!(
            state
                .lookups
                .lock()
                .unwrap()
                .iter()
                .all(|read| read["lookup"]["state"] == "unavailable")
        );
        assert!(calls(&host, &id).await.is_empty());
        assert_eq!(
            host.observed.effects.load(Ordering::SeqCst),
            usize::from(matches!(case, Case::UnsupportedStore))
        );
        host.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn first_late_provider_result_lost_ack_recovers_one_physical_result_and_handler_ack() {
    for modern in [false, true] {
        let state = Scenario::new(Case::LostAck);
        let host = fixture(state.clone(), None).await;
        let id = create(&host, modern, "PENDING-P-ONLY").await;
        let checkpoint = park(&host, &id, 0).await;
        paid(&checkpoint, &state, &id);
        let pending = calls(&host, &id).await;
        let source = assert_pair(&pending, false, false);
        let fault = state.fault.lock().unwrap().as_ref().unwrap().clone();
        assert_eq!(fault.failures(), 0);
        assert_eq!(state.trace(&id).0, 1);
        assert_eq!(host.observed.effects.load(Ordering::SeqCst), 0);
        assert!(raw(&host, &id, "default").await.iter().all(|bytes| {
            serde_json::from_slice::<Value>(bytes).unwrap()["type"] != "action.result"
        }));
        let cut = native(&host, &id).await.last().unwrap().slot;
        send(&host, &id, "RETURN-THE-ACTUAL-LATE-P-RESULT").await;
        let checkpoint = park(&host, &id, cut).await;
        paid(&checkpoint, &state, &id);
        assert_eq!(state.trace(&id), (2, 15, 20));
        assert_eq!(fault.failures(), 1);
        let rows = calls(&host, &id).await;
        assert_eq!(assert_pair(&rows, true, false), source);
        assert!(rows.iter().all(|row| row["acknowledged"] == true));
        assert_eq!(callback_count(&state, &id, &source, "actions.requested"), 1);
        assert_eq!(callback_count(&state, &id, &source, "action.result"), 1);
        assert_eq!(host.observed.effects.load(Ordering::SeqCst), 0);
        end(&host, &id).await;
        host.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn paid_late_result_survives_an_actual_failed_native_checkpoint_and_repeated_result() {
    let state = Scenario::new(Case::CheckpointFailed);
    let host = fixture(state.clone(), None).await;
    let id = create(&host, false, "FAIL-ACTUAL-NATIVE-CHECKPOINT-AFTER-P-RESULT").await;
    let checkpoint = park(&host, &id, 0).await;
    paid(&checkpoint, &state, &id);
    let fault = state.fault.lock().unwrap().as_ref().unwrap().clone();
    assert_eq!(fault.failures(), 1);
    assert!(state.hook_once.load(Ordering::SeqCst));
    let rows = calls(&host, &id).await;
    let source = assert_pair(&rows, true, false);
    let terminal = rows
        .iter()
        .find(|row| row["original"]["kind"] == "result")
        .unwrap();
    assert_eq!(terminal["acknowledged"], true);
    assert_eq!(terminal["attempt"], 1);
    let events = native(&host, &id).await;
    let publisher = terminal["publisher"].as_str().unwrap();
    let retry = events
        .iter()
        .find(|event| {
            event.correlation_id.as_deref() == Some(publisher)
                && matches!(
                    &event.data,
                    EventData::StepStarted {
                        attempt: Some(2),
                        ..
                    }
                )
        })
        .expect("actual native checkpoint retry owns attempt2");
    assert!(
        !events
            .iter()
            .any(|event| event.correlation_id.as_deref() == Some(publisher)
                && event.slot < retry.slot
                && matches!(event.data, EventData::StepCompleted { .. }))
    );
    assert!(
        events
            .iter()
            .any(|event| event.correlation_id.as_deref() == Some(publisher)
                && event.slot > retry.slot
                && matches!(event.data, EventData::StepCompleted { .. }))
    );
    // The completed turn was retained before the failed native checkpoint, so the retry adopts
    // the paid result instead of paying for another model call.
    assert_eq!(state.trace(&id), (2, 15, 20));
    assert_eq!(host.observed.effects.load(Ordering::SeqCst), 1);
    assert_eq!(callback_count(&state, &id, &source, "actions.requested"), 1);
    assert_eq!(callback_count(&state, &id, &source, "action.result"), 1);
    end(&host, &id).await;
    host.close().await;
}
