//! Applied-state retention through real native turn retries, without a provider call.
use super::*;
use adam_session::child_session_runtime::ChildSessionRuntime;
use adam_session::session::{
    input_queue::SessionInputQueue, state_cursor::SessionStateCursor, turn::SessionExecution,
};
use adam_session::session_inbox::SessionInbox;
use adam_workflow::WorkflowError;
use futures::FutureExt;

#[path = "interrupted_retry/consent.rs"]
mod consent;

type FailureLogs = Arc<Mutex<Vec<std::collections::BTreeMap<String, String>>>>;
struct FailureCapture(FailureLogs);
struct FailureVisitor<'a>(&'a mut std::collections::BTreeMap<String, String>);
impl tracing::field::Visit for FailureVisitor<'_> {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0.insert(field.name().into(), format!("{value:?}"));
    }
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.0.insert(field.name().into(), value.into());
    }
}
impl tracing::Subscriber for FailureCapture {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.target() == "adam_session::session::interrupted_turn"
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        if event.metadata().target() == "adam_session::session::interrupted_turn" {
            let mut fields = std::collections::BTreeMap::new();
            event.record(&mut FailureVisitor(&mut fields));
            self.0.lock().push(fields);
        }
    }
}

struct Children;
impl ChildSessionRuntime for Children {}

#[derive(Clone, Default)]
struct RecoveryOptions {
    retirement: RetirementCallback,
    auth: Option<SessionAuthContext>,
}

#[derive(Clone, Copy, Default)]
enum RetirementCallback {
    #[default]
    None,
    Cancel,
    Fail,
}

async fn owner(harness: HarnessStepRunner, calls_per_step: u32) -> JsonValue {
    owner_with_followup(harness, calls_per_step, false).await
}

async fn owner_with_followup(
    harness: HarnessStepRunner,
    calls_per_step: u32,
    followup: bool,
) -> JsonValue {
    owner_options(harness, calls_per_step, followup, None).await
}

async fn owner_options(
    harness: HarnessStepRunner,
    calls_per_step: u32,
    followup: bool,
    cancel_before: Option<usize>,
) -> JsonValue {
    owner_mode(
        harness,
        calls_per_step,
        followup,
        cancel_before,
        RunMode::Conversation,
    )
    .await
}

async fn owner_mode(
    harness: HarnessStepRunner,
    calls_per_step: u32,
    followup: bool,
    cancel_before: Option<usize>,
    mode: RunMode,
) -> JsonValue {
    owner_mode_with_recovery_options(
        harness,
        calls_per_step,
        followup,
        cancel_before,
        mode,
        RecoveryOptions::default(),
    )
    .await
}

async fn owner_mode_with_recovery_options(
    harness: HarnessStepRunner,
    calls_per_step: u32,
    followup: bool,
    cancel_before: Option<usize>,
    mode: RunMode,
    options: RecoveryOptions,
) -> JsonValue {
    let world = support::World::new();
    let engine = world.engine.clone();
    let mut context = serialized_context(mode).await;
    if let Some(auth) = options.auth {
        context.insert(
            adam_context::keys::AUTH_KEY.name().into(),
            serde_json::to_value(Some(auth)).unwrap(),
        );
    }
    let retirement = options.retirement;
    let mut session = stub_session();
    session.session_id = "session-1".into();
    session = set_harness_emission_state(&session, &emission(0, true, 0, "turn_0"));
    let state = durable_state(&session);
    let handle=support::start_ctx(&world.engine,"session-1",move|ctx|{
        let (context,state,harness,engine)=(context.clone(),state.clone(),harness.clone(),engine.clone());
        async move {
            let inbox=SessionInbox::new(ctx.clone(),"session-1");
            inbox.claim_session_hook("retry-owner").await.map_err(|e|WorkflowError::failed(e.to_string()))?;
            let mut cursor=SessionStateCursor::new(inbox.clone(),ctx.writable(None),context,state);
            let mut deps=TurnStepDependencies::new(ctx.writable(None));
            if !matches!(retirement,RetirementCallback::None) {deps.extensions=consent::retirement_extension(engine.clone(),inbox.clone(),retirement);}
            let invocation=Arc::new(AtomicUsize::new(0));
            let live_inbox=inbox.clone();
            deps.harness_step=Some(Arc::new(move|call|{
                let (harness,engine,inbox,counter)=(harness.clone(),engine.clone(),live_inbox.clone(),invocation.clone());
                async move {
                    if cancel_before==Some(counter.fetch_add(1,Ordering::SeqCst)) {
                        engine.resume_hook(&adam_protocol::inbox::session_inbox_hook_token("retry-owner"),json!({"kind":"cancel"})).await.unwrap();
                        for _ in 0..100_000 {
                            if inbox.has_pending().unwrap_or(false) {break;}
                            tokio::task::yield_now().await;
                        }
                        assert!(inbox.has_pending().unwrap());
                    }
                    harness(call).await
                }.boxed()
            }));
            deps.model_calls_per_step=calls_per_step;
            let execution=SessionExecution { capabilities:None,ctx:ctx.clone(),inbox:inbox.clone(),mode,session_id:"session-1".into(),children:Arc::new(Children),deps };
            let mut queue=SessionInputQueue::new();
            let result=inbox.with_pump(execution.run_turn(&mut cursor,&mut queue,Some(deliver(json!({"payloads":[{"message":"retained request"}]}))))).await;
            let first_state=cursor.session_state().clone();
            let second=if followup && result.is_ok() {
                Some(inbox.with_pump(execution.run_turn(&mut cursor,&mut queue,Some(deliver(json!({"payloads":[{"message":"next message"}]}))))).await.map_err(|e|WorkflowError::failed(e.to_string()))?)
            } else {None};
            inbox.dispose();
            match result {
                Ok(result)=>Ok(json!({"outcome":serde_json::to_value(result).unwrap(),"state":first_state,"second":second})),
                Err(error)=>Ok(json!({"error":error.to_string(),"state":first_state,"second":second})),
            }
        }
    }).await;
    world.drive("session-1", 200).await;
    let mut output = handle.return_value().await.unwrap();
    let chunks = world
        .engine
        .store()
        .stream_chunks("session-1", "default", 0, 128)
        .await
        .unwrap();
    let events = chunks
        .chunks
        .iter()
        .flat_map(|bytes| {
            String::from_utf8_lossy(bytes)
                .lines()
                .map(|line| serde_json::from_str::<JsonValue>(line).unwrap())
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    output["events"] = json!(events);
    output
}

#[tokio::test]
async fn native_retry_keeps_a_completed_model_call_and_never_redelivers_its_input() {
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let result=owner(script(move|mut session,input|{
        match seen.fetch_add(1,Ordering::SeqCst) {
            0=>{
                let message=input.unwrap().message.unwrap();
                session.history.push(adam_harness::messages::create_user_message(adam_protocol::UserMessageKind::User,message,None));
                session.history.push(assistant("completed phase"));
                Ok(StepResult::new(StepNext::Continue,session))
            },
            1=>Err("request-bearing infrastructure failure".into()),
            2=>{
                assert!(input.is_none(),"adapted input must not run again");
                assert_eq!(serde_json::to_value(&session.history).unwrap(),json!([
                    {"content":"thread=unset; user=retained request","kind":"user","role":"user"},
                    {"content":"completed phase","role":"assistant"}
                ]));
                Ok(StepResult::new(StepNext::Done(StepDone::output("recovered")),session))
            },
            _=>panic!("unexpected model/effect replay"),
        }
    }),2).await;
    assert!(result.get("error").is_none(), "{result}");
    assert_eq!(result["outcome"]["output"], "recovered");
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn native_retry_retains_adapted_user_input_before_the_first_model_checkpoint() {
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let result = owner(
        script(move |session, input| {
            if seen.fetch_add(1, Ordering::SeqCst) == 0 {
                return Err("private first-call failure".into());
            }
            assert!(input.is_none());
            assert_eq!(
                serde_json::to_value(&session.history).unwrap(),
                json!([
                    {"content":"thread=unset; user=retained request","kind":"user","role":"user"}
                ])
            );
            Ok(StepResult::new(
                StepNext::Done(StepDone::output("recovered input")),
                session,
            ))
        }),
        1,
    )
    .await;
    assert!(result.get("error").is_none(), "{result}");
    assert_eq!(result["outcome"]["output"], "recovered input");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn exhausted_native_attempts_fail_only_the_turn_with_safe_text_and_retain_the_next_message() {
    const PRIVATE: &str = "request-private-exhaustion-秘密";
    let logs: FailureLogs = Arc::default();
    tracing::subscriber::set_global_default(FailureCapture(logs.clone()))
        .expect("native failure log capture");
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let result = owner_with_followup(
        script(move |session, input| {
            let index = seen.fetch_add(1, Ordering::SeqCst);
            if index < 4 {
                return Err(PRIVATE.into());
            }
            assert_eq!(index, 4);
            assert_eq!(
                serde_json::to_value(&session.history).unwrap(),
                json!([
                    {"content":"thread=unset; user=retained request","kind":"user","role":"user"}
                ])
            );
            assert_eq!(
                input.unwrap().message,
                Some(adam_protocol::UserContent::text(
                    "thread=unset; user=next message"
                ))
            );
            Ok(StepResult::new(
                StepNext::Done(StepDone::output("next succeeded")),
                session,
            ))
        }),
        1,
        true,
    )
    .await;
    assert!(result.get("error").is_none(), "{result}");
    assert_eq!(result["outcome"]["settled"]["isError"], true);
    assert_eq!(
        result["outcome"]["settled"]["output"],
        "This turn failed before it finished. Send another message to continue."
    );
    assert_eq!(result["second"]["output"], "next succeeded");
    assert_eq!(calls.load(Ordering::SeqCst), 5);
    let events = result["events"].as_array().unwrap();
    let failed = events
        .iter()
        .filter(|event| event["type"] == "turn.failed")
        .collect::<Vec<_>>();
    assert_eq!(failed.len(), 1, "{events:?}");
    assert_eq!(failed[0]["data"]["code"], "TURN_FAILED");
    assert!(
        failed[0]["data"]["details"]["errorId"]
            .as_str()
            .is_some_and(|id| !id.is_empty())
    );
    assert!(!serde_json::to_string(events).unwrap().contains(PRIVATE));
    let id = failed[0]["data"]["details"]["errorId"].as_str().unwrap();
    let logs = logs.lock();
    let matched = logs
        .iter()
        .find(|log| log.get("error_id").is_some_and(|logged| logged == id))
        .expect("public failure ID correlates with the actual native error log");
    assert_eq!(matched["error_name"], "Error");
    assert_eq!(matched["session_id"], "session-1");
    assert!(!format!("{logs:?}").contains(PRIVATE));
    assert!(!events.iter().any(|event| event["type"] == "session.failed"));
}

#[tokio::test]
async fn a_stop_during_the_last_native_retry_preserves_input_without_failure_emission() {
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let result = owner_options(
        script(move |_, _| {
            seen.fetch_add(1, Ordering::SeqCst);
            Err("private error while stop is pending".into())
        }),
        1,
        false,
        Some(3),
    )
    .await;
    assert!(result.get("error").is_none(), "{result}");
    assert_eq!(result["outcome"]["cancelled"], true);
    assert_eq!(calls.load(Ordering::SeqCst), 4);
    let state: DurableSessionState = serde_json::from_value(result["state"].clone()).unwrap();
    assert_eq!(
        history_json(&state),
        json!([{"content":"thread=unset; user=retained request","kind":"user","role":"user"}])
    );
    assert!(
        !result["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|event| matches!(
                event["type"].as_str(),
                Some("turn.failed" | "session.failed")
            ))
    );
}

#[tokio::test]
async fn exhaustion_never_replays_a_completed_model_phase_and_preserves_its_history() {
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let result=owner_with_followup(script(move|mut session,input|{
        match seen.fetch_add(1,Ordering::SeqCst) {
            0=>{
                session.history.push(adam_harness::messages::create_user_message(adam_protocol::UserMessageKind::User,input.unwrap().message.unwrap(),None));
                session.history.push(assistant("completed phase"));
                Ok(StepResult::new(StepNext::Continue,session))
            },
            1..=4=>Err("request-private retry failure".into()),
            5=>{
                assert_eq!(serde_json::to_value(&session.history).unwrap(),json!([
                    {"content":"thread=unset; user=retained request","kind":"user","role":"user"},
                    {"content":"completed phase","role":"assistant"}
                ]));
                Ok(StepResult::new(StepNext::Done(StepDone::output("one completed phase")),session))
            },
            _=>panic!("completed phase replayed"),
        }
    }),2,true).await;
    assert!(result.get("error").is_none(), "{result}");
    assert_eq!(result["outcome"]["settled"]["isError"], true);
    assert_eq!(result["second"]["output"], "one completed phase");
    assert_eq!(calls.load(Ordering::SeqCst), 6);
}

#[tokio::test]
async fn exhausted_recovery_cannot_treat_malformed_pending_owners_as_an_idle_turn() {
    for key in [
        adam_harness::authorization::PENDING_AUTHORIZATION_KEY,
        adam_harness::coordination::PENDING_COORDINATION_BATCH_KEY,
        adam_harness::pending_input_batches::PENDING_INPUT_BATCHES_KEY,
        adam_harness::pending_input_batches::LEGACY_PENDING_INPUT_BATCH_KEY,
    ] {
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        let result = owner(
            script(move |session, _| {
                if seen.fetch_add(1, Ordering::SeqCst) == 0 {
                    return Ok(StepResult::new(
                        StepNext::Continue,
                        session.with_state_entry(key, json!({"privatePendingOwner":"malformed"})),
                    ));
                }
                Err("private-exhausted-pending-source".into())
            }),
            2,
        )
        .await;
        assert!(
            result.get("error").is_some(),
            "malformed {key} must refuse recovery: {result}"
        );
        let events = result["events"].as_array().unwrap();
        assert!(
            !events
                .iter()
                .any(|event| event["type"] == "turn.failed" || event["type"] == "turn.completed"),
            "uncertain owner cannot be reported as settled: {key}: {events:?}"
        );
        assert!(
            !result
                .to_string()
                .contains("private-exhausted-pending-source")
        );
        let count = calls.load(Ordering::SeqCst);
        if key == adam_harness::authorization::PENDING_AUTHORIZATION_KEY {
            assert_eq!(
                count, 5,
                "the authorization regression exhausts all four failed attempts after one completed phase"
            );
        } else {
            assert!(
                (2..=5).contains(&count),
                "native guards may refuse other malformed owners before further model retries"
            );
        }
    }
}

#[tokio::test]
async fn exhausted_recovery_never_overwrites_a_published_terminal_turn_outcome() {
    for kind in [
        "completed",
        "failed",
        "cancelled",
        "session-completed",
        "session-failed",
    ] {
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        let result = owner(script_call(move |call| {
            let first = seen.fetch_add(1, Ordering::SeqCst) == 0;
            async move {
                if first {
                    let value = match kind {
                        "session-completed" => json!({"type":"session.completed"}),
                        "session-failed" => json!({"type":"session.failed","data":{"sessionId":"session-1","code":"ORIGINAL_FAILURE","message":"original terminal failure"}}),
                        "completed" => json!({"type":"turn.completed", "data":{"turnId":"turn_0","sequence":0}}),
                        "cancelled" => json!({"type":"turn.cancelled", "data":{"turnId":"turn_0","sequence":0}}),
                        _ => json!({"type":"turn.failed", "data":{"turnId":"turn_0","sequence":0,"code":"ORIGINAL_FAILURE","message":"original terminal failure"}}),
                    };
                    let event: StreamEventBody = serde_json::from_value(value)?;
                    (call.handle_event)(event, None).await?;
                }
                Err("private error after the terminal outcome was published".into())
            }
        }), 1).await;
        assert!(
            result.get("error").is_some(),
            "an already published outcome must not be replaced: {kind}: {result}"
        );
        let events = result["events"].as_array().unwrap();
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(
                    event["type"].as_str(),
                    Some(
                        "turn.completed"
                            | "turn.failed"
                            | "turn.cancelled"
                            | "session.completed"
                            | "session.failed"
                    )
                ))
                .count(),
            1,
            "{kind}: {events:?}"
        );
        assert!(
            !events
                .iter()
                .any(|event| event["data"]["code"] == "TURN_FAILED")
        );
        assert!(!result.to_string().contains("private error after"));
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "published terminal outcomes block retry model admission"
        );
    }
}

#[tokio::test]
async fn exhausted_recovery_does_not_borrow_a_foreign_turn_terminal_outcome() {
    for (id, sequence) in [("foreign", 0), ("turn_0", 9)] {
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        let result = owner(
            script_call(move |call| {
                let first = seen.fetch_add(1, Ordering::SeqCst) == 0;
                async move {
                    if first {
                        (call.handle_event)(
                            StreamEventBody::TurnCompleted(adam_protocol::TurnCompletedData {
                                turn_id: id.into(),
                                sequence,
                            }),
                            None,
                        )
                        .await?;
                    }
                    Err("private interrupted owner failure".into())
                }
            }),
            1,
        )
        .await;
        assert!(
            result.get("error").is_none(),
            "foreign terminal cannot settle this owner: {result}"
        );
        assert_eq!(result["outcome"]["settled"]["isError"], true);
        assert_eq!(calls.load(Ordering::SeqCst), 4);
        assert_eq!(
            result["events"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|event| event["type"] == "turn.failed")
                .count(),
            1
        );
    }
}

#[tokio::test]
async fn task_retry_exhaustion_settles_only_its_turn_and_preserves_followup_and_stop() {
    for cancelled in [false, true] {
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        let result = owner_mode(
            script(move |session, input| {
                let index = seen.fetch_add(1, Ordering::SeqCst);
                if index < 4 {
                    return Err("private-task-exhaustion-secret".into());
                }
                assert_eq!(index, 4, "failed model phases cannot replay");
                assert_eq!(history_json(&durable_state(&session)), json!([
                    {"content":"thread=unset; user=retained request","kind":"user","role":"user"}
                ]));
                assert_eq!(input.unwrap().message, Some(adam_protocol::UserContent::text("thread=unset; user=next message")));
                Ok(StepResult::new(StepNext::Done(StepDone::output("task next succeeded")), session))
            }),
            1,
            true,
            cancelled.then_some(3),
            RunMode::Task,
        ).await;
        assert!(result.get("error").is_none(), "{result}");
        assert_eq!(result["second"]["output"], "task next succeeded");
        assert_eq!(calls.load(Ordering::SeqCst), 5);
        assert!(
            !result
                .to_string()
                .contains("private-task-exhaustion-secret")
        );
        let events = result["events"].as_array().unwrap();
        let failures: Vec<_> = events
            .iter()
            .filter(|e| e["type"] == "turn.failed")
            .collect();
        if cancelled {
            assert_eq!(result["outcome"]["cancelled"], true);
            assert!(failures.is_empty(), "stop must win over retry exhaustion");
        } else {
            assert_eq!(result["outcome"]["settled"]["isError"], true);
            assert_eq!(failures.len(), 1);
            assert_eq!(failures[0]["data"]["code"], "TURN_FAILED");
            assert!(
                failures[0]["data"]["details"]["errorId"]
                    .as_str()
                    .is_some_and(|id| !id.is_empty())
            );
        }
        assert!(!events.iter().any(|e| matches!(
            e["type"].as_str(),
            Some("session.failed" | "session.completed")
        )));
    }
}
