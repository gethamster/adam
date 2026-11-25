//! A native failed-attempt owner may retire only its own proven, effect-free question.
use super::*;

#[derive(Clone, Copy, Debug)]
enum Control {
    Valid,
    MissingPublication,
    ForeignPublication,
    ForeignEvent,
    ForeignIdentity,
    UnknownBatchField,
    MissingOrigin,
    LegacyBatch,
    Approval,
    CorruptRuntime,
}

async fn publish_question(call: HarnessStepCall, control: Control) -> Result<StepResult, BoxError> {
    use adam_harness::pending_input_batches::{
        LEGACY_PENDING_INPUT_BATCH_KEY, PENDING_INPUT_BATCHES_KEY,
    };
    let mut session = call.session;
    let request: adam_protocol::InputRequest = serde_json::from_value(json!({
        "requestId":"failed-owner-question","kind":if matches!(control,Control::Approval){"tool-approval"}else{"question"},
        "prompt":"Question owned by the failed turn","action":{"callId":"question-call","toolName":"ask","input":{}}
    }))?;
    session
        .history
        .push(adam_harness::messages::create_user_message(
            adam_protocol::UserMessageKind::User,
            call.input.unwrap().message.unwrap(),
            None,
        ));
    let session = adam_harness::pending_input_batches::try_append_pending_input_batch(
        &session,
        Some(
            adam_harness::pending_input_batches::PendingInputBatchEvent {
                turn_id: if matches!(control, Control::ForeignEvent) {
                    "foreign-turn"
                } else {
                    "turn_0"
                }
                .into(),
                sequence: 0,
                step_index: 0,
            },
        ),
        None,
        vec![request.clone()],
        None,
        Vec::new(),
    )?;
    let session = if matches!(control, Control::ForeignIdentity) {
        let mut batches = adam_harness::pending_input_batches::try_get_pending_input_batches(
            session.state.as_ref(),
        )?;
        let mut actor = original_auth();
        actor.subject = Some("copied-subject".into());
        batches[0].requester = Some(actor);
        session.with_state_entry(PENDING_INPUT_BATCHES_KEY, serde_json::to_value(batches)?)
    } else {
        session
    };
    let mut session = if matches!(control, Control::MissingOrigin) {
        session
    } else {
        adam_harness::prompt_selection::record_local_requests(&session)?
    };
    if matches!(control, Control::ForeignPublication) {
        let hold =
            adam_harness::prompt_selection::question_scope_for_turn(&session, "turn_0")?.unwrap();
        session=session.with_state_entry("eve.runtime.heldRequestAdmission",json!({(hold.owners[0].clone()):{"position":{"sessionId":"foreign","runId":"foreign","slot":1}}}));
    }
    if matches!(control, Control::UnknownBatchField) {
        let mut raw = session
            .state_value(PENDING_INPUT_BATCHES_KEY)
            .unwrap()
            .clone();
        raw[0]["futureAuthorization"] = json!(true);
        session = session.with_state_entry(PENDING_INPUT_BATCHES_KEY, raw);
    }
    if matches!(control, Control::LegacyBatch) {
        let raw = session.state_value(PENDING_INPUT_BATCHES_KEY).unwrap()[0].clone();
        session = session
            .without_state_entry(PENDING_INPUT_BATCHES_KEY)
            .with_state_entry(LEGACY_PENDING_INPUT_BATCH_KEY, raw);
    }
    if matches!(control, Control::CorruptRuntime) {
        session = session.with_state_entry(
            adam_harness::handles::store::AGENT_HANDLES_STATE_KEY,
            json!({"handles":[{"phase":"unknown"}]}),
        );
    }
    if !matches!(control, Control::MissingPublication) {
        (call.handle_event)(
            StreamEventBody::InputRequested(adam_protocol::InputRequestedData {
                turn_id: "turn_0".into(),
                sequence: 0,
                step_index: 0,
                requests: vec![request],
            }),
            None,
        )
        .await?;
    }
    Ok(StepResult::new(StepNext::Continue, session))
}

fn question_harness(calls: Arc<AtomicUsize>, control: Control) -> HarnessStepRunner {
    script_call(move |call| {
        let phase = calls.fetch_add(1, Ordering::SeqCst);
        async move {
            match phase {
                0 => publish_question(call, control).await,
                1..=4 => Err("private failed question retry secret".into()),
                5 => {
                    assert!(
                        !adam_harness::pending_input_batches::has_pending_input_batch(
                            call.session.state.as_ref()
                        )
                    );
                    assert_eq!(
                        call.input.unwrap().message,
                        Some(adam_protocol::UserContent::text(
                            "thread=unset; user=next message"
                        ))
                    );
                    Ok(StepResult::new(
                        StepNext::Done(StepDone::output("healthy next message")),
                        call.session,
                    ))
                }
                _ => panic!("failed question owner or completed model phase replayed"),
            }
        }
    })
}

#[tokio::test]
async fn exhausted_native_turn_retires_its_recorded_question_before_the_next_message() {
    for auth in [None, Some(original_auth())] {
        let calls = Arc::new(AtomicUsize::new(0));
        let result = owner_mode_with_recovery_options(
            question_harness(calls.clone(), Control::Valid),
            2,
            true,
            None,
            RunMode::Conversation,
            RecoveryOptions {
                auth,
                ..Default::default()
            },
        )
        .await;
        assert!(
            result.get("error").is_none(),
            "actual owned question blocked turn-local recovery: {result}"
        );
        assert_eq!(result["outcome"]["settled"]["isError"], true);
        assert_eq!(result["second"]["output"], "healthy next message");
        assert_eq!(calls.load(Ordering::SeqCst), 6);
        let events = result["events"].as_array().unwrap();
        assert_eq!(
            events
                .iter()
                .filter(|e| e["type"] == "input.requested")
                .count(),
            1
        );
        let resolved: Vec<_> = events
            .iter()
            .filter(|e| e["type"] == "input.resolved")
            .collect();
        assert_eq!(resolved.len(), 1);
        assert_eq!(
            resolved[0]["data"]["resolutions"][0]["requestId"],
            "failed-owner-question"
        );
        assert_eq!(resolved[0]["data"]["resolutions"][0]["outcome"], "ignored");
        assert_eq!(
            events
                .iter()
                .filter(|e| e["type"] == "turn.failed" && e["data"]["code"] == "TURN_FAILED")
                .count(),
            1
        );
        assert!(!events.iter().any(|e| matches!(
            e["type"].as_str(),
            Some("turn.cancelled" | "session.failed")
        )));
        assert!(
            !result
                .to_string()
                .contains("private failed question retry secret")
        );
    }
}

#[tokio::test]
async fn copied_or_unproven_consent_never_becomes_native_retry_retirement_authority() {
    for control in [
        Control::MissingPublication,
        Control::ForeignPublication,
        Control::ForeignEvent,
        Control::ForeignIdentity,
        Control::UnknownBatchField,
        Control::MissingOrigin,
        Control::LegacyBatch,
        Control::Approval,
        Control::CorruptRuntime,
    ] {
        let calls = Arc::new(AtomicUsize::new(0));
        let result = owner_mode_with_recovery_options(
            question_harness(calls.clone(), control),
            2,
            false,
            None,
            RunMode::Conversation,
            RecoveryOptions {
                auth: Some(original_auth()),
                ..Default::default()
            },
        )
        .await;
        assert!(
            result.get("error").is_some(),
            "unproven {control:?} was settled: {result}"
        );
        assert!(
            !result["events"]
                .as_array()
                .unwrap()
                .iter()
                .any(|e| matches!(
                    e["type"].as_str(),
                    Some("input.resolved" | "turn.failed" | "turn.completed")
                )),
            "{control:?}: {result}"
        );
        assert!(
            !result
                .to_string()
                .contains("private failed question retry secret")
        );
    }
}

struct RetirementExtension {
    engine: Arc<adam_workflow::Engine>,
    inbox: SessionInbox,
    sent: std::sync::atomic::AtomicBool,
    callback: RetirementCallback,
}
impl adam_session::session::event_sink::SessionEventSinkExtensions for RetirementExtension {
    fn observe<'a>(
        &'a self,
        _: &'a adam_context::SharedContext,
        event: &'a adam_protocol::StreamEvent,
        _: Option<&'a [adam_protocol::ModelMessage]>,
    ) -> adam_definitions::BoxFuture<'a, adam_session::SessionResult<()>> {
        Box::pin(async move {
            if matches!(&event.body,StreamEventBody::InputResolved(data) if data.resolutions.iter().any(|r|r.request_id=="failed-owner-question"))
                && !self.sent.swap(true, Ordering::SeqCst)
            {
                if matches!(self.callback, RetirementCallback::Fail) {
                    return Err(adam_session::SessionError::message(
                        "private withdrawal observer failure",
                    ));
                }
                self.engine
                    .resume_hook(
                        &adam_protocol::inbox::session_inbox_hook_token("retry-owner"),
                        json!({"kind":"cancel"}),
                    )
                    .await?;
                for _ in 0..100_000 {
                    if self.inbox.has_pending()? {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
                assert!(self.inbox.has_pending()?);
            }
            Ok(())
        })
    }
}
pub(super) fn retirement_extension(
    engine: Arc<adam_workflow::Engine>,
    inbox: SessionInbox,
    callback: RetirementCallback,
) -> Arc<dyn adam_session::session::event_sink::SessionEventSinkExtensions> {
    Arc::new(RetirementExtension {
        engine,
        inbox,
        sent: std::sync::atomic::AtomicBool::new(false),
        callback,
    })
}

#[tokio::test]
async fn stop_during_owned_question_retirement_keeps_the_committed_withdrawal_without_failure() {
    let calls = Arc::new(AtomicUsize::new(0));
    let result = owner_mode_with_recovery_options(
        question_harness(calls.clone(), Control::Valid),
        2,
        false,
        None,
        RunMode::Conversation,
        RecoveryOptions {
            retirement: RetirementCallback::Cancel,
            ..Default::default()
        },
    )
    .await;
    assert!(result.get("error").is_none(), "{result}");
    assert_eq!(result["outcome"]["cancelled"], true);
    assert_eq!(calls.load(Ordering::SeqCst), 5);
    let state: DurableSessionState = serde_json::from_value(result["state"].clone()).unwrap();
    assert!(!adam_harness::pending_input_batches::has_pending_input_batch(state.session_state()));
    let events = result["events"].as_array().unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|e| e["type"] == "input.resolved")
            .count(),
        1
    );
    assert!(
        !events
            .iter()
            .any(|e| matches!(e["type"].as_str(), Some("turn.failed" | "session.failed")))
    );
}

#[tokio::test]
async fn uncertain_question_withdrawal_never_grants_another_model_admission() {
    let calls = Arc::new(AtomicUsize::new(0));
    let result = owner_mode_with_recovery_options(
        question_harness(calls.clone(), Control::Valid),
        2,
        false,
        None,
        RunMode::Conversation,
        RecoveryOptions {
            retirement: RetirementCallback::Fail,
            ..Default::default()
        },
    )
    .await;
    assert!(result.get("error").is_some(), "{result}");
    assert_eq!(calls.load(Ordering::SeqCst), 5);
    let state: DurableSessionState = serde_json::from_value(result["state"].clone()).unwrap();
    assert!(adam_harness::pending_input_batches::has_pending_input_batch(state.session_state()));
    let events = result["events"].as_array().unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|e| e["type"] == "input.resolved")
            .count(),
        1
    );
    assert!(
        !events
            .iter()
            .any(|e| matches!(e["type"].as_str(), Some("turn.failed" | "turn.completed")))
    );
    assert!(
        !result
            .to_string()
            .contains("private withdrawal observer failure")
    );
}
