use super::*;
use crate::session_inbox::SessionInbox;
use adam_harness::pending_input_batches::{PendingInputBatchEvent, append_pending_input_batch};
use adam_protocol::{InputRequest, InputRequestedData};
use adam_workflow::{Engine, EngineConfig, MemoryStore, WorkflowError, WorkflowRegistry};
use serde_json::json;

fn pending() -> (HarnessSession, StreamEventBody) {
    let request: InputRequest = serde_json::from_value(json!({"requestId":"q","kind":"question",
        "prompt":"Choose?","allowFreeform":true,"action":{"kind":"tool-call","callId":"call","toolName":"ask","input":{}}})).unwrap();
    let event = PendingInputBatchEvent {
        sequence: 1,
        step_index: 0,
        turn_id: "turn_1".into(),
    };
    let session = append_pending_input_batch(
        &HarnessSession {
            session_id: "session".into(),
            ..Default::default()
        },
        Some(event.clone()),
        None,
        vec![request.clone()],
        None,
        Vec::new(),
    );
    let session = adam_harness::prompt_selection::record_local_requests(&session).unwrap();
    (
        session,
        StreamEventBody::InputRequested(InputRequestedData {
            sequence: event.sequence,
            step_index: event.step_index,
            turn_id: event.turn_id,
            requests: vec![request],
        }),
    )
}

/// An actual HookReceived ACK exists in the store while the inbox pump has read nothing.
/// The atomic run cut still covers its slot; a pump-local maximum would misclassify it.
#[tokio::test]
async fn committed_unpumped_ack_is_before_the_cut_and_sealed_publication_survives_reopen() {
    use crate::session_inbox::resume::{SessionAddress, resume_session_inbox};
    let registry = WorkflowRegistry::new();
    registry.register_fn("workflow//tests//nativeAdmissionCut", |ctx, _| Box::pin(async move {
        let inbox = SessionInbox::new(ctx.clone(), "session");
        inbox.claim_session_hook("native-admission-cut").await
            .map_err(|e| WorkflowError::failed(e.to_string()))?;
        ctx.step("publication", json!(null), move |step, _| {
            let inbox = inbox.clone();
            async move {
                assert!(!inbox.has_pending().unwrap());
                let ack = resume_session_inbox(step.engine(), &SessionAddress::Token("native-admission-cut".into()),
                    json!({"kind":"deliver","turnPolicy":"queue","payloads":[{"message":"approve"}]}))
                    .await.map_err(|e| adam_workflow::StepError::fatal(e.to_string()))?;
                assert!(!inbox.has_pending().unwrap(), "the committed ACK has not been pumped");
                let receipt = ack.receipt.unwrap();
                let slot = adam_workflow::event_id_to_slot(&receipt.receipt_id).unwrap();
                let recorder = HeldRequestAdmission::new("session".into(), &step);
                let context = adam_context::share(adam_context::ContextContainer::new());
                recorder.scope(async {
                    assert!(current(&context,"other-session",&step.run_id).is_none());
                    assert!(current(&context,"session","other-run").is_none());
                    assert!(current(&context,"session",&step.run_id).is_some());
                }).await;
                context.lock().set_virtual_context(&RECORDER,recorder.clone());
                let other = HeldRequestAdmission::new("other-session".into(),&step);
                other.scope(async {
                    let selected = current(&context,"session",&step.run_id).unwrap();
                    assert!(Arc::ptr_eq(&selected.recorder,&recorder.recorder),"wrong-session task scope must preserve the exact matching context fallback");
                }).await;
                let (session, event) = pending();
                let reservation = recorder.reserve(&event).await
                    .map_err(|e| adam_workflow::StepError::fatal(e.to_string()))?.unwrap();
                let cut = reservation.0.publication.position.as_ref().unwrap();
                assert!(cut.slot >= slot);
                let old = InboxPosition::from_received("session".into(), step.run_id.clone(), &receipt.receipt_id).unwrap();
                assert!(!old.after(cut), "ACK before publication is not fresh");
                assert!(!InboxPosition::cut("session".into(), step.run_id.clone(), cut.slot).after(cut));
                let later = InboxPosition::cut("session".into(), step.run_id.clone(), cut.slot + 1);
                assert!(later.after(cut));

                // No ACK from the actual publication path: reserved/failed sends are not facts.
                assert!(read(&recorder.fold(&session).unwrap()).unwrap().is_empty());
                let recorder = HeldRequestAdmission::new("session".into(), &step);
                let reservation = recorder.reserve(&event).await
                    .map_err(|e| adam_workflow::StepError::fatal(e.to_string()))?;
                let late = recorder.reserve(&event).await.unwrap();
                recorder.commit(reservation, &event);
                let saved = recorder.fold(&session).unwrap();
                let saved: HarnessSession = serde_json::from_value(serde_json::to_value(saved).unwrap()).unwrap();
                let cut = read(&saved).unwrap().into_values().next().unwrap().position.unwrap();
                let later = InboxPosition::cut("session".into(), step.run_id.clone(), cut.slot + 1);
                let hold = HeldAdmission::for_session(&saved);
                assert!(!hold.permits(Some(&old)));
                assert!(hold.permits(Some(&later)));
                assert!(recorder.reserve(&event).await.unwrap().is_none(), "checkpoint seals this exact recorder");
                recorder.commit(late, &event);
                assert!(recorder.recorder.lock().committed.is_empty(), "late callbacks cannot reset the sealed cut");
                assert_eq!(read(&recorder.fold(&saved).unwrap()).unwrap().len(), 1);

                let changed = saved.with_state_entry(adam_harness::pending_input_batches::PENDING_INPUT_BATCHES_KEY, json!([]));
                assert!(read(&recorder.fold(&changed).unwrap()).unwrap().is_empty());

                let recorder = HeldRequestAdmission::new("session".into(), &step);
                let reservation = recorder.reserve(&event).await.unwrap();
                let mut normalized = event.clone();
                if let StreamEventBody::InputRequested(e) = &mut normalized { e.requests[0].prompt = "changed descriptor".into(); }
                recorder.commit(reservation, &normalized);
                assert!(read(&recorder.fold(&session).unwrap()).unwrap().is_empty());

                let unavailable_engine = Engine::new(Arc::new(MemoryStore::new()), WorkflowRegistry::new(), EngineConfig::for_deployment("unavailable-cut"));
                let wrong_store = adam_workflow::StepCtx { engine: unavailable_engine, ..step.clone() };
                let recorder = HeldRequestAdmission::new("session".into(), &wrong_store);
                assert!(recorder.reserve(&event).await.is_err(), "snapshot failure cannot become a zero/fresh cut");
                Ok(json!(null))
            }
        }).await
    }));
    let engine = Engine::new(
        Arc::new(MemoryStore::new()),
        registry,
        EngineConfig::for_deployment("held-cut"),
    );
    let run = engine
        .start(
            "workflow//tests//nativeAdmissionCut",
            json!(null),
            Default::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        bounded_completion(engine, run.run_id().into()).await,
        json!(null)
    );
}

#[expect(
    clippy::disallowed_methods,
    reason = "bounded host-side Engine/step completion outside the workflow body"
)]
async fn bounded_completion(engine: Arc<Engine>, id: String) -> adam_protocol::JsonValue {
    tokio::time::timeout(std::time::Duration::from_secs(10), async move {
        engine.drive(&id).await.unwrap();
        engine.get_run(&id).return_value().await.unwrap()
    })
    .await
    .expect("bounded actual native cut proof")
}

#[test]
fn each_exact_native_head_keeps_its_cut_across_partial_answers_and_replacement() {
    let (session, first_event) = pending();
    let first =
        adam_harness::pending_input_batches::get_pending_input_batches(session.state.as_ref())[0]
            .clone();
    let mut second = first.requests[0].clone();
    second.request_id = "q2".into();
    let coordinates = PendingInputBatchEvent {
        sequence: 1,
        step_index: 1,
        turn_id: "turn_1".into(),
    };
    let session = append_pending_input_batch(
        &session,
        Some(coordinates.clone()),
        None,
        vec![second.clone()],
        None,
        Vec::new(),
    );
    let session = adam_harness::prompt_selection::record_local_requests(&session).unwrap();
    let second_event = StreamEventBody::InputRequested(InputRequestedData {
        sequence: coordinates.sequence,
        step_index: coordinates.step_index,
        turn_id: coordinates.turn_id,
        requests: vec![second],
    });
    let a = adam_harness::prompt_selection::published_request_owners(&session, &first_event)
        .unwrap()[0]
        .clone();
    let b = adam_harness::prompt_selection::published_request_owners(&session, &second_event)
        .unwrap()[0]
        .clone();
    let saved = write(
        &session,
        BTreeMap::from([
            (
                a,
                Publication {
                    position: Some(InboxPosition::cut("session".into(), "run".into(), 10)),
                },
            ),
            (
                b,
                Publication {
                    position: Some(InboxPosition::cut("session".into(), "run".into(), 20)),
                },
            ),
        ]),
    )
    .unwrap();
    let between = InboxPosition::cut("session".into(), "run".into(), 15);
    assert!(
        HeldAdmission::for_session(&saved).permits(Some(&between)),
        "later B must not reset visible A"
    );
    let next =
        adam_harness::pending_input_batches::remove_pending_input_batches(&saved, &[first.clone()]);
    assert!(!HeldAdmission::for_session(&next).permits(Some(&between)));
    let empty = adam_harness::pending_input_batches::remove_pending_input_batches(
        &saved,
        &adam_harness::pending_input_batches::get_pending_input_batches(saved.state.as_ref()),
    );
    let replacement = append_pending_input_batch(
        &empty,
        Some(PendingInputBatchEvent {
            sequence: 2,
            step_index: 0,
            turn_id: "turn_2".into(),
        }),
        None,
        first.requests,
        None,
        Vec::new(),
    );
    let replacement = adam_harness::prompt_selection::record_local_requests(&replacement).unwrap();
    assert!(
        !HeldAdmission::for_session(&replacement).permits(Some(&InboxPosition::cut(
            "session".into(),
            "run".into(),
            100
        )))
    );
    let malformed = saved.with_state_entry(KEY, json!({"forged":"not a native owner"}));
    assert!(!HeldAdmission::for_session(&malformed).permits(Some(&between)));
    assert_eq!(
        adam_harness::prompt_selection::next_prompt_head(&malformed, &Default::default())
            .unwrap()
            .unwrap()
            .request()
            .request_id,
        "q"
    );
}

#[test]
fn authorization_cut_is_bound_to_the_actual_held_attempt_not_an_older_signin() {
    use adam_harness::authorization::{AuthorizationChallenge, set_pending_authorization};
    use adam_protocol::AuthorizationRequiredData;
    let challenge = |id: &str| -> AuthorizationChallenge {
        serde_json::from_value(json!({"name":id,
        "attemptId":id,"hookUrl":"private-callback","challenge":{"url":format!("private-url-{id}")}})).unwrap()
    };
    let mut session = HarnessSession {
        session_id: "session".into(),
        ..Default::default()
    };
    let mut saved = BTreeMap::new();
    for (sequence, id, slot) in [(1, "old", 10), (2, "current", 20)] {
        let challenge = challenge(id);
        let state = set_pending_authorization(session.state.as_ref(), &[challenge.clone()]);
        let state = adam_harness::clear_context::remember_authorization_coordinates(
            state,
            &[challenge.clone()],
            PendingInputBatchEvent {
                sequence,
                step_index: 0,
                turn_id: format!("turn_{sequence}"),
            },
        )
        .unwrap();
        session = session.with_state(Some(state));
        let event = StreamEventBody::AuthorizationRequired(AuthorizationRequiredData {
            description: "Sign in".into(),
            name: id.into(),
            sequence,
            step_index: 0,
            turn_id: format!("turn_{sequence}"),
            attempt_id: Some(id.into()),
            principal_id: None,
            principal_identity: None,
            authorization: Some(challenge.challenge),
            candidate_id: None,
            webhook_url: None,
        });
        let key = adam_harness::prompt_selection::published_request_owners(&session, &event)
            .unwrap()[0]
            .clone();
        saved.insert(
            key,
            Publication {
                position: Some(InboxPosition::cut("session".into(), "run".into(), slot)),
            },
        );
    }
    let saved = write(&session, saved).unwrap();
    let serialized = saved.state_value(KEY).unwrap().to_string();
    assert!(!serialized.contains("private-url") && !serialized.contains("private-callback"));
    let hold = HeldAdmission::for_session(&saved);
    assert!(!hold.permits(Some(&InboxPosition::cut(
        "session".into(),
        "run".into(),
        15
    ))));
    assert!(hold.permits(Some(&InboxPosition::cut(
        "session".into(),
        "run".into(),
        21
    ))));
}

fn saved_question_owners() -> (HarnessSession, Vec<String>) {
    let (session, first_event) = pending();
    let mut request = match &first_event {
        StreamEventBody::InputRequested(event) => event.requests[0].clone(),
        _ => unreachable!("pending fixture publishes a question"),
    };
    request.request_id = "q2".into();
    let event = PendingInputBatchEvent {
        sequence: 1,
        step_index: 1,
        turn_id: "turn_1".into(),
    };
    let session = append_pending_input_batch(
        &session,
        Some(event.clone()),
        None,
        vec![request.clone()],
        None,
        Vec::new(),
    );
    let session = adam_harness::prompt_selection::record_local_requests(&session).unwrap();
    let second_event = StreamEventBody::InputRequested(InputRequestedData {
        sequence: event.sequence,
        step_index: event.step_index,
        turn_id: event.turn_id,
        requests: vec![request],
    });
    let mut owners =
        adam_harness::prompt_selection::published_request_owners(&session, &first_event)
            .expect("first native question owner");
    owners.extend(
        adam_harness::prompt_selection::published_request_owners(&session, &second_event)
            .expect("second native question owner"),
    );
    assert_eq!(owners.len(), 2, "two distinct native question owners");
    let saved = owners
        .iter()
        .enumerate()
        .map(|(index, owner)| {
            (
                owner.clone(),
                Publication {
                    position: Some(InboxPosition::cut(
                        "session".into(),
                        "session".into(),
                        10 + index as u64,
                    )),
                },
            )
        })
        .collect();
    (
        write(&session, saved).expect("saved native question cuts"),
        owners,
    )
}

#[test]
fn selected_question_owners_require_every_saved_cut_from_the_actual_session_run() {
    let (session, owners) = saved_question_owners();
    assert!(question_owners_verified(&session, &owners, "session"));
    assert!(
        question_owners_verified(&session, &owners[..1], "session"),
        "unselected saved owners do not grant or block authority for the selected question",
    );
    let reopened: HarnessSession =
        serde_json::from_value(serde_json::to_value(&session).unwrap()).unwrap();
    assert!(question_owners_verified(&reopened, &owners, "session"));

    let mut saved = read(&session).unwrap();
    saved.remove(&owners[1]);
    let missing = write(&session, saved).unwrap();
    assert!(!question_owners_verified(&missing, &owners, "session"));
    assert!(question_owners_verified(&missing, &owners[..1], "session"));

    let mut saved = read(&session).unwrap();
    saved.get_mut(&owners[1]).unwrap().position = None;
    let unknown = write(&session, saved).unwrap();
    assert!(!question_owners_verified(&unknown, &owners, "session"));
    assert!(!question_owners_verified(
        &session.without_state_entry(KEY),
        &owners,
        "session",
    ));
}

#[test]
fn selected_question_owners_refuse_empty_duplicate_malformed_and_foreign_claims() {
    let (session, owners) = saved_question_owners();
    for native_run in ["", " ", "another-run"] {
        assert!(!question_owners_verified(&session, &owners, native_run));
    }
    for selected in [
        Vec::new(),
        vec![String::new()],
        vec![" ".into()],
        vec!["unknown-owner".into()],
        vec![owners[0].clone(), owners[0].clone()],
        vec![owners[0].clone(), "unknown-owner".into()],
    ] {
        assert!(!question_owners_verified(&session, &selected, "session"));
    }
    for malformed in [
        json!(null),
        json!([]),
        json!({"owner": "not a saved publication"}),
        json!({"owner": {"position": {"sessionId":"session","runId":"session","slot":"bad"}}}),
        json!({"owner": {"position": {"sessionId":"session","runId":"session","slot":10}, "unknown":true}}),
    ] {
        let malformed = session.with_state_entry(KEY, malformed);
        assert!(
            read(&malformed).is_err(),
            "malformed private map must fail decoding"
        );
        assert!(!question_owners_verified(&malformed, &owners, "session"));
    }
    for (session_id, run_id) in [
        ("foreign-session", "session"),
        ("session", "foreign-run"),
        ("foreign-session", "foreign-run"),
        ("", "session"),
        ("session", ""),
    ] {
        let mut saved = read(&session).unwrap();
        saved.get_mut(&owners[1]).unwrap().position =
            Some(InboxPosition::cut(session_id.into(), run_id.into(), 11));
        let foreign = write(&session, saved).unwrap();
        assert!(!question_owners_verified(&foreign, &owners, "session"));
        assert!(question_owners_verified(&foreign, &owners[..1], "session"));
    }
    let foreign = HarnessSession {
        session_id: "serialized-foreign-session".into(),
        ..session
    };
    assert!(!question_owners_verified(&foreign, &owners, "session"));
}
