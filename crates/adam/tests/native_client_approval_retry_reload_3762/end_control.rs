//! End controls use the authenticated HTTP owner and existing SQLite retirement path.
//! These assertions cover Session/hook/stream retirement, not general resource cleanup.

use super::*;

use adam_channel::invocation::{SESSION_OWNER_ATTRIBUTE, invocation_owner_key};
use adam_client::session::{ClientSession, SessionError};
use adam_client::session_controls::{EndOptions, SessionControlError};
use adam_client::types::CreateSessionOptions;
use adam_protocol::ResetSessionResult;
use adam_workflow::{EventData, HookPurpose, WorldError, WorldStore};

pub(super) fn client(fixture: &Fixture, caller: Option<&str>) -> Client {
    let mut options = ClientOptions::new(&fixture.host);
    options.headers =
        caller.map(|caller| HeadersValue::Static(vec![(HEADER.into(), caller.to_string())]));
    let http = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    Client::with_transport(
        options,
        Arc::new(ReqwestTransport::new(http)),
        Arc::new(TokioSleeper),
    )
}

async fn retirements(fixture: &Fixture, id: &str) -> Vec<Value> {
    adam_workflow::load_all_events(fixture.database.as_ref(), id)
        .await
        .unwrap()
        .into_iter()
        .filter_map(|event| match event.data {
            EventData::HookReceived { payload, .. } if payload["kind"] == "reset" => Some(payload),
            _ => None,
        })
        .collect()
}

pub(super) async fn session_ids(fixture: &Fixture) -> Vec<String> {
    let page = fixture
        .database
        .list_runs(adam_workflow::ListRunsParams {
            workflow_name: Some(adam_protocol::stable_workflow_names::workflow_entry_workflow_id()),
            limit: 16,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(
        !page.has_more,
        "bounded fixture session inventory must be complete"
    );
    let mut ids: Vec<_> = page.data.into_iter().map(|run| run.run_id).collect();
    ids.sort();
    ids
}

async fn inbox_tokens(fixture: &Fixture, id: &str) -> Vec<String> {
    fixture
        .database
        .list_hooks(id)
        .await
        .unwrap()
        .into_iter()
        .filter(|hook| !hook.disposed && hook.purpose == Some(HookPurpose::SessionInbox))
        .map(|hook| hook.token)
        .collect()
}

pub(super) async fn ready(fixture: &Fixture, id: &str) {
    let token = adam_protocol::inbox::session_inbox_hook_token(
        &adam_protocol::inbox::session_command_hook_token(id),
    );
    bounded(
        fixture
            .runtime
            .as_ref()
            .unwrap()
            .wait_for_hook(id, Some(&token)),
    )
    .await;
}

#[expect(
    clippy::disallowed_methods,
    reason = "external HTTP test waits for native terminal state, outside workflow bodies"
)]
pub(super) async fn terminal(fixture: &Fixture, id: &str) {
    bounded(async {
        loop {
            let run = fixture.database.get_run(id).await.unwrap();
            if run.is_terminal() {
                assert_eq!(run.retention, adam_workflow::RunRetention::Default);
                assert!(
                    run.retention_expires_at.is_some(),
                    "authored default retention uses the backend TTL, not permanent retention"
                );
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
}

async fn released(fixture: &Fixture, id: &str, tokens: &[String]) {
    assert!(!tokens.is_empty(), "capture actual native inbox ownership");
    for token in tokens {
        match fixture.database.get_hook_by_token(token).await {
            Ok(owner) => assert_ne!(owner.run_id, id, "retired owner retained {token}"),
            Err(WorldError::HookNotFound(_)) => {}
            Err(error) => panic!("could not establish inbox release: {error}"),
        }
    }
    assert!(inbox_tokens(fixture, id).await.is_empty());
}

pub(super) async fn owner_is_alice(fixture: &Fixture, id: &str) {
    let run = fixture.database.get_run(id).await.unwrap();
    assert_eq!(run.run_id, id);
    assert_eq!(
        run.attributes.get(SESSION_OWNER_ATTRIBUTE),
        Some(&invocation_owner_key(Some(&actor("alice")))),
        "HTTP creation captured the authenticated owner in actual SQLite metadata"
    );
    assert_eq!(run.retention, adam_workflow::RunRetention::Default);
}

async fn denied_control(session: &ClientSession, legacy: bool, status: u16) {
    let result = if legacy {
        bounded(session.reset(None)).await
    } else {
        bounded(session.end(None)).await
    };
    match result {
        Err(SessionControlError::Client(error)) => assert_eq!(error.status, status),
        Err(error) => panic!("expected HTTP denial, got {error}"),
        Ok(result) => panic!("unauthorized retirement succeeded: {result:?}"),
    }
}

async fn inactive_send(session: &ClientSession) {
    match bounded(session.send(
        UserContent::text("The retired ID must not accept this."),
        SendTurnOptions::default(),
    ))
    .await
    {
        Err(SessionError::Client(error)) => {
            assert_eq!(error.status, 409);
            assert_eq!(error.code.as_deref(), Some("session_not_active"));
        }
        Err(error) => panic!("expected terminal-session refusal, got {error}"),
        Ok(_) => panic!("a pinned retired Session accepted input"),
    }
}

async fn unchanged_after_old_controls(
    fixture: &Fixture,
    old: &ClientSession,
    successor: &ClientSession,
) {
    let sessions_before = session_ids(fixture).await;
    let before = fixture.history(successor.session_id()).await;
    let successor_hooks = inbox_tokens(fixture, successor.session_id()).await;
    assert!(!successor_hooks.is_empty());
    assert_eq!(
        bounded(old.end(None)).await.unwrap(),
        ResetSessionResult::NoActiveSession
    );
    assert_eq!(
        bounded(old.reset(None)).await.unwrap(),
        ResetSessionResult::NoActiveSession
    );
    inactive_send(old).await;
    assert_eq!(
        session_ids(fixture).await,
        sessions_before,
        "old controls cannot create a replacement"
    );
    assert_eq!(fixture.history(successor.session_id()).await, before);
    assert_eq!(
        inbox_tokens(fixture, successor.session_id()).await,
        successor_hooks
    );
    assert!(
        retirements(fixture, successor.session_id())
            .await
            .is_empty()
    );
    assert!(
        !fixture
            .database
            .get_run(successor.session_id())
            .await
            .unwrap()
            .is_terminal()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn end_requires_the_pinned_http_owner_and_stays_retired_after_sqlite_reopen() {
    let mut fixture = Fixture::start_owned(tempfile::tempdir().unwrap()).await;
    let alice = client(&fixture, Some("alice"));
    // This is an actual authenticated HTTP create, not manually populated owner metadata.
    let old = bounded(alice.sessions.prewarm(CreateSessionOptions::default()))
        .await
        .unwrap();
    let id = old.session_id().to_string();
    ready(&fixture, &id).await;
    owner_is_alice(&fixture, &id).await;
    assert_eq!(session_ids(&fixture).await, vec![id.clone()]);
    let original_state = old.state();
    let tokens = inbox_tokens(&fixture, &id).await;
    assert!(!tokens.is_empty());
    assert!(retirements(&fixture, &id).await.is_empty());
    for (caller, status) in [(Some("bob"), 403), (None, 401), (Some("invalid"), 401)] {
        let other = client(&fixture, caller)
            .sessions
            .attach(id.clone(), None)
            .unwrap();
        for legacy in [false, true] {
            denied_control(&other, legacy, status).await;
        }
        assert!(retirements(&fixture, &id).await.is_empty());
        assert_eq!(inbox_tokens(&fixture, &id).await, tokens);
        assert!(!fixture.database.get_run(&id).await.unwrap().is_terminal());
    }
    assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);

    assert_eq!(
        bounded(old.end(Some(EndOptions {
            reason: Some("Alice ended this exact conversation.".into()),
            signal: None,
        })))
        .await
        .unwrap(),
        ResetSessionResult::Reset {
            previous_session_id: id.clone()
        }
    );
    // The existing retirement ACK promises address release, separately from terminal output.
    released(&fixture, &id, &tokens).await;
    assert_eq!(old.state(), original_state);
    terminal(&fixture, &id).await;
    let retired = fixture.history(&id).await;
    assert_eq!(matching(&retired, "session.completed").len(), 1);
    assert_eq!(retired.last().unwrap()["type"], "session.completed");
    let commands = retirements(&fixture, &id).await;
    assert_eq!(commands.len(), 1);
    assert_eq!(
        commands[0]["reason"],
        "Alice ended this exact conversation."
    );
    assert_eq!(
        session_ids(&fixture).await,
        vec![id.clone()],
        "end and denied controls cannot create another Session"
    );
    let snapshot = bounded(old.snapshot(None)).await.unwrap();
    assert_eq!(snapshot.session.session_id, id);
    assert_eq!(
        old.state(),
        original_state,
        "snapshot does not retarget a handle"
    );

    // Only this explicit HTTP creation produces B. Operations on old A cannot find or end B.
    let successor = bounded(alice.sessions.prewarm(CreateSessionOptions::default()))
        .await
        .unwrap();
    assert_ne!(successor.session_id(), id);
    ready(&fixture, successor.session_id()).await;
    owner_is_alice(&fixture, successor.session_id()).await;
    unchanged_after_old_controls(&fixture, &old, &successor).await;
    assert_eq!(retirements(&fixture, &id).await, commands);
    assert_eq!(fixture.history(&id).await, retired);
    assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 0);
    let successor_id = successor.session_id().to_string();
    drop(successor);
    drop(old);
    drop(alice);
    let directory = fixture._directory.take().unwrap();
    fixture.close().await;

    // A fresh Engine/worker/host opens the same on-disk journal; no client snapshot supplies it.
    let fixture = Fixture::start_owned(directory).await;
    let alice = client(&fixture, Some("alice"));
    let old = alice
        .sessions
        .attach(id.clone(), Some(original_state.stream_index))
        .unwrap();
    let successor = alice.sessions.attach(successor_id.clone(), None).unwrap();
    ready(&fixture, &successor_id).await;
    owner_is_alice(&fixture, &id).await;
    assert!(fixture.database.get_run(&id).await.unwrap().is_terminal());
    released(&fixture, &id, &tokens).await;
    unchanged_after_old_controls(&fixture, &old, &successor).await;
    assert_eq!(fixture.history(&id).await, retired);
    assert_eq!(retirements(&fixture, &id).await, commands);
    let bob = client(&fixture, Some("bob"));
    let foreign = bob.sessions.attach(id.clone(), None).unwrap();
    denied_control(&foreign, false, 403).await;
    denied_control(&foreign, true, 403).await;
    assert!(bounded(foreign.snapshot(None)).await.is_err());
    let readable = bounded(old.snapshot(None)).await.unwrap();
    assert_eq!(readable.session.session_id, id);
    assert_eq!(old.state(), original_state);
    assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);

    // B still accepts an authenticated real turn after all old-ID controls and cold recovery.
    let response = bounded(successor.send(
        UserContent::text("Prepare the separate conversation's change."),
        SendTurnOptions::default(),
    ))
    .await
    .unwrap();
    let result = bounded(response.result::<Value>()).await.unwrap();
    assert_eq!(result.session_id, successor_id);
    assert_eq!(result.input_requests.len(), 1);
    assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
    assert!(retirements(&fixture, &successor_id).await.is_empty());
    assert_eq!(fixture.history(&id).await, retired);
    assert_eq!(
        bounded(successor.reset(None)).await.unwrap(),
        ResetSessionResult::Reset {
            previous_session_id: successor_id.clone()
        },
        "legacy /reset still runs the same retirement path"
    );
    terminal(&fixture, &successor_id).await;
    assert_eq!(retirements(&fixture, &successor_id).await.len(), 1);
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn store_end_retains_its_original_view_and_terminal_stream() {
    let fixture = Fixture::start_owned(tempfile::tempdir().unwrap()).await;
    let page = fixture.store(None);
    bounded(page.send(
        UserContent::text("Prepare an owned change."),
        SendTurnOptions::default(),
    ))
    .await
    .unwrap();
    let before = events(&page);
    let id = page.snapshot().session.unwrap().session_id;
    owner_is_alice(&fixture, &id).await;
    assert!(!page.snapshot().data.messages.is_empty());
    assert_eq!(matching(&before, "input.requested").len(), 1);
    let tokens = inbox_tokens(&fixture, &id).await;
    let models = fixture.observed.models.load(Ordering::SeqCst);
    assert_eq!(models, 1);
    assert_eq!(
        bounded(page.end()).await.unwrap(),
        ResetSessionResult::Reset {
            previous_session_id: id.clone()
        }
    );
    released(&fixture, &id, &tokens).await;
    bounded(async {
        while matching(&events(&page), "session.completed").is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    terminal(&fixture, &id).await;
    let after = events(&page);
    assert_eq!(&after[..before.len()], before.as_slice());
    assert_eq!(matching(&after, "session.completed").len(), 1);
    assert_eq!(page.snapshot().session.unwrap().session_id, id);
    assert!(!page.snapshot().data.messages.is_empty());
    assert_eq!(fixture.history(&id).await, after);
    assert_eq!(retirements(&fixture, &id).await.len(), 1);
    assert_eq!(session_ids(&fixture).await, vec![id.clone()]);
    assert_eq!(fixture.observed.models.load(Ordering::SeqCst), models);
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
    assert_eq!(
        bounded(page.end()).await.unwrap(),
        ResetSessionResult::NoActiveSession
    );
    assert_eq!(page.snapshot().session.unwrap().session_id, id);
    assert_eq!(events(&page), after);
    page.detach();
    drop(page);
    fixture.close().await;
}

/// An uncertain write evicts advisory routing; it cannot change a pinned public Session ID.
/// The native lost-ACK/dedup primitive itself is exercised by the owning Workflow fixtures.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pinned_owner_after_uncertain_end_never_retargets_an_explicit_successor() {
    use super::delivery_outcomes::{command, native, result};
    use adam_client::{DeliveryCancelTarget, DeliveryCommandOptions, DeliverySendOptions};
    use adam_workflow::testing::ChaosMode;

    let fault = Arc::new(Mutex::new(None));
    let fixture = Fixture::start_delivery(
        tempfile::tempdir().unwrap(),
        Some((ChaosMode::AfterCommit, fault.clone())),
    )
    .await;
    let alice = client(&fixture, Some("alice"));
    let old = bounded(
        alice
            .delivery_sessions()
            .prewarm(DeliveryCommandOptions::default()),
    )
    .await
    .unwrap();
    let id = old.id().to_string();
    ready(&fixture, &id).await;
    owner_is_alice(&fixture, &id).await;
    let warmed = bounded(old.cancel(DeliveryCancelTarget::NoTurn, command("warm-pinned-A")))
        .await
        .unwrap();
    // The ACK warms routing; this prewarm control settles only at the real terminal boundary.
    assert_eq!(warmed.session_id(), id);
    let fault = fault.lock().unwrap().clone().unwrap();
    fault.arm_event_failure(&id, adam_workflow::EventType::HookReceived, 1);
    assert!(
        bounded(old.end(
            Some("Unknown ACK stays bound to A.".into()),
            command("uncertain-end-A")
        ))
        .await
        .is_err(),
        "actual after-commit fault must reach the HTTP caller"
    );
    assert_eq!(fault.failures(), 1);
    let ended = bounded(
        fixture
            .database
            .wait_for_terminal_status(&id, Duration::from_secs(20)),
    )
    .await
    .unwrap();
    assert!(
        ended.is_terminal(),
        "the failed acknowledgement still committed A's actual End"
    );
    assert_eq!(
        result(&warmed).await.outcome,
        adam_protocol::DeliveryOutcome::Ignored
    );
    let retired = native(&fixture, &id).await;
    let ends: Vec<_> = retired
        .iter()
        .filter(|event| {
            matches!(&event.data,
        EventData::HookReceived {payload,..} if payload["kind"] == "reset")
        })
        .collect();
    assert_eq!(ends.len(), 1);

    // B exists only because Alice explicitly creates it after A retired.
    let successor = bounded(
        alice
            .delivery_sessions()
            .prewarm(DeliveryCommandOptions::default()),
    )
    .await
    .unwrap();
    assert_ne!(successor.id(), id);
    ready(&fixture, successor.id()).await;
    owner_is_alice(&fixture, successor.id()).await;
    let warm_b = bounded(successor.cancel(
        DeliveryCancelTarget::NoTurn,
        DeliveryCommandOptions::default(),
    ))
    .await
    .unwrap();
    assert_eq!(warm_b.session_id(), successor.id());
    let before = native(&fixture, successor.id()).await;
    let sources = |events: &[adam_workflow::Event]| {
        events
            .iter()
            .filter(|event| matches!(event.data, EventData::HookReceived { .. }))
            .map(|event| event.event_id.clone())
            .collect::<Vec<_>>()
    };
    let before_sources = sources(&before);
    let sessions = session_ids(&fixture).await;
    // Terminal recovery may refuse; no assertion forces an ACK after A's retirement.
    if let Ok(recovered) = bounded(old.end(
        Some("Unknown ACK stays bound to A.".into()),
        command("uncertain-end-A"),
    ))
    .await
    {
        assert_eq!(recovered.session_id(), id);
        assert!(result(&recovered).await.session_ended);
    }
    assert!(
        bounded(old.send(
            "Do not deliver old A work into B.".into(),
            DeliverySendOptions::default()
        ))
        .await
        .is_err()
    );
    assert_eq!(old.id(), id);
    assert_eq!(
        sources(&native(&fixture, successor.id()).await),
        before_sources
    );
    assert_eq!(
        session_ids(&fixture).await,
        sessions,
        "no implicit replacement Session"
    );
    assert_eq!(
        native(&fixture, &id).await,
        retired,
        "terminal A receives no new ingress"
    );
    assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
    assert!(fixture.observed.policies.lock().unwrap().is_empty());
    let ended_b = bounded(successor.end(None, DeliveryCommandOptions::default()))
        .await
        .unwrap();
    assert!(result(&ended_b).await.session_ended);
    assert_eq!(
        result(&warm_b).await.outcome,
        adam_protocol::DeliveryOutcome::Ignored
    );
    assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
    assert!(fixture.observed.policies.lock().unwrap().is_empty());
    fixture.close().await;
}

#[path = "delivery_alias_barrier.rs"]
mod delivery_alias_barrier;

mod delivery_alias {
    use super::super::delivery_outcomes::{
        answer, assert_alias_terminal_and_cold, chunks, command, evidence, native,
        native_ingress_ids, result,
    };
    use super::*;
    use adam_channel::delivery::{AcceptedCommand, CancelTarget, DeliveryCommand, DeliveryControl};
    use adam_client::{
        DeliveryCancelTarget, DeliveryCommandOptions, DeliveryRespondOptions, DeliverySendOptions,
    };
    use adam_protocol::{DeliveryOutcome, DeliveryReceipt, SendCommand};
    use adam_workflow::{
        Event, PUBLICATION_RECEIPTS_STREAM, SessionJournalRecord, SessionNativeSource,
    };

    async fn ingress(fixture: &Fixture, receipt: &DeliveryReceipt) -> Event {
        let events = native(fixture, &receipt.session_id).await;
        let raw = chunks(fixture, &receipt.session_id, PUBLICATION_RECEIPTS_STREAM).await;
        for (index, bytes) in raw.iter().enumerate() {
            if let SessionJournalRecord::NativeIngress(record) =
                SessionJournalRecord::decode(bytes, index as u64).unwrap()
                && record
                    .registered
                    .iter()
                    .any(|entry| entry.delivery_id == receipt.delivery_id)
            {
                let event = events
                    .iter()
                    .find(|event| event.event_id == record.event_id)
                    .unwrap();
                assert_eq!(event.slot, record.event_slot);
                return event.clone();
            }
        }
        panic!("canonical receipt has no actual registered native ingress");
    }

    fn payload(event: &Event) -> &Value {
        let EventData::HookReceived { payload, .. } = &event.data else {
            panic!("registered native source must be HookReceived");
        };
        payload
    }

    fn replay_command(original: &Event, work_key: Option<String>) -> DeliveryCommand {
        let source = payload(original);
        assert!(source.get("idempotencyKey").is_none_or(Value::is_null));
        if source["kind"] == "send" {
            let mut send: SendCommand = serde_json::from_value(source.clone()).unwrap();
            assert!(send.idempotency_key.is_none());
            send.delivery_id = work_key;
            DeliveryCommand::Send(send)
        } else {
            assert_eq!(source["kind"], "cancel");
            assert!(
                source.get("turnId").is_none(),
                "replay the actual current-turn selector"
            );
            DeliveryCommand::Control {
                action: DeliveryControl::Cancel {
                    target: CancelTarget::Current,
                    task_id: None,
                    tasks: None,
                },
                auth: Some(serde_json::from_value(source["auth"].clone()).unwrap()),
                idempotency_key: None,
                delivery_id: work_key,
                delivery: Some(serde_json::from_value(source["delivery"].clone()).unwrap()),
            }
        }
    }

    async fn replay(
        fixture: &Fixture,
        id: &str,
        original: &Event,
        work_key: Option<String>,
    ) -> AcceptedCommand {
        let command = replay_command(original, work_key);
        bounded(
            fixture
                .runtime
                .as_ref()
                .unwrap()
                .runtime
                .dispatch_delivery_session(id, command),
        )
        .await
        .unwrap()
    }

    async fn same_transport_repeats_and_changed_sources_refuse(
        fixture: &Fixture,
        id: &str,
        original: &Event,
        accepted: &AcceptedCommand,
        key: &str,
    ) {
        let hook_ids = |events: &[Event]| {
            events
                .iter()
                .filter(|event| matches!(event.data, EventData::HookReceived { .. }))
                .map(|event| event.event_id.clone())
                .collect::<Vec<_>>()
        };
        let before = hook_ids(&native(fixture, id).await);
        let admissions = native_ingress_ids(fixture, id).await;
        let duplicate = replay(fixture, id, original, Some(key.into())).await;
        assert_eq!(duplicate.receipt, accepted.receipt);
        assert_eq!(
            duplicate.acknowledgement, accepted.acknowledgement,
            "one actual transport identity returns the exact committed acknowledgement"
        );
        assert_eq!(hook_ids(&native(fixture, id).await), before);
        assert_eq!(native_ingress_ids(fixture, id).await, admissions);
        let actual = native(fixture, id)
            .await
            .into_iter()
            .find(|event| event.event_id == accepted.acknowledgement.as_ref().unwrap().receipt_id)
            .unwrap();
        assert_eq!(
            actual.resume_id.as_deref(),
            Some(key),
            "existing transport ID passes unchanged"
        );
        assert_eq!(
            payload(&actual)["delivery"],
            payload(original)["delivery"],
            "public logical delivery metadata stays unchanged across distinct transport ingress"
        );
        for change_auth in [false, true] {
            let mut changed = replay_command(original, Some(key.into()));
            match &mut changed {
                DeliveryCommand::Send(send) | DeliveryCommand::Respond(send) if change_auth => {
                    send.auth = Some(Some(actor("bob")));
                }
                DeliveryCommand::Send(send) | DeliveryCommand::Respond(send) => {
                    send.payload.message = Some(UserContent::text(
                        "Changed source body under the same transport ID.",
                    ))
                }
                DeliveryCommand::Control { auth, .. } if change_auth => {
                    *auth = Some(Some(actor("bob")))
                }
                DeliveryCommand::Control { action, .. } => *action = DeliveryControl::Clear,
            }
            assert!(
                bounded(
                    fixture
                        .runtime
                        .as_ref()
                        .unwrap()
                        .runtime
                        .dispatch_delivery_session(id, changed)
                )
                .await
                .is_err(),
                "same transport ID cannot acknowledge changed caller/body as the original source"
            );
            assert_eq!(
                hook_ids(&native(fixture, id).await),
                before,
                "a conflicting source is refused before native ingress"
            );
            assert_eq!(
                native_ingress_ids(fixture, id).await,
                admissions,
                "conflicting source cannot register a delivery admission"
            );
        }
    }

    async fn classified(fixture: &Fixture, accepted: &AcceptedCommand, canonical: &Event) {
        let receipt = &accepted.receipt;
        let ack = accepted.acknowledgement.as_ref().unwrap();
        assert_eq!(ack.session_id, receipt.session_id);
        assert_ne!(
            ack.receipt_id, canonical.event_id,
            "distinct physical ingress bypasses SDK retry dedup"
        );
        bounded(async {
            loop {
                let events = native(fixture, &receipt.session_id).await;
                let classified = events.iter().find(|event| matches!(&event.data,
                    EventData::StepCreated {step_name,input}
                    if step_name == "classifySessionIngressSource" && input["eventId"] == ack.receipt_id));
                if let Some(step) = classified {
                    assert!(step.correlation_id.is_some());
                    if let Some(done) = events.iter().find(|event| event.correlation_id == step.correlation_id
                        && matches!(event.data,EventData::StepCompleted { .. })) {
                        eprintln!("native_alias_classifier={}",json!({"created":step,"completed":done}));
                        let EventData::StepCompleted { result,.. } = &done.data else { unreachable!() };
                        assert_eq!(result,&json!([0]),"actual classifier selected the alias's native ordinal");
                        let raw = chunks(fixture, &receipt.session_id, PUBLICATION_RECEIPTS_STREAM).await;
                        let registrations: Vec<_> = raw.iter().enumerate().filter_map(|(index,bytes)| {
                            match SessionJournalRecord::decode(bytes,index as u64).unwrap() {
                                SessionJournalRecord::NativeIngress(record) => Some((index,record)),
                                _ => None,
                            }
                        }).collect();
                        let sources: Vec<_> = registrations.iter().flat_map(|(_,record)| &record.registered)
                            .filter(|entry| entry.delivery_id == receipt.delivery_id).collect();
                        assert!(matches!(&sources[0].source,SessionNativeSource::Inbox {event_id,payload_ordinal:0,..}
                            if event_id == &canonical.event_id));
                        let alias = sources.iter().find(|entry| matches!(&entry.source,
                            SessionNativeSource::Inbox {event_id,payload_ordinal:0,..} if event_id == &ack.receipt_id)).unwrap();
                        assert_eq!(alias.principal, sources[0].principal);
                        assert_eq!(alias.channel, sources[0].channel);
                        let original = payload(canonical);
                        let alias_event = events.iter().find(|event| event.event_id == ack.receipt_id).unwrap();
                        let alias_payload = payload(alias_event);
                        let mut original_semantics = original.as_object().unwrap().clone();
                        let mut alias_semantics = alias_payload.as_object().unwrap().clone();
                        original_semantics.remove("deliveryId");
                        alias_semantics.remove("deliveryId");
                        assert_eq!(alias_semantics, original_semantics,
                            "full actual payload/auth/metadata unchanged except transport work key");
                        assert!(alias_event.slot > canonical.slot);
                        assert!(done.slot > alias_event.slot);
                        eprintln!("native_delivery_alias={}",json!({"receipt":receipt,"canonical":canonical,
                            "alias":alias_event,"registrations":registrations,"classifierCreated":step,"classifierCompleted":done}));
                        return;
                    }
                }
                tokio::task::yield_now().await;
            }
        }).await;
    }

    async fn consumptions(fixture: &Fixture, receipt: &DeliveryReceipt) -> Vec<String> {
        chunks(fixture, &receipt.session_id, PUBLICATION_RECEIPTS_STREAM)
            .await
            .iter()
            .enumerate()
            .flat_map(|(index, bytes)| {
                match SessionJournalRecord::decode(bytes, index as u64).unwrap() {
                    SessionJournalRecord::Publication(record) => {
                        serde_json::from_slice::<adam_workflow::SessionPublicationTransition>(
                            &record.transition,
                        )
                        .unwrap()
                        .terminal
                        .consumed
                    }
                    _ => Vec::new(),
                }
            })
            .filter(|entry| entry.delivery_id == receipt.delivery_id)
            .map(|entry| entry.turn_id)
            .collect()
    }

    async fn native_consumption_producer(fixture: &Fixture, receipt: &DeliveryReceipt) -> String {
        let accepted = ingress(fixture, receipt).await;
        let records: Vec<_> = chunks(fixture, &receipt.session_id, PUBLICATION_RECEIPTS_STREAM)
            .await
            .iter()
            .enumerate()
            .filter_map(|(index, bytes)| {
                match SessionJournalRecord::decode(bytes, index as u64).unwrap() {
                    SessionJournalRecord::Publication(record) => {
                        let transition: adam_workflow::SessionPublicationTransition =
                            serde_json::from_slice(&record.transition).unwrap();
                        transition
                            .terminal
                            .consumed
                            .iter()
                            .any(|entry| entry.delivery_id == receipt.delivery_id)
                            .then_some(record)
                    }
                    _ => None,
                }
            })
            .collect();
        assert_eq!(
            records.len(),
            1,
            "one actual publication consumed this delivery"
        );
        let record = &records[0];
        let binding: Value = serde_json::from_slice(&record.binding).unwrap();
        assert_eq!(binding["run_id"], receipt.session_id);
        assert_eq!(binding["publisher_step_id"], record.key.step_id);
        assert_eq!(record.receipt.key, record.key);
        let producer = fixture
            .database
            .get_step(&receipt.session_id, &record.key.step_id)
            .await
            .unwrap();
        assert_eq!(producer.run_id, receipt.session_id);
        assert_eq!(producer.step_name, "turnStep");
        assert_eq!(producer.attempt, record.receipt.committed_attempt);
        assert_eq!(producer.input, binding["original_input"]);
        assert!(
            producer.input["input"]["deliveryOrigins"]
                .as_array()
                .unwrap()
                .iter()
                .any(|origin| origin["event_id"] == accepted.event_id)
        );
        record.key.step_id.clone()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn raw_aliases_classify_while_the_original_is_queued_then_original_consumes_once() {
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        let captured = Arc::new(Mutex::new(None));
        let (signal, gate, callback) = (entered.clone(), release.clone(), captured.clone());
        let fixture = Fixture::start_with_routes(
            move |app, observed| {
                super::delivery_alias_barrier::hold_completed_alias_turn(
                    app, observed, signal, gate, callback,
                )
            },
            true,
            Some(tempfile::tempdir().unwrap()),
        )
        .await;
        let alice = client(&fixture, Some("alice"));
        let (held, session) = bounded(alice.delivery_sessions().create(
            "Complete approved A behind an actual native callback barrier.".into(),
            DeliverySendOptions::default(),
        ))
        .await
        .unwrap();
        let waiting = result(&held).await;
        assert_eq!(waiting.outcome, DeliveryOutcome::AwaitingInput);
        let id = session.id();
        ready(&fixture, id).await;
        owner_is_alice(&fixture, id).await;
        let approved = bounded(session.respond(
            answer(&waiting.interactions[0].interaction_id, "approve"),
            DeliveryRespondOptions {
                command: command("approve-alias-held"),
                ..Default::default()
            },
        ))
        .await
        .unwrap();
        bounded(entered.notified()).await;
        let owners = consumptions(&fixture, approved.receipt()).await;
        assert_eq!(owners.len(), 1);
        let consumed_by = native_consumption_producer(&fixture, approved.receipt()).await;
        let callback = captured
            .lock()
            .unwrap()
            .clone()
            .expect("actual held Stop callback");
        let producer = super::delivery_alias_barrier::held_callback_producer(
            &fixture, id, &owners[0], &callback,
        )
        .await;
        let native = super::super::delivery_outcomes::native(&fixture, id).await;
        let consumed_complete = native
            .iter()
            .find(|event| {
                event.correlation_id.as_deref() == Some(consumed_by.as_str())
                    && matches!(event.data, adam_workflow::EventData::StepCompleted { .. })
            })
            .unwrap();
        let callback_start = native
            .iter()
            .find(|event| {
                event.correlation_id.as_deref() == Some(producer.as_str())
                    && matches!(event.data, adam_workflow::EventData::StepStarted { .. })
            })
            .unwrap();
        assert!(
            callback_start.slot > consumed_complete.slot,
            "the held callback belongs to the actual later continuation"
        );
        let held_step = fixture.database.get_step(id, &producer).await.unwrap();
        assert_eq!(held_step.status, adam_workflow::StepStatus::Running);
        let baseline = fixture.history(id).await;
        let models = fixture.observed.models.load(Ordering::SeqCst);
        assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 1);
        let canonical = bounded(session.send(
            "Queued B must run once after the callback releases A.".into(),
            DeliverySendOptions {
                options: SendTurnOptions {
                    turn_policy: Some(adam_client::types::TurnPolicy::Queue),
                    ..Default::default()
                },
                idempotency_key: None,
            },
        ))
        .await
        .unwrap();
        let original = ingress(&fixture, canonical.receipt()).await;
        let mut aliases = Vec::new();
        for work_key in [None, Some(format!("alias-work-{}", original.event_id))] {
            let alias = replay(&fixture, id, &original, work_key.clone()).await;
            assert_eq!(&alias.receipt, canonical.receipt());
            classified(&fixture, &alias, &original).await;
            if let Some(key) = work_key.as_deref() {
                same_transport_repeats_and_changed_sources_refuse(
                    &fixture, id, &original, &alias, key,
                )
                .await;
            } else {
                let actual = super::super::delivery_outcomes::native(&fixture, id)
                    .await
                    .into_iter()
                    .find(|event| {
                        event.event_id == alias.acknowledgement.as_ref().unwrap().receipt_id
                    })
                    .unwrap();
                assert!(
                    actual.resume_id.is_none(),
                    "logical delivery identity is not a native resume ID"
                );
            }
            assert!(
                consumptions(&fixture, canonical.receipt()).await.is_empty(),
                "registered aliases were classified before the canonical carrier was consumed"
            );
            assert_eq!(
                fixture.history(id).await,
                baseline,
                "queued alias cannot advance A beyond its callback barrier"
            );
            assert_eq!(fixture.observed.models.load(Ordering::SeqCst), models);
            assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 1);
            let current = fixture.database.get_step(id, &producer).await.unwrap();
            assert_eq!(current.status, adam_workflow::StepStatus::Running);
            aliases.push(alias);
        }
        release.add_permits(1);
        assert_eq!(result(&approved).await.outcome, DeliveryOutcome::Handled);
        let settled = result(&canonical).await;
        assert_eq!(settled.outcome, DeliveryOutcome::Handled);
        assert_eq!(settled.reply.as_deref(), Some("CHANGE-SETTLED"));
        assert_eq!(consumptions(&fixture, canonical.receipt()).await.len(), 1);
        assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 1);
        assert_eq!(fixture.observed.policies.lock().unwrap().len(), 1);
        assert_eq!(
            fixture.observed.models.load(Ordering::SeqCst),
            models + 1,
            "only the canonical queued model call runs after A is released"
        );
        for alias in aliases {
            let followed = adam_channel::delivery::create_delivery(
                alias,
                fixture.runtime.as_ref().unwrap().runtime.clone(),
            )
            .unwrap();
            assert_eq!(
                bounded(followed.result::<Value>(Default::default()))
                    .await
                    .unwrap(),
                settled
            );
        }
        evidence(
            &fixture,
            id,
            "queued-original-after-native-alias-classification",
        )
        .await;
        let ended = bounded(session.end(None, command("end-queued-alias")))
            .await
            .unwrap();
        assert!(result(&ended).await.session_ended);
        let receipts = vec![(canonical.receipt().clone(), settled)];
        drop((canonical, held, approved, ended, session, alice));
        assert_alias_terminal_and_cold(fixture, receipts, models + 1).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn raw_current_cancel_aliases_cannot_interrupt_a_later_approval_turn() {
        let fixture = Fixture::start_delivery(tempfile::tempdir().unwrap(), None).await;
        let alice = client(&fixture, Some("alice"));
        let (held, session) = bounded(alice.delivery_sessions().create(
            "Approval A is cancelled before any tool runs.".into(),
            DeliverySendOptions::default(),
        ))
        .await
        .unwrap();
        assert_eq!(result(&held).await.outcome, DeliveryOutcome::AwaitingInput);
        let id = session.id();
        ready(&fixture, id).await;
        let cancelled = bounded(session.cancel(
            DeliveryCancelTarget::Current,
            DeliveryCommandOptions::default(),
        ))
        .await
        .unwrap();
        let cancelled_result = result(&cancelled).await;
        assert_eq!(cancelled_result.outcome, DeliveryOutcome::Applied);
        let original = ingress(&fixture, cancelled.receipt()).await;
        // An actual Clear removes the cancelled conversation before the later approval journey.
        let cleared = bounded(session.clear(command("clear-cancelled-before-later-turn")))
            .await
            .unwrap();
        assert_eq!(result(&cleared).await.outcome, DeliveryOutcome::Applied);
        let later = bounded(session.send(
            "Later approval B must survive replayed cancellation A.".into(),
            DeliverySendOptions::default(),
        ))
        .await
        .unwrap();
        let waiting = result(&later).await;
        assert_eq!(waiting.outcome, DeliveryOutcome::AwaitingInput);
        let later_consumption = consumptions(&fixture, later.receipt()).await;
        assert_eq!(later_consumption.len(), 1);
        let baseline = fixture.history(id).await;
        let models = fixture.observed.models.load(Ordering::SeqCst);
        for work_key in [
            None,
            Some(format!("cancel-alias-work-{}", original.event_id)),
        ] {
            let alias = replay(&fixture, id, &original, work_key.clone()).await;
            assert_eq!(&alias.receipt, cancelled.receipt());
            classified(&fixture, &alias, &original).await;
            if let Some(key) = work_key.as_deref() {
                same_transport_repeats_and_changed_sources_refuse(
                    &fixture, id, &original, &alias, key,
                )
                .await;
            } else {
                let actual = native(&fixture, id)
                    .await
                    .into_iter()
                    .find(|event| {
                        event.event_id == alias.acknowledgement.as_ref().unwrap().receipt_id
                    })
                    .unwrap();
                assert!(
                    actual.resume_id.is_none(),
                    "logical delivery identity is not a native resume ID"
                );
            }
            let followed = adam_channel::delivery::create_delivery(
                alias,
                fixture.runtime.as_ref().unwrap().runtime.clone(),
            )
            .unwrap();
            assert_eq!(
                bounded(followed.result::<Value>(Default::default()))
                    .await
                    .unwrap(),
                cancelled_result
            );
            assert_eq!(
                fixture.history(id).await,
                baseline,
                "no pending gate or input resolution changed"
            );
            assert_eq!(
                consumptions(&fixture, later.receipt()).await,
                later_consumption
            );
            assert_eq!(
                result(&later).await,
                waiting,
                "later receipt retains its exact turn and interaction"
            );
            assert_eq!(fixture.observed.models.load(Ordering::SeqCst), models);
            assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
            assert!(fixture.observed.policies.lock().unwrap().is_empty());
            assert!(!fixture.database.get_run(id).await.unwrap().is_terminal());
        }
        let approved = bounded(session.respond(
            answer(&waiting.interactions[0].interaction_id, "approve"),
            DeliveryRespondOptions {
                command: command("approve-later-after-cancel-alias"),
                ..Default::default()
            },
        ))
        .await
        .unwrap();
        let approved_result = result(&approved).await;
        assert_eq!(approved_result.outcome, DeliveryOutcome::Handled);
        assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 1);
        assert_eq!(fixture.observed.policies.lock().unwrap().len(), 1);
        assert_eq!(fixture.observed.models.load(Ordering::SeqCst), models + 1);
        evidence(
            &fixture,
            id,
            "replayed-current-cancel-keeps-later-native-turn",
        )
        .await;
        let ended = bounded(session.end(None, command("end-cancel-alias")))
            .await
            .unwrap();
        assert!(result(&ended).await.session_ended);
        let receipts = vec![
            (cancelled.receipt().clone(), cancelled_result),
            (approved.receipt().clone(), approved_result),
        ];
        drop((
            held, cancelled, cleared, later, approved, ended, session, alice,
        ));
        assert_alias_terminal_and_cold(fixture, receipts, models + 1).await;
    }
}
