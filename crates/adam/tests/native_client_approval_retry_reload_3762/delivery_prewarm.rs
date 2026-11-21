//! Prewarmed owners retain known controls until a first message or the actual native terminal.

use super::*;
use adam_client::delivery_session::DeliverySession;

async fn journal(fixture: &Fixture, id: &str) -> Vec<SessionJournalRecord> {
    chunks(fixture, id, PUBLICATION_RECEIPTS_STREAM)
        .await
        .iter()
        .enumerate()
        .map(|(index, bytes)| SessionJournalRecord::decode(bytes, index as u64).unwrap())
        .collect()
}

async fn public_facts(fixture: &Fixture, id: &str) -> Vec<Value> {
    chunks(fixture, id, SESSION_LINES_STREAM)
        .await
        .iter()
        .flat_map(|bytes| {
            let line: Value = serde_json::from_slice(bytes).unwrap();
            line["facts"].as_array().cloned().unwrap_or_default()
        })
        .collect()
}

fn count_public(facts: &[Value], kind: &str, receipt: &DeliveryReceipt) -> usize {
    facts
        .iter()
        .filter(|fact| fact["type"] == kind && fact["data"]["deliveryId"] == receipt.delivery_id)
        .count()
}

fn retention<'a>(events: &'a [Event], source: &str) -> Option<(&'a Event, &'a Event)> {
    let created=events.iter().find(|event| matches!(&event.data,
        EventData::StepCreated {step_name,input} if step_name == "deferPrewarmSessionControl" && input["eventId"] == source))?;
    assert!(created.correlation_id.is_some());
    let completed = events.iter().find(|event| {
        event.correlation_id == created.correlation_id
            && matches!(event.data, EventData::StepCompleted { .. })
    })?;
    let EventData::StepCompleted { result, .. } = &completed.data else {
        unreachable!()
    };
    assert_eq!(
        result,
        &json!(true),
        "known control retained from immutable actual native source ordering"
    );
    Some((created, completed))
}

/// Native retention completion of the sentinel follows the preceding three controls in FIFO order.
async fn classify_sentinel(fixture: &Fixture, delivery: &Delivery) {
    let receipt = delivery.receipt();
    let registrations = journal(fixture, &receipt.session_id).await;
    let registered = registrations
        .iter()
        .find_map(|record| match record {
            SessionJournalRecord::NativeIngress(record)
                if record
                    .registered
                    .iter()
                    .any(|entry| entry.delivery_id == receipt.delivery_id) =>
            {
                Some(record)
            }
            _ => None,
        })
        .expect("the real HTTP ACK already registered its guarded native source");
    let source = registered.event_id.clone();
    assert!(
        registered
            .registered
            .iter()
            .any(|entry| matches!(&entry.source,
        SessionNativeSource::Inbox {event_id,payload_ordinal:0,..} if event_id == &source))
    );
    bounded(async {
        loop {
            let events = native(fixture, &receipt.session_id).await;
            let created = events.iter().find(|event| matches!(&event.data,
                EventData::StepCreated {step_name,input} if step_name == "classifySessionIngressSource" && input["eventId"] == source));
            if let Some(created) = created {
                assert!(created.correlation_id.is_some());
                if let Some(completed) = events.iter().find(|event| event.correlation_id == created.correlation_id
                    && matches!(event.data,EventData::StepCompleted {..})) {
                    let EventData::StepCompleted {result,..} = &completed.data else {unreachable!()};
                    assert_eq!(result, &json!([]), "the actual sentinel is fresh, not an alias");
                    let ingress = events.iter().find(|event| event.event_id == source).unwrap();
                    assert_eq!(ingress.slot, registered.event_slot);
                    assert!(matches!(&ingress.data,EventData::HookReceived {payload,..}
                        if payload["kind"] == "cancel" && payload["turnId"].is_null()));
                    if let Some((retention_created,retention_completed))=retention(&events,&source) {
                        assert!(retention_completed.slot > ingress.slot);
                        eprintln!("native_prewarm_barrier={}",json!({"receipt":receipt,"registration":registered,
                            "ingress":ingress,"created":created,"completed":completed,
                            "retentionCreated":retention_created,"retentionCompleted":retention_completed}));
                        return;
                    }
                }
            }
            tokio::task::yield_now().await;
        }
    }).await;
}

async fn controls(fixture: &Fixture, session: &DeliverySession) -> Vec<Delivery> {
    let cancel = bounded(session.cancel(
        DeliveryCancelTarget::Current,
        DeliveryCommandOptions::default(),
    ))
    .await
    .unwrap();
    let clear = bounded(session.clear(DeliveryCommandOptions::default()))
        .await
        .unwrap();
    let compact = bounded(session.compact(DeliveryCommandOptions::default()))
        .await
        .unwrap();
    let sentinel = bounded(session.cancel(
        DeliveryCancelTarget::NoTurn,
        DeliveryCommandOptions::default(),
    ))
    .await
    .unwrap();
    classify_sentinel(fixture, &sentinel).await;
    let controls = vec![cancel, clear, compact, sentinel];
    let records = journal(fixture, session.id()).await;
    let events = native(fixture, session.id()).await;
    for control in &controls {
        assert_eq!(control.session_id(), session.id());
        let registered = records
            .iter()
            .find_map(|record| match record {
                SessionJournalRecord::NativeIngress(record)
                    if record
                        .registered
                        .iter()
                        .any(|entry| entry.delivery_id == control.delivery_id()) =>
                {
                    Some(record)
                }
                _ => None,
            })
            .expect("each actual ACK retained its registered native source");
        assert!(
            retention(&events, &registered.event_id).is_some(),
            "every known control reached its actual native retention completion"
        );
    }
    controls
}

async fn assert_unstarted(fixture: &Fixture, id: &str, allow_ready: bool) {
    assert!(
        chunks(fixture, id, SESSION_LINES_STREAM).await.is_empty(),
        "no physical started/admitted/settled line before first message or native terminal commit"
    );
    let info = fixture
        .database
        .stream_info(id, SESSION_LINES_STREAM)
        .await
        .unwrap();
    assert_eq!(info.tail_index, -1);
    assert!(!info.done);
    for record in journal(fixture, id).await {
        assert!(record.close().is_empty());
        assert!(
            !record
                .appends()
                .iter()
                .any(|append| append.name == SESSION_LINES_STREAM && !append.chunks.is_empty())
        );
        if let SessionJournalRecord::Publication(record) = record {
            let transition: adam_workflow::SessionPublicationTransition =
                serde_json::from_slice(&record.transition).unwrap();
            assert!(!transition.terminal.started);
            assert!(transition.terminal.admitted.is_empty());
            assert!(transition.terminal.consumed.is_empty());
            assert!(transition.terminal.settled.is_empty());
            if !allow_ready {
                assert!(transition.terminal.ready.is_none());
            }
        }
    }
    assert!(native(fixture,id).await.iter().all(|event| !matches!(&event.data,
        EventData::StepCreated {input,..} if input["input"]["control"] == "compact" || input["input"]["control"] == "clear")));
    for bytes in chunks(fixture, id, "default").await {
        for line in bytes
            .split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
        {
            let event: Value = serde_json::from_slice(line).unwrap();
            assert!(
                !event["type"]
                    .as_str()
                    .is_some_and(|kind| kind.starts_with("compaction."))
            );
        }
    }
    assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
    assert!(fixture.observed.policies.lock().unwrap().is_empty());
    evidence(fixture, id, "prewarm-no-public-start-or-maintenance").await;
}

fn assert_ignored(result: &DeliveryResult<Value>) {
    assert_eq!(result.outcome, DeliveryOutcome::Ignored);
    assert_eq!(result.status, RequestStatus::Completed);
    assert!(result.reply.is_none());
    assert!(matches!(result.data, adam_protocol::OutputPresence::Absent));
    assert!(result.error.is_none());
    assert!(result.interactions.is_empty());
}

async fn reopen(mut fixture: Fixture) -> Fixture {
    let directory = fixture._directory.take().unwrap();
    fixture.close().await; // Actual owner/ProcessLock joins, then the real SQLite pool closes.
    Fixture::start_delivery(directory, None).await
}

fn attach(fixture: &Fixture, id: &str) -> DeliverySession {
    client(fixture, Some("alice"))
        .delivery_sessions()
        .attach(DeliverySessionState {
            stream_version: SessionStreamVersion27,
            session_id: id.into(),
            next_line: 0,
        })
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn known_prewarm_controls_are_retained_then_ignored_when_first_message_starts_the_session() {
    let fixture = Fixture::start_delivery(tempfile::tempdir().unwrap(), None).await;
    let alice = client(&fixture, Some("alice"));
    let session = bounded(
        alice
            .delivery_sessions()
            .prewarm(DeliveryCommandOptions::default()),
    )
    .await
    .unwrap();
    let id = session.id().to_string();
    ready(&fixture, &id).await;
    owner_is_alice(&fixture, &id).await;
    let controls = controls(&fixture, &session).await;
    assert_unstarted(&fixture, &id, false).await;
    let first = bounded(session.send(
        "The actual first message opens normal approval.".into(),
        DeliverySendOptions::default(),
    ))
    .await
    .unwrap();
    let waiting = result(&first).await;
    assert_eq!(waiting.outcome, DeliveryOutcome::AwaitingInput);
    assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
    let mut expected = Vec::new();
    for control in &controls {
        let observed = result(control).await;
        assert_ignored(&observed);
        assert!(!observed.session_ended);
        expected.push((control.receipt().clone(), observed));
    }
    let facts = public_facts(&fixture, &id).await;
    assert_eq!(facts[0]["type"], "session.started");
    assert_eq!(
        facts
            .iter()
            .filter(|fact| fact["type"] == "session.started")
            .count(),
        1
    );
    for control in &controls {
        assert_eq!(
            count_public(&facts, "delivery.admitted", control.receipt()),
            1
        );
        assert_eq!(
            count_public(&facts, "delivery.consumed", control.receipt()),
            0
        );
        assert_eq!(
            count_public(&facts, "delivery.settled", control.receipt()),
            1
        );
    }
    assert!(native(&fixture,&id).await.iter().all(|event| !matches!(&event.data,
        EventData::StepCreated {input,..} if input["input"]["control"] == "compact" || input["input"]["control"] == "clear")));
    let approved = bounded(session.respond(
        answer(&waiting.interactions[0].interaction_id, "approve"),
        DeliveryRespondOptions {
            command: command("prewarm-approve-first"),
            ..Default::default()
        },
    ))
    .await
    .unwrap();
    let answered = result(&approved).await;
    assert_eq!(answered.outcome, DeliveryOutcome::Handled);
    assert_eq!(answered.reply.as_deref(), Some("CHANGE-SETTLED"));
    expected.push((first.receipt().clone(), waiting));
    expected.push((approved.receipt().clone(), answered));
    let ended = bounded(session.end(None, command("prewarm-end-after-first")))
        .await
        .unwrap();
    let end = result(&ended).await;
    assert!(end.session_ended);
    expected.push((ended.receipt().clone(), end));
    terminal(&fixture, &id).await;
    let proof = assert_terminal_source(&fixture, &id, EventType::RunCompleted).await;
    let observed = fixture.observed.clone();
    assert_eq!(observed.models.load(Ordering::SeqCst), 2);
    assert_eq!(observed.effects.load(Ordering::SeqCst), 1);
    assert_eq!(observed.policies.lock().unwrap().len(), 1);
    drop((controls, first, approved, ended, session, alice));
    let fixture = reopen(fixture).await;
    let session = attach(&fixture, &id);
    for (receipt, expected) in expected {
        assert_eq!(result(&session.delivery(receipt).unwrap()).await, expected);
    }
    let cold = assert_terminal_source(&fixture, &id, EventType::RunCompleted).await;
    assert_eq!(cold["nativeEvents"], proof["nativeEvents"]);
    assert_eq!(cold["journal"], proof["journal"]);
    assert_eq!(observed.models.load(Ordering::SeqCst), 2);
    assert_eq!(observed.effects.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
    drop(session);
    fixture.close().await;
}

#[expect(
    clippy::disallowed_methods,
    reason = "cold recovery may wait for the actual dead owner's 30-second lease without clock/owner rewrites"
)]
async fn cold_result(delivery: &Delivery) -> DeliveryResult<Value> {
    tokio::time::timeout(
        Duration::from_secs(65),
        delivery.result(DeliveryReadOptions::default()),
    )
    .await
    .expect("actual cold native owner recovers within its lease boundary")
    .unwrap()
}

async fn assert_first_line_is_terminal(
    fixture: &Fixture,
    id: &str,
    controls: &[DeliveryReceipt],
    end: &DeliveryReceipt,
) -> Value {
    let proof = assert_terminal_source(fixture, id, EventType::RunCompleted).await;
    let records = journal(fixture, id).await;
    let SessionJournalRecord::NativeTerminal(native) = records.last().unwrap() else {
        panic!("actual native terminal owns first line")
    };
    let range = native
        .ranges
        .iter()
        .find(|range| range.name == SESSION_LINES_STREAM)
        .unwrap();
    assert_eq!(range.first_index, 0);
    assert_eq!(range.chunk_count, 1);
    assert_eq!(chunks(fixture, id, SESSION_LINES_STREAM).await.len(), 1);
    for record in records.iter().take(records.len() - 1) {
        if let SessionJournalRecord::Publication(record) = record {
            let transition: adam_workflow::SessionPublicationTransition =
                serde_json::from_slice(&record.transition).unwrap();
            assert!(!transition.terminal.started);
            assert!(transition.terminal.admitted.is_empty());
            assert!(transition.terminal.settled.is_empty());
        }
    }
    let facts = public_facts(fixture, id).await;
    assert_eq!(facts.first().unwrap()["type"], "session.started");
    assert_eq!(facts.last().unwrap()["type"], "session.ended");
    assert_eq!(
        facts
            .iter()
            .filter(|fact| fact["type"] == "session.started")
            .count(),
        1
    );
    assert_eq!(
        facts
            .iter()
            .filter(|fact| fact["type"] == "session.ended")
            .count(),
        1
    );
    for receipt in controls.iter().chain(std::iter::once(end)) {
        assert_eq!(count_public(&facts, "delivery.admitted", receipt), 1);
        assert_eq!(count_public(&facts, "delivery.consumed", receipt), 0);
        assert_eq!(count_public(&facts, "delivery.settled", receipt), 1);
    }
    assert!(
        !facts
            .iter()
            .any(|fact| fact["type"] == "turn.started" || fact["type"] == "turn.settled")
    );
    proof
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn end_before_first_message_owns_start_and_close_at_the_actual_faulted_native_commit() {
    for mode in [ChaosMode::BeforeCommit, ChaosMode::AfterCommit] {
        let handle: FaultHandle = Arc::new(Mutex::new(None));
        let mut fixture =
            Fixture::start_delivery(tempfile::tempdir().unwrap(), Some((mode, handle.clone())))
                .await;
        let fault = handle.lock().unwrap().as_ref().unwrap().clone();
        let alice = client(&fixture, Some("alice"));
        let session = bounded(
            alice
                .delivery_sessions()
                .prewarm(DeliveryCommandOptions::default()),
        )
        .await
        .unwrap();
        let id = session.id().to_string();
        ready(&fixture, &id).await;
        owner_is_alice(&fixture, &id).await;
        let controls = controls(&fixture, &session).await;
        assert_unstarted(&fixture, &id, false).await;
        // Keep the actual terminal write fenced until the owner joins, so a fast retry cannot
        // erase the BeforeCommit observation. Cold reopen removes only this authored fault.
        fault.arm_event_failure(
            &id,
            EventType::RunCompleted,
            if mode == ChaosMode::BeforeCommit {
                usize::MAX
            } else {
                1
            },
        );
        let ended = bounded(session.end(
            Some("end a real prewarmed owner".into()),
            DeliveryCommandOptions::default(),
        ))
        .await
        .unwrap();
        let receipt = ended.receipt().clone();
        bounded(async {
            while fault.failures() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await;
        fixture.runtime.take().unwrap().shutdown().await;
        let failures = fault.failures();
        assert!(failures >= 1);
        let before = evidence(&fixture, &id, "prewarm-native-terminal-fault-before-cold").await;
        let receipts: Vec<_> = controls
            .iter()
            .map(|delivery| delivery.receipt().clone())
            .collect();
        if mode == ChaosMode::BeforeCommit {
            assert!(!fixture.database.get_run(&id).await.unwrap().is_terminal());
            assert!(native(&fixture, &id).await.iter().all(|event| !matches!(
                event.data,
                EventData::RunCompleted { .. }
                    | EventData::RunFailed { .. }
                    | EventData::RunCancelled { .. }
            )));
            assert_unstarted(&fixture, &id, true).await;
            assert!(journal(&fixture,&id).await.iter().any(|record| matches!(record,SessionJournalRecord::Publication(record)
                if serde_json::from_slice::<adam_workflow::SessionPublicationTransition>(&record.transition).unwrap().terminal.ready.is_some())));
        } else {
            assert_eq!(failures, 1);
            assert_first_line_is_terminal(&fixture, &id, &receipts, &receipt).await;
        }
        let observed = fixture.observed.clone();
        drop((controls, ended, session, alice, fault, handle));
        let fixture = reopen(fixture).await;
        let session = attach(&fixture, &id);
        let end = cold_result(&session.delivery(receipt.clone()).unwrap()).await;
        assert_eq!(end.outcome, DeliveryOutcome::Applied);
        assert!(end.session_ended);
        for receipt in &receipts {
            let control = cold_result(&session.delivery(receipt.clone()).unwrap()).await;
            assert_ignored(&control);
            assert!(control.session_ended);
        }
        let after = assert_first_line_is_terminal(&fixture, &id, &receipts, &receipt).await;
        if mode == ChaosMode::AfterCommit {
            assert_eq!(after["journal"], before["journal"]);
            assert_eq!(after["nativeEvents"], before["nativeEvents"]);
        }
        assert_eq!(observed.models.load(Ordering::SeqCst), 0);
        assert_eq!(observed.effects.load(Ordering::SeqCst), 0);
        assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 0);
        assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
        assert!(fixture.observed.policies.lock().unwrap().is_empty());
        eprintln!(
            "native_prewarm_fault={}",
            json!({"mode":format!("{mode:?}"),"failures":failures,"sessionId":id,"endReceipt":receipt})
        );
        drop(session);
        fixture.close().await;
    }
}
