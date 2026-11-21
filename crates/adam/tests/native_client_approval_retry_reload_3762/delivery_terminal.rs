//! Exact native terminal faults with the real file store, followed by a fresh pool and Engine.

use super::*;

async fn public_facts(fixture: &Fixture, id: &str) -> Vec<Value> {
    chunks(fixture, id, SESSION_LINES_STREAM)
        .await
        .iter()
        .flat_map(|bytes| {
            let line: Value = serde_json::from_slice(bytes).unwrap();
            line.get("facts")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default()
        })
        .collect()
}
fn public_count(facts: &[Value], kind: &str, receipt: &DeliveryReceipt) -> usize {
    facts
        .iter()
        .filter(|fact| fact["type"] == kind && fact["data"]["deliveryId"] == receipt.delivery_id)
        .count()
}

#[expect(
    clippy::disallowed_methods,
    reason = "cold recovery may wait for the dead native worker's real 30-second lease; no owner or clock is rewritten"
)]
async fn cold_result(delivery: &Delivery) -> DeliveryResult<Value> {
    tokio::time::timeout(
        Duration::from_secs(65),
        delivery.result(DeliveryReadOptions::default()),
    )
    .await
    .expect("cold owner recovers through its actual lease boundary")
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actual_admin_terminal_faults_rollback_or_commit_once_then_cold_follow_the_same_receipt() {
    for mode in [ChaosMode::BeforeCommit, ChaosMode::AfterCommit] {
        let handle: FaultHandle = Arc::new(Mutex::new(None));
        let mut fixture =
            Fixture::start_delivery(tempfile::tempdir().unwrap(), Some((mode, handle.clone())))
                .await;
        let fault = handle.lock().unwrap().as_ref().unwrap().clone();
        let alice = client(&fixture, Some("alice"));
        let (initial, session) = bounded(alice.delivery_sessions().create(
            "Hold an actual owned approval before the administrative terminal fault.".into(),
            DeliverySendOptions::default(),
        ))
        .await
        .unwrap();
        let waiting = result(&initial).await;
        assert_eq!(waiting.outcome, DeliveryOutcome::AwaitingInput);
        let id = session.id().to_string();
        ready(&fixture, &id).await;
        owner_is_alice(&fixture, &id).await;
        assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
        let engine = fixture.runtime.as_ref().unwrap().engine.clone();
        // No running owner may race an observation of the fault boundary. Shutdown joins the
        // actual step tasks and releases TestRuntime's process guard; the HTTP host stays up.
        fixture.runtime.take().unwrap().shutdown().await;
        let queued = bounded(session.send(
            "Accepted while its owner is stopped.".into(),
            DeliverySendOptions {
                options: SendTurnOptions {
                    turn_policy: Some(adam_client::types::TurnPolicy::Queue),
                    ..Default::default()
                },
                idempotency_key: Some("unconsumed-admin".into()),
            },
        ))
        .await
        .unwrap();
        let receipt = queued.receipt().clone();
        let before_events = native(&fixture, &id).await;
        assert!(before_events.iter().any(|event| matches!(
            event.data,
            EventData::HookReceived {
                expected_purpose: Some(adam_workflow::HookPurpose::SessionInbox),
                ..
            }
        )));
        let before_journal = chunks(&fixture, &id, PUBLICATION_RECEIPTS_STREAM).await;
        assert!(
            before_journal.iter().enumerate().any(|(position, bytes)| {
                match SessionJournalRecord::decode(bytes, position as u64).unwrap() {
                    SessionJournalRecord::NativeIngress(record) => record
                        .registered
                        .iter()
                        .any(|registered| registered.delivery_id == receipt.delivery_id),
                    _ => false,
                }
            }),
            "the real ACK transaction already registered the exact native ingress"
        );
        let before_lines = chunks(&fixture, &id, SESSION_LINES_STREAM).await;
        let legacy = chunks(&fixture, &id, "default").await;
        assert_eq!(
            public_count(
                &public_facts(&fixture, &id).await,
                "delivery.admitted",
                &receipt
            ),
            0,
            "stopped owner did not manufacture admission before the native terminal transaction"
        );
        let models = fixture.observed.models.load(Ordering::SeqCst);
        fault.arm_event_failure(&id, EventType::RunCancelled, 1);
        let reported = bounded(engine.cancel_run(
            &id,
            Some("local fixture administrative cancellation".into()),
        ))
        .await;
        if mode == ChaosMode::BeforeCommit {
            assert!(
                reported.is_err(),
                "a rolled-back terminal write cannot report committed cancellation"
            );
        }
        eprintln!(
            "native_delivery_admin_fault={mode:?} reported_error={} failures={}",
            reported.is_err(),
            fault.failures()
        );
        assert_eq!(fault.failures(), 1);
        assert_eq!(
            chunks(&fixture, &id, "default").await,
            legacy,
            "native terminal epilog does not rewrite legacy event bytes"
        );
        match mode {
            ChaosMode::BeforeCommit => {
                assert_eq!(
                    serde_json::to_value(native(&fixture, &id).await).unwrap(),
                    serde_json::to_value(&before_events).unwrap()
                );
                assert_eq!(
                    chunks(&fixture, &id, PUBLICATION_RECEIPTS_STREAM).await,
                    before_journal
                );
                assert_eq!(
                    chunks(&fixture, &id, SESSION_LINES_STREAM).await,
                    before_lines
                );
                assert!(!fixture.database.get_run(&id).await.unwrap().is_terminal());
                assert!(
                    !fixture
                        .database
                        .stream_info(&id, SESSION_LINES_STREAM)
                        .await
                        .unwrap()
                        .done
                );
            }
            ChaosMode::AfterCommit => {
                assert_terminal_source(&fixture, &id, EventType::RunCancelled).await;
                let observed = result(&queued).await;
                assert_eq!(observed.outcome, DeliveryOutcome::Ignored);
                assert_eq!(observed.status, RequestStatus::Completed);
                assert!(observed.session_ended);
                assert!(observed.reply.is_none());
                assert!(matches!(
                    observed.data,
                    adam_protocol::OutputPresence::Absent
                ));
            }
        }
        let observations = fixture.observed.clone();
        let directory = fixture._directory.take().unwrap();
        drop((initial, queued, session, alice, engine, fault, handle));
        fixture.close().await; // The real pool closes after the owner has already joined.
        let fixture = Fixture::start_delivery(directory, None).await;
        let engine = fixture.runtime.as_ref().unwrap().engine.clone();
        // BeforeCommit retries the requested native cancellation; AfterCommit reconciles its
        // already committed source. Neither path sends another message or retargets a Session.
        bounded(engine.cancel_run(
            &id,
            Some("cold retry of the same administrative intent".into()),
        ))
        .await
        .unwrap();
        let alice = client(&fixture, Some("alice"));
        let cold = alice
            .delivery_sessions()
            .attach(DeliverySessionState {
                stream_version: SessionStreamVersion27,
                session_id: id.clone(),
                next_line: 0,
            })
            .unwrap();
        let observed = result(&cold.delivery(receipt.clone()).unwrap()).await;
        assert_eq!(observed.outcome, DeliveryOutcome::Ignored);
        assert!(observed.session_ended);
        assert!(observed.reply.is_none());
        let proof = assert_terminal_source(&fixture, &id, EventType::RunCancelled).await;
        let terminal_facts = public_facts(&fixture, &id).await;
        assert_eq!(
            public_count(&terminal_facts, "delivery.admitted", &receipt),
            1
        );
        assert_eq!(
            public_count(&terminal_facts, "delivery.consumed", &receipt),
            0
        );
        assert_eq!(
            public_count(&terminal_facts, "delivery.settled", &receipt),
            1
        );
        assert_eq!(
            terminal_facts
                .iter()
                .filter(|fact| fact["type"] == "session.ended")
                .count(),
            1
        );
        let held_turn = waiting
            .interactions
            .iter()
            .find_map(|entry| entry.turn_id.as_deref())
            .expect("actual held turn owner");
        assert!(
            terminal_facts
                .iter()
                .any(|fact| fact["type"] == "turn.settled"
                    && fact["data"]["turnId"] == held_turn
                    && fact["data"]["outcome"] == "cancelled")
        );
        bounded(engine.cancel_run(&id, None)).await.unwrap();
        let repeated = assert_terminal_source(&fixture, &id, EventType::RunCancelled).await;
        assert_eq!(repeated["journal"], proof["journal"]);
        assert_eq!(repeated["nativeEvents"], proof["nativeEvents"]);
        assert_eq!(session_ids(&fixture).await, vec![id]);
        assert_eq!(observations.models.load(Ordering::SeqCst), models);
        assert_eq!(observations.effects.load(Ordering::SeqCst), 0);
        assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 0);
        assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
        drop((cold, alice, engine));
        fixture.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn end_runcompleted_write_fault_cold_replay_retains_one_actual_final_commit() {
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
        fault.arm_event_failure(&id, EventType::RunCompleted, 1);
        let ended = bounded(session.end(
            Some("faulted native completion".into()),
            command("faulted-end"),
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
        // Stop and join the actual worker before changing pools. Its journal may already have
        // reconciled a lost ACK; the immutable native event/receipt below decides that fact.
        fixture.runtime.take().unwrap().shutdown().await;
        let before = evidence(&fixture, &id, "end-fault-before-cold").await;
        if mode == ChaosMode::AfterCommit {
            assert_terminal_source(&fixture, &id, EventType::RunCompleted).await;
        } else if !fixture.database.get_run(&id).await.unwrap().is_terminal() {
            assert!(
                !fixture
                    .database
                    .stream_info(&id, SESSION_LINES_STREAM)
                    .await
                    .unwrap()
                    .done
            );
            assert_eq!(
                public_count(
                    &public_facts(&fixture, &id).await,
                    "delivery.settled",
                    &receipt
                ),
                0,
                "an uncommitted RunCompleted cannot publish the final delivery settlement"
            );
        }
        assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 0);
        assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
        let directory = fixture._directory.take().unwrap();
        drop((ended, session, alice, fault, handle));
        fixture.close().await;
        let fixture = Fixture::start_delivery(directory, None).await;
        let alice = client(&fixture, Some("alice"));
        let store = DeliveryStore::new(
            alice.sessions.context(),
            DeliveryStoreInit {
                session: Some(DeliverySessionState {
                    stream_version: SessionStreamVersion27,
                    session_id: id.clone(),
                    next_line: 0,
                }),
                ..Default::default()
            },
        )
        .unwrap();
        let observed = cold_result(&store.follow(receipt.clone()).unwrap()).await;
        assert_eq!(observed.outcome, DeliveryOutcome::Applied);
        assert!(observed.session_ended);
        terminal(&fixture, &id).await;
        let after = assert_terminal_source(&fixture, &id, EventType::RunCompleted).await;
        assert_eq!(
            public_count(
                &public_facts(&fixture, &id).await,
                "delivery.settled",
                &receipt
            ),
            1
        );
        if mode == ChaosMode::AfterCommit {
            assert_eq!(after["journal"], before["journal"]);
            assert_eq!(after["nativeEvents"], before["nativeEvents"]);
        }
        assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 0);
        assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
        store.detach();
        drop((store, alice));
        fixture.close().await;
    }
}

fn generic_address(
    fixture: &Fixture,
    token: &str,
) -> adam_channel::channel_address::ChannelAddress {
    adam_channel::channel_address::create_channel_address(
        &adam_channel::channel_address::ChannelAddressInput {
            adapter: adam_channel::http_adapter::http_adapter(),
            channel_name: "eve".into(),
            metadata: Some(adam_channel::delivery_metadata::ChannelDeliverySource {
                channel_kind: "http".into(),
                channel_name: "eve".into(),
                ..Default::default()
            }),
            runtime: fixture.runtime.as_ref().unwrap().runtime.clone(),
            turn_policy: Some(adam_protocol::TurnPolicy::Queue),
            task_delivery_policy: None,
        },
        token,
    )
    .unwrap()
}
fn address_send(key: &str) -> adam_channel::channel_address::ChannelAddressDeliveryOptions {
    adam_channel::channel_address::ChannelAddressDeliveryOptions {
        auth: Some(actor("alice")),
        idempotency_key: Some(key.into()),
        turn_policy: Some(adam_protocol::TurnPolicy::Queue),
        ..Default::default()
    }
}
fn address_control(key: &str) -> adam_channel::delivery::DeliveryControlOptions {
    adam_channel::delivery::DeliveryControlOptions {
        auth: Some(Some(actor("alice"))),
        idempotency_key: Some(key.into()),
        ..Default::default()
    }
}
async fn address_result(delivery: &adam_channel::delivery::Delivery) -> DeliveryResult<Value> {
    bounded(delivery.result(Default::default())).await.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actual_generic_address_receipts_use_the_winning_owner_through_controls_and_cold_follow() {
    let mut fixture = Fixture::start_delivery(tempfile::tempdir().unwrap(), None).await;
    let address = generic_address(&fixture, "real-generic-delivery-address");
    assert!(bounded(address.resolve_session()).await.unwrap().is_none());
    let (left, right) = bounded(async {
        tokio::join!(
            address.send_delivery(
                UserContent::text("First competing native address send."),
                address_send("address-left")
            ),
            address.send_delivery(
                UserContent::text("Second competing native address send."),
                address_send("address-right")
            )
        )
    })
    .await;
    let (left, right) = (left.unwrap(), right.unwrap());
    let winner = bounded(address.resolve_session()).await.unwrap().unwrap();
    let id = winner.id.clone();
    assert_eq!(left.receipt().session_id, id);
    assert_eq!(
        right.receipt().session_id,
        id,
        "continuation conflict returns the actual winner receipt, never the losing proposed RunCreated"
    );
    let raw = chunks(&fixture, &id, PUBLICATION_RECEIPTS_STREAM).await;
    let initial = raw
        .iter()
        .enumerate()
        .find_map(|(index, bytes)| {
            match SessionJournalRecord::decode(bytes, index as u64).unwrap() {
                SessionJournalRecord::NativeStart(record) => record
                    .registered
                    .first()
                    .map(|registered| registered.delivery_id.clone()),
                _ => None,
            }
        })
        .expect("actual winning NativeStart registers its initial delivery");
    let (first, queued) = if left.receipt().delivery_id == initial {
        (&left, &right)
    } else {
        assert_eq!(right.receipt().delivery_id, initial);
        (&right, &left)
    };
    let waiting = address_result(first).await;
    assert_eq!(waiting.outcome, DeliveryOutcome::AwaitingInput);
    let request = waiting
        .interactions
        .iter()
        .find_map(|interaction| {
            (!interaction.interaction_id.is_empty()).then(|| interaction.interaction_id.clone())
        })
        .unwrap();
    let answered = bounded(address.respond_delivery(
        response(&request, "approve"),
        adam_channel::session::SessionRespondOptions {
            auth: Some(actor("alice")),
            idempotency_key: Some("address-answer".into()),
            ..Default::default()
        },
    ))
    .await
    .unwrap();
    let answer_result = address_result(&answered).await;
    assert_eq!(answer_result.outcome, DeliveryOutcome::Handled);
    assert_eq!(answer_result.reply.as_deref(), Some("CHANGE-SETTLED"));
    assert_eq!(
        address_result(queued).await.outcome,
        DeliveryOutcome::Handled
    );
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 1);
    let control_models = fixture.observed.models.load(Ordering::SeqCst);
    let control_effects = fixture.observed.effects.load(Ordering::SeqCst);
    let no_turn = bounded(address.cancel_delivery(
        adam_channel::delivery::CancelTarget::NoTurn,
        None,
        None,
        address_control("address-no-turn"),
    ))
    .await
    .unwrap();
    assert_eq!(
        address_result(&no_turn).await.outcome,
        DeliveryOutcome::Ignored
    );
    let clear = bounded(address.clear_delivery(address_control("address-clear")))
        .await
        .unwrap();
    assert_eq!(
        address_result(&clear).await.outcome,
        DeliveryOutcome::Applied
    );
    let compact = bounded(address.compact_delivery(address_control("address-compact-empty")))
        .await
        .unwrap();
    assert_eq!(
        address_result(&compact).await.outcome,
        DeliveryOutcome::Applied
    );
    assert_eq!(
        fixture.observed.models.load(Ordering::SeqCst),
        control_models
    );
    assert_eq!(
        fixture.observed.effects.load(Ordering::SeqCst),
        control_effects
    );
    let ended = bounded(address.end_delivery(
        Some("actual generic address end".into()),
        address_control("address-end"),
    ))
    .await
    .unwrap();
    let end_result = address_result(&ended).await;
    assert!(end_result.session_ended);
    assert_eq!(end_result.outcome, DeliveryOutcome::Applied);
    assert_eq!(
        address_result(&address.follow_delivery(answered.receipt().clone()).unwrap()).await,
        answer_result
    );
    let proof = assert_terminal_source(&fixture, &id, EventType::RunCompleted).await;
    for receipt in [left.receipt(), right.receipt(), answered.receipt()] {
        assert_eq!(
            public_count(
                &public_facts(&fixture, &id).await,
                "delivery.admitted",
                receipt
            ),
            1
        );
        assert_eq!(
            public_count(
                &public_facts(&fixture, &id).await,
                "delivery.settled",
                receipt
            ),
            1
        );
    }
    let created = native(&fixture, &id).await;
    assert!(
        created.iter().any(
            |event| matches!(&event.data,EventData::RunCreated { input,.. }
        if input["serializedContext"]["eve.auth"] == serde_json::to_value(actor("alice")).unwrap())
        ),
        "generic address uses actual Alice auth; no HTTP owner attribute is manufactured"
    );
    let answer_receipt = answered.receipt().clone();
    let end_receipt = ended.receipt().clone();
    let observed = fixture.observed.clone();
    let directory = fixture._directory.take().unwrap();
    drop((
        left, right, answered, no_turn, clear, compact, ended, winner, address,
    ));
    fixture.close().await;
    let fixture = Fixture::start_delivery(directory, None).await;
    let address = generic_address(&fixture, "real-generic-delivery-address");
    assert_eq!(
        address_result(&address.follow_delivery(answer_receipt).unwrap()).await,
        answer_result
    );
    assert_eq!(
        address_result(&address.follow_delivery(end_receipt).unwrap()).await,
        end_result
    );
    let cold = assert_terminal_source(&fixture, &id, EventType::RunCompleted).await;
    assert_eq!(cold["nativeEvents"], proof["nativeEvents"]);
    assert_eq!(cold["journal"], proof["journal"]);
    assert_eq!(observed.effects.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
    drop(address);
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actual_address_write_ack_loss_never_creates_or_follows_a_replacement_implicitly() {
    let handle: FaultHandle = Arc::new(Mutex::new(None));
    let mut fixture = Fixture::start_delivery(
        tempfile::tempdir().unwrap(),
        Some((ChaosMode::AfterCommit, handle.clone())),
    )
    .await;
    let fault = handle.lock().unwrap().as_ref().unwrap().clone();
    let address = generic_address(&fixture, "address-unknown-native-write");
    let initial = bounded(address.send_delivery(
        UserContent::text("Hold the original address owner."),
        address_send("address-original"),
    ))
    .await
    .unwrap();
    assert_eq!(
        address_result(&initial).await.outcome,
        DeliveryOutcome::AwaitingInput
    );
    let old = initial.receipt().session_id.clone();
    ready(&fixture, &old).await;
    let engine = fixture.runtime.as_ref().unwrap().engine.clone();
    fixture.runtime.take().unwrap().shutdown().await;
    let before_sessions = session_ids(&fixture).await;
    fault.arm_event_failure(&old, EventType::HookReceived, 1);
    let written = bounded(address.send_delivery(
        UserContent::text("Do not retarget this committed address write."),
        address_send("unknown-address-write"),
    ))
    .await;
    assert_eq!(fault.failures(), 1);
    assert_eq!(
        session_ids(&fixture).await,
        before_sessions,
        "a write-stage error/unknown ACK cannot create another Session"
    );
    let events = native(&fixture, &old).await;
    let expected = serde_json::to_value(UserContent::text(
        "Do not retarget this committed address write.",
    ))
    .unwrap();
    let writes: Vec<_> = events
        .iter()
        .filter(|event| {
            matches!(&event.data, EventData::HookReceived { payload, .. }
                if payload["kind"] == "send"
                    && payload["payload"].get("message") == Some(&expected))
        })
        .collect();
    assert_eq!(
        writes.len(),
        1,
        "the actual native HookReceived committed once despite its lost ACK"
    );
    let raw = chunks(&fixture, &old, PUBLICATION_RECEIPTS_STREAM).await;
    let registered = raw
        .iter()
        .enumerate()
        .find_map(|(position, bytes)| {
            match SessionJournalRecord::decode(bytes, position as u64).unwrap() {
                SessionJournalRecord::NativeIngress(record)
                    if record.event_id == writes[0].event_id =>
                {
                    record.registered.first().cloned()
                }
                _ => None,
            }
        })
        .expect(
            "recover actual public receipt from the same committed native ingress, not a new send",
        );
    let receipt = DeliveryReceipt {
        session_id: old.clone(),
        delivery_id: registered.delivery_id,
    };
    if let Ok(delivery) = &written {
        assert_eq!(delivery.receipt(), &receipt);
    }
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
    bounded(engine.cancel_run(
        &old,
        Some("retire old address after actual unknown ACK".into()),
    ))
    .await
    .unwrap();
    let ignored = address_result(&address.follow_delivery(receipt.clone()).unwrap()).await;
    assert_eq!(ignored.outcome, DeliveryOutcome::Ignored);
    assert!(ignored.session_ended);
    let old_proof = assert_terminal_source(&fixture, &old, EventType::RunCancelled).await;
    // This explicit later user send alone is allowed to create the new owner.
    let successor = bounded(address.send_delivery(
        UserContent::text("Explicit replacement after retirement."),
        address_send("explicit-address-successor"),
    ))
    .await
    .unwrap();
    let next = successor.receipt().session_id.clone();
    assert_ne!(next, old);
    let successor_run = fixture.database.get_run(&next).await.unwrap();
    assert_eq!(
        successor_run.retention,
        adam_workflow::RunRetention::Default
    );
    assert!(successor_run.expired_at.is_none());
    assert_eq!(
        bounded(address.resolve_session())
            .await
            .unwrap()
            .unwrap()
            .id,
        next
    );
    assert_eq!(
        address_result(&address.follow_delivery(receipt.clone()).unwrap()).await,
        ignored,
        "follow remains pinned to the old receipt even while the dynamic address owns its successor"
    );
    let directory = fixture._directory.take().unwrap();
    let successor_receipt = successor.receipt().clone();
    drop((initial, written, successor, address, engine, fault, handle));
    fixture.close().await;
    let fixture = Fixture::start_delivery(directory, None).await;
    let address = generic_address(&fixture, "address-unknown-native-write");
    assert_eq!(
        address_result(&address.follow_delivery(receipt).unwrap()).await,
        ignored
    );
    assert_eq!(
        address_result(&address.follow_delivery(successor_receipt).unwrap())
            .await
            .outcome,
        DeliveryOutcome::AwaitingInput
    );
    let cold = assert_terminal_source(&fixture, &old, EventType::RunCancelled).await;
    assert_eq!(cold["nativeEvents"], old_proof["nativeEvents"]);
    assert_eq!(cold["journal"], old_proof["journal"]);
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
    let ended = bounded(address.end_delivery(None, address_control("end-explicit-successor")))
        .await
        .unwrap();
    assert!(address_result(&ended).await.session_ended);
    drop((ended, address));
    fixture.close().await;
}
