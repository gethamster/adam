//! Unsupported raw controls use the actual guarded native inbox; this is not a new HTTP API.

use super::*;
use adam_client::delivery_session::DeliverySession;
use adam_workflow::{Engine, Hook, HookPurpose, WorldError};
use std::sync::atomic::AtomicBool;
#[derive(Default)]
struct ModelGate {
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    active: AtomicBool,
    abandoned: AtomicBool,
}
struct InModel(Arc<ModelGate>, bool);
impl Drop for InModel {
    fn drop(&mut self) {
        self.0.active.store(false, Ordering::SeqCst);
        if !self.1 {
            self.0.abandoned.store(true, Ordering::SeqCst);
        }
    }
}
async fn fixture(
    gate: Option<Arc<ModelGate>>,
    fault: Option<(ChaosMode, FaultHandle, bool)>,
) -> Fixture {
    Fixture::start_with_routes(
        move |app, observed| {
            let mut app = app;
            if let Some(gate) = gate {
                let models = observed.clone();
                let model = MockModel::respond_async(move |request| {
                    let gate = gate.clone();
                    let observed = models.clone();
                    Box::pin(async move {
                        let call = observed.models.fetch_add(1, Ordering::SeqCst);
                        if call == 0 {
                            let mut active = InModel(gate.clone(), false);
                            gate.active.store(true, Ordering::SeqCst);
                            gate.entered.notify_one();
                            gate.release.notified().await;
                            active.1 = true;
                        }
                        Ok(
                            if request
                                .tool_results
                                .iter()
                                .any(|result| result.name == TOOL)
                            {
                                MockModelResponse::from("CHANGE-SETTLED")
                            } else {
                                MockModelResponse {
                                    tool_calls: vec![MockModelToolCall {
                                        name: TOOL.into(),
                                        input: Some(json!({"service":"api"})),
                                        id: Some(CALL.into()),
                                    }],
                                    ..Default::default()
                                }
                            },
                        )
                    })
                });
                app = app.with_model(Arc::new(model) as SharedModel);
            }
            // Preserve the existing real agent/model reference, retention and Alice tool policy.
            app = configure_delivery_app(app, observed, None);
            if let Some((mode, output, first_line)) = fault {
                let original = app.store_wrapper.take().unwrap();
                app = app.with_store(move |inner| {
                    let wrapped = ChaosStore::new(original(inner), usize::MAX, mode);
                    let wrapped = if first_line {
                        wrapped.with_stream_event_failures(
                            SESSION_LINES_STREAM,
                            "session.started",
                            1,
                        )
                    } else {
                        wrapped
                    };
                    let wrapped = Arc::new(wrapped);
                    *output.lock().unwrap() = Some(wrapped.clone());
                    wrapped
                });
            }
            app
        },
        true,
        Some(tempfile::tempdir().unwrap()),
    )
    .await
}
async fn journal(fixture: &Fixture, id: &str) -> Vec<SessionJournalRecord> {
    chunks(fixture, id, PUBLICATION_RECEIPTS_STREAM)
        .await
        .iter()
        .enumerate()
        .map(|(index, bytes)| SessionJournalRecord::decode(bytes, index as u64).unwrap())
        .collect()
}
async fn public(fixture: &Fixture, id: &str) -> Vec<Value> {
    chunks(fixture, id, SESSION_LINES_STREAM)
        .await
        .iter()
        .flat_map(|bytes| {
            let line: Value = serde_json::from_slice(bytes).unwrap();
            line["facts"].as_array().cloned().unwrap_or_default()
        })
        .collect()
}
struct Inbox {
    engine: Arc<Engine>,
    hook: Hook,
    template: Value,
}
impl Inbox {
    async fn from_http(fixture: &Fixture, session: &DeliverySession) -> (Self, Delivery) {
        let seed = bounded(session.cancel(
            DeliveryCancelTarget::NoTurn,
            DeliveryCommandOptions::default(),
        ))
        .await
        .unwrap();
        let records = journal(fixture, session.id()).await;
        let registered = records
            .iter()
            .find_map(|record| match record {
                SessionJournalRecord::NativeIngress(record)
                    if record
                        .registered
                        .iter()
                        .any(|entry| entry.delivery_id == seed.delivery_id()) =>
                {
                    Some(record)
                }
                _ => None,
            })
            .unwrap();
        let events = native(fixture, session.id()).await;
        let event = events
            .iter()
            .find(|event| event.event_id == registered.event_id)
            .unwrap();
        assert_eq!(event.slot, registered.event_slot);
        let EventData::HookReceived {
            payload,
            expected_purpose: Some(HookPurpose::SessionInbox),
            ..
        } = &event.data
        else {
            panic!("actual guarded HTTP ingress")
        };
        assert_eq!(
            payload["auth"],
            serde_json::to_value(actor("alice")).unwrap()
        );
        let hook = fixture
            .database
            .get_hook(event.correlation_id.as_ref().unwrap())
            .await
            .unwrap();
        assert_eq!(hook.run_id, session.id());
        assert_eq!(hook.metadata.as_ref().unwrap()["sessionId"], session.id());
        assert!(hook.is_system && !hook.is_webhook && !hook.disposed);
        assert!(events.iter().any(|event| event.correlation_id.as_deref()==Some(hook.hook_id.as_str())
            && matches!(&event.data,EventData::HookCreated {token,purpose:Some(HookPurpose::SessionInbox),metadata:Some(metadata),..}
                if token==&hook.token && metadata["sessionId"]==session.id())));
        let inbox = Self {
            engine: fixture.runtime.as_ref().unwrap().engine.clone(),
            hook,
            template: payload.clone(),
        };
        wait_step(
            fixture,
            session.id(),
            &registered.event_id,
            "deferPrewarmSessionControl",
            json!(true),
        )
        .await;
        (inbox, seed)
    }
    fn payload(&self, kind: &str, id: Option<&str>, bare: bool) -> Value {
        let mut payload = json!({"kind":kind,"auth":self.template["auth"]});
        if let Some(id) = id {
            if bare {
                payload["deliveryId"] = json!(id);
            } else {
                payload["delivery"] = self.template["delivery"].clone();
                payload["delivery"]["deliveryId"] = json!(id);
                payload["deliveryId"] = json!(format!("transport-must-not-win-{id}"));
            }
        }
        payload
    }
    async fn send(&self, payload: Value) -> Result<Event, WorldError> {
        bounded(self.engine.resume_hook_by_id_for_purpose(
            &self.hook.run_id,
            &self.hook.hook_id,
            &self.hook.token,
            payload,
            HookPurpose::SessionInbox,
        ))
        .await
        .map(|accepted| accepted.event)
    }
}
async fn wait_step(fixture: &Fixture, id: &str, event: &str, name: &str, result: Value) {
    bounded(async {
        loop {
            let events = native(fixture, id).await;
            let created = events.iter().find(|candidate| {
                matches!(&candidate.data,
            EventData::StepCreated {step_name,input} if step_name==name && input["eventId"]==event)
            });
            if let Some(created) = created {
                assert!(created.correlation_id.is_some());
                if let Some(completed) = events.iter().find(|candidate| {
                    candidate.correlation_id == created.correlation_id
                        && matches!(candidate.data, EventData::StepCompleted { .. })
                }) {
                    let EventData::StepCompleted { result: actual, .. } = &completed.data else {
                        unreachable!()
                    };
                    assert_eq!(actual, &result);
                    eprintln!(
                        "unsupported_native_barrier={}",
                        json!({"created":created,"completed":completed})
                    );
                    return;
                }
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
}
async fn registration(fixture: &Fixture, event: &Event) -> Option<DeliveryReceipt> {
    let mut matched = Vec::new();
    for (position, record) in journal(fixture, &event.run_id)
        .await
        .into_iter()
        .enumerate()
    {
        if let SessionJournalRecord::NativeIngress(record) = record
            && record.event_id == event.event_id
        {
            assert_eq!(record.event_slot, event.slot);
            for entry in &record.registered {
                assert!(
                    matches!(&entry.source,SessionNativeSource::Inbox {event_id,hook_id,payload_ordinal:0}
                        if event_id==&event.event_id && Some(hook_id)==event.correlation_id.as_ref())
                );
                assert_eq!(
                    entry.principal.as_ref().map(|p| p.id.as_str()),
                    Some("alice")
                );
                matched.push(DeliveryReceipt {
                    session_id: event.run_id.clone(),
                    delivery_id: entry.delivery_id.clone(),
                });
            }
            eprintln!(
                "unsupported_native_registration={}",
                json!({"position":position,"record":record,"event":event})
            );
        }
    }
    assert!(matched.len() <= 1);
    matched.pop()
}
async fn send_unsupported(
    fixture: &Fixture,
    inbox: &Inbox,
    payload: Value,
    expected_id: &str,
    model_active: bool,
) -> DeliveryReceipt {
    let event = inbox.send(payload).await.unwrap();
    let receipt = registration(fixture, &event)
        .await
        .expect("actual guarded acceptance registered its caller public ID");
    assert_eq!(receipt.delivery_id, expected_id);
    let (step, output) = if model_active {
        ("classifySessionIngressSource", json!([]))
    } else {
        ("settleUnsupportedSessionControl", json!(true))
    };
    wait_step(fixture, &event.run_id, &event.event_id, step, output).await;
    receipt
}
fn attached(fixture: &Fixture, id: &str) -> DeliverySession {
    client(fixture, Some("alice"))
        .delivery_sessions()
        .attach(DeliverySessionState {
            stream_version: SessionStreamVersion27,
            session_id: id.into(),
            next_line: 0,
        })
        .unwrap()
}
async fn failed(fixture: &Fixture, receipt: &DeliveryReceipt, kind: &str) -> DeliveryResult<Value> {
    let observed = result(
        &attached(fixture, &receipt.session_id)
            .delivery(receipt.clone())
            .unwrap(),
    )
    .await;
    assert_eq!(observed.outcome, DeliveryOutcome::Failed);
    assert_eq!(observed.status, RequestStatus::Failed);
    assert!(
        observed.reply.is_none() && matches!(observed.data, adam_protocol::OutputPresence::Absent)
    );
    let error = observed.error.as_ref().unwrap();
    assert_eq!(error.code, "DELIVERY_FAILED");
    let reason = format!(
        "This session does not support the {} command.",
        serde_json::to_string(kind).unwrap()
    );
    assert_eq!(error.message, reason);
    let facts = public(fixture, &receipt.session_id).await;
    let admitted: Vec<_> = facts
        .iter()
        .filter(|fact| {
            fact["type"] == "delivery.admitted" && fact["data"]["deliveryId"] == receipt.delivery_id
        })
        .collect();
    assert_eq!(admitted.len(), 1);
    assert_eq!(admitted[0]["data"]["source"]["control"], kind);
    let settled: Vec<_> = facts
        .iter()
        .filter(|fact| {
            fact["type"] == "delivery.settled" && fact["data"]["deliveryId"] == receipt.delivery_id
        })
        .collect();
    assert_eq!(settled.len(), 1);
    assert_eq!(settled[0]["data"]["outcome"], "failed");
    assert_eq!(settled[0]["data"]["reason"], reason);
    assert!(!facts.iter().any(|fact| fact["type"] == "delivery.consumed"
        && fact["data"]["deliveryId"] == receipt.delivery_id));
    observed
}
async fn assert_no_maintenance(fixture: &Fixture, id: &str) {
    assert!(
        !serde_json::to_string(&fixture.history(id).await)
            .unwrap()
            .contains("UNSUPPORTED-MUST-NOT-STEER")
    );
    assert!(native(fixture,id).await.iter().all(|event| !matches!(&event.data,
        EventData::StepCreated {input,..} if input["input"]["control"]=="compact" || input["input"]["control"]=="clear")));
    assert!(fixture.history(id).await.iter().all(|event| {
        !event["type"].as_str().is_some_and(|kind| {
            kind.starts_with("compaction.") || matches!(kind, "turn.cancelled" | "context.cleared")
        })
    }));
}
async fn cold(
    mut fixture: Fixture,
    expected: Vec<(DeliveryReceipt, DeliveryResult<Value>)>,
    models: usize,
    effects: usize,
) {
    let id = expected[0].0.session_id.clone();
    terminal(&fixture, &id).await;
    let proof = assert_terminal_source(&fixture, &id, EventType::RunCompleted).await;
    let observed = fixture.observed.clone();
    let directory = fixture._directory.take().unwrap();
    fixture.close().await;
    let fixture = Fixture::start_delivery(directory, None).await;
    let session = attached(&fixture, &id);
    for (receipt, expected) in expected {
        assert_eq!(result(&session.delivery(receipt).unwrap()).await, expected);
    }
    let after = assert_terminal_source(&fixture, &id, EventType::RunCompleted).await;
    assert_eq!(after["nativeEvents"], proof["nativeEvents"]);
    assert_eq!(after["journal"], proof["journal"]);
    assert_eq!(observed.models.load(Ordering::SeqCst), models);
    assert_eq!(observed.effects.load(Ordering::SeqCst), effects);
    assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
    drop(session);
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unsupported_controls_fail_through_real_prewarm_active_idle_and_cold_sources() {
    let gate = Arc::new(ModelGate::default());
    let fixture = fixture(Some(gate.clone()), None).await;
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
    let (inbox, seed) = Inbox::from_http(&fixture, &session).await;
    let no_id = inbox
        .send(inbox.payload("without-public-id", None, false))
        .await
        .unwrap();
    assert!(registration(&fixture, &no_id).await.is_none());
    let mut malformed_no_id = inbox.payload("cancel", None, false);
    malformed_no_id["turnId"] = json!({"not":"a turn ID"});
    let no_id = inbox.send(malformed_no_id).await.unwrap();
    assert!(registration(&fixture, &no_id).await.is_none());
    let mut hostile = inbox.payload("from-the-future", Some("unsupported-prewarm"), false);
    hostile["payload"] = json!({"message":"UNSUPPORTED-MUST-NOT-STEER"});
    hostile["turnPolicy"] = json!("steer");
    let unknown = send_unsupported(&fixture, &inbox, hostile, "unsupported-prewarm", false).await;
    assert!(chunks(&fixture, &id, SESSION_LINES_STREAM).await.is_empty());
    assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 0);
    let first = bounded(session.send(
        "Hold the actual first model call open.".into(),
        DeliverySendOptions::default(),
    ))
    .await
    .unwrap();
    bounded(gate.entered.notified()).await;
    assert!(gate.active.load(Ordering::SeqCst));
    let mut malformed = inbox.payload("cancel", Some("malformed-active-cancel"), false);
    malformed["turnId"] = json!({"bad":true});
    let bad_cancel =
        send_unsupported(&fixture, &inbox, malformed, "malformed-active-cancel", true).await;
    let future = send_unsupported(
        &fixture,
        &inbox,
        inbox.payload(
            "quoted-\"future\"\\n",
            Some("unsupported-active-bare"),
            true,
        ),
        "unsupported-active-bare",
        true,
    )
    .await;
    assert!(gate.active.load(Ordering::SeqCst));
    assert!(!gate.abandoned.load(Ordering::SeqCst));
    assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
    let events = native(&fixture, &id).await;
    let turn = events
        .iter()
        .find(|event| {
            matches!(&event.data,
        EventData::StepCreated {step_name,..} if step_name=="turnStep")
        })
        .unwrap();
    assert!(turn.correlation_id.is_some());
    assert!(
        !events
            .iter()
            .any(|event| event.correlation_id == turn.correlation_id
                && matches!(event.data, EventData::StepCompleted { .. }))
    );
    assert_no_maintenance(&fixture, &id).await;
    gate.release.notify_one();
    let waiting = result(&first).await;
    assert_eq!(waiting.outcome, DeliveryOutcome::AwaitingInput);
    assert!(!gate.abandoned.load(Ordering::SeqCst));
    let mut expected = vec![
        (
            unknown.clone(),
            failed(&fixture, &unknown, "from-the-future").await,
        ),
        (
            bad_cancel.clone(),
            failed(&fixture, &bad_cancel, "cancel").await,
        ),
        (
            future.clone(),
            failed(&fixture, &future, "quoted-\"future\"\\n").await,
        ),
    ];

    let approved = bounded(session.respond(
        answer(&waiting.interactions[0].interaction_id, "approve"),
        DeliveryRespondOptions::default(),
    ))
    .await
    .unwrap();
    let answered = result(&approved).await;
    assert_eq!(answered.outcome, DeliveryOutcome::Handled);
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 1);
    let idle = send_unsupported(
        &fixture,
        &inbox,
        inbox.payload("idle-future", Some("unsupported-idle"), false),
        "unsupported-idle",
        false,
    )
    .await;
    expected.push((idle.clone(), failed(&fixture, &idle, "idle-future").await));
    let before = native(&fixture, &id).await;
    let private = chunks(&fixture, &id, PUBLICATION_RECEIPTS_STREAM).await;
    for conflict in ["auth", "source"] {
        let mut payload = inbox.payload("idle-future", Some(&idle.delivery_id), false);
        if conflict == "auth" {
            payload["auth"] = serde_json::to_value(actor("bob")).unwrap();
        } else {
            payload["kind"] = json!("different-native-source");
        }
        assert!(inbox.send(payload).await.is_err());
        assert_eq!(
            serde_json::to_value(native(&fixture, &id).await).unwrap(),
            serde_json::to_value(&before).unwrap()
        );
        assert_eq!(
            chunks(&fixture, &id, PUBLICATION_RECEIPTS_STREAM).await,
            private
        );
    }
    assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 2);
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 1);
    assert_no_maintenance(&fixture, &id).await;
    let later = bounded(session.send(
        "A later valid command still works.".into(),
        DeliverySendOptions::default(),
    ))
    .await
    .unwrap();
    let later_result = result(&later).await;
    assert_eq!(later_result.outcome, DeliveryOutcome::Handled);
    let seed_result = result(&seed).await;
    assert_eq!(seed_result.outcome, DeliveryOutcome::Ignored);
    expected.extend([
        (seed.receipt().clone(), seed_result),
        (first.receipt().clone(), waiting),
        (approved.receipt().clone(), answered),
        (later.receipt().clone(), later_result),
    ]);
    let ended = bounded(session.end(None, DeliveryCommandOptions::default()))
        .await
        .unwrap();
    let end = result(&ended).await;
    assert!(end.session_ended);
    expected.push((ended.receipt().clone(), end));
    let facts = public(&fixture, &id).await;
    assert_eq!(facts[0]["type"], "session.started");
    for fact in facts
        .iter()
        .filter(|fact| fact["type"] == "delivery.admitted")
    {
        assert!(
            expected
                .iter()
                .any(|(receipt, _)| fact["data"]["deliveryId"] == receipt.delivery_id),
            "no-ID or unrecognized input cannot acquire an invented public receipt"
        );
    }
    assert!(!facts.iter().any(|fact| {
        fact["data"]["deliveryId"]
            .as_str()
            .is_some_and(|id| id.starts_with("transport-must-not-win-"))
    }));
    drop((inbox, seed, first, approved, later, ended, session, alice));
    cold(fixture, expected, 3, 1).await;
}

#[expect(
    clippy::disallowed_methods,
    reason = "cold native owner may recover through its actual 30-second lease; no clock or owner rewrites"
)]
async fn cold_result(delivery: &Delivery) -> DeliveryResult<Value> {
    let read = delivery.result(DeliveryReadOptions::default());
    tokio::time::timeout(Duration::from_secs(65), read)
        .await
        .expect("cold native recovery")
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unsupported_prestart_sources_fail_at_actual_end_or_admin_terminal_fault_and_cold_reopen() {
    for admin in [false, true] {
        for mode in [ChaosMode::BeforeCommit, ChaosMode::AfterCommit] {
            let handle: FaultHandle = Arc::new(Mutex::new(None));
            let mut fixture = fixture(None, Some((mode, handle.clone(), false))).await;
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
            let (inbox, seed) = Inbox::from_http(&fixture, &session).await;
            if admin {
                fixture.runtime.take().unwrap().shutdown().await;
            }
            let event = inbox
                .send(inbox.payload(
                    "terminal-future",
                    Some("unsupported-before-terminal"),
                    false,
                ))
                .await
                .unwrap();
            let unknown = registration(&fixture, &event).await.unwrap();
            if !admin {
                wait_step(
                    &fixture,
                    &id,
                    &event.event_id,
                    "settleUnsupportedSessionControl",
                    json!(true),
                )
                .await;
            }
            assert!(chunks(&fixture, &id, SESSION_LINES_STREAM).await.is_empty());
            let kind = if admin {
                EventType::RunCancelled
            } else {
                EventType::RunCompleted
            };
            fault.arm_event_failure(
                &id,
                kind,
                if mode == ChaosMode::BeforeCommit {
                    usize::MAX
                } else {
                    1
                },
            );
            let ended = if admin {
                let reported = inbox
                    .engine
                    .cancel_run(&id, Some("actual native admin before first message".into()))
                    .await;
                if mode == ChaosMode::BeforeCommit {
                    assert!(reported.is_err());
                }
                None
            } else {
                Some(
                    bounded(session.end(None, DeliveryCommandOptions::default()))
                        .await
                        .unwrap(),
                )
            };
            bounded(async {
                while fault.failures() == 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await;
            if let Some(runtime) = fixture.runtime.take() {
                runtime.shutdown().await;
            }
            let before = evidence(&fixture, &id, "unsupported-terminal-fault").await;
            if mode == ChaosMode::BeforeCommit {
                assert!(!fixture.database.get_run(&id).await.unwrap().is_terminal());
                assert!(chunks(&fixture, &id, SESSION_LINES_STREAM).await.is_empty());
                assert!(
                    !fixture
                        .database
                        .stream_info(&id, SESSION_LINES_STREAM)
                        .await
                        .unwrap()
                        .done
                );
            } else {
                assert_terminal_source(&fixture, &id, kind).await;
            }
            let end_receipt = ended.as_ref().map(|delivery| delivery.receipt().clone());
            let seed_receipt = seed.receipt().clone();
            let observed = fixture.observed.clone();
            let directory = fixture._directory.take().unwrap();
            drop((inbox, seed, ended, session, alice, fault, handle));
            fixture.close().await;
            let fixture = Fixture::start_delivery(directory, None).await;
            if admin {
                bounded(
                    fixture
                        .runtime
                        .as_ref()
                        .unwrap()
                        .engine
                        .cancel_run(&id, Some("actual native admin before first message".into())),
                )
                .await
                .unwrap();
            }
            let session = attached(&fixture, &id);
            let failed_result = cold_result(&session.delivery(unknown.clone()).unwrap()).await;
            assert_eq!(failed_result.outcome, DeliveryOutcome::Failed);
            assert!(failed_result.session_ended);
            assert_eq!(
                failed(&fixture, &unknown, "terminal-future").await,
                failed_result
            );
            assert_eq!(
                cold_result(&session.delivery(seed_receipt).unwrap())
                    .await
                    .outcome,
                DeliveryOutcome::Ignored
            );
            if let Some(receipt) = end_receipt {
                let end = cold_result(&session.delivery(receipt).unwrap()).await;
                assert_eq!(end.outcome, DeliveryOutcome::Applied);
                assert!(end.session_ended);
            }
            let after = assert_terminal_source(&fixture, &id, kind).await;
            let records = journal(&fixture, &id).await;
            let SessionJournalRecord::NativeTerminal(record) = records.last().unwrap() else {
                panic!("native terminal receipt")
            };
            let range = record
                .ranges
                .iter()
                .find(|range| range.name == SESSION_LINES_STREAM)
                .unwrap();
            assert_eq!(range.first_index, 0);
            assert_eq!(range.chunk_count, 1);
            let facts = public(&fixture, &id).await;
            assert_eq!(facts[0]["type"], "session.started");
            assert_eq!(facts.last().unwrap()["type"], "session.ended");
            if mode == ChaosMode::AfterCommit {
                assert_eq!(after["journal"], before["journal"]);
                assert_eq!(after["nativeEvents"], before["nativeEvents"]);
            }
            assert_eq!(observed.models.load(Ordering::SeqCst), 0);
            assert_eq!(observed.effects.load(Ordering::SeqCst), 0);
            assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 0);
            assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
            drop(session);
            fixture.close().await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unsupported_first_modern_line_ack_loss_recovers_exact_receipts_without_replaying_effects()
{
    let handle: FaultHandle = Arc::new(Mutex::new(None));
    let fixture = fixture(None, Some((ChaosMode::AfterCommit, handle.clone(), true))).await;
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
    let (inbox, seed) = Inbox::from_http(&fixture, &session).await;
    let receipt = send_unsupported(
        &fixture,
        &inbox,
        inbox.payload("ack-loss-future", Some("unsupported-first-line-ack"), false),
        "unsupported-first-line-ack",
        false,
    )
    .await;
    assert!(chunks(&fixture, &id, SESSION_LINES_STREAM).await.is_empty());
    assert_eq!(fault.stream_write_calls(), 0);
    let first = bounded(session.send(
        "Create the first actual modern commit.".into(),
        DeliverySendOptions::default(),
    ))
    .await
    .unwrap();
    let waiting = result(&first).await;
    assert_eq!(waiting.outcome, DeliveryOutcome::AwaitingInput);
    assert_eq!(fault.failures(), 1);
    let unsupported = failed(&fixture, &receipt, "ack-loss-future").await;
    let approved = bounded(session.respond(
        answer(&waiting.interactions[0].interaction_id, "approve"),
        DeliveryRespondOptions::default(),
    ))
    .await
    .unwrap();
    let answered = result(&approved).await;
    assert_eq!(answered.outcome, DeliveryOutcome::Handled);
    let seed_result = result(&seed).await;
    let ended = bounded(session.end(None, DeliveryCommandOptions::default()))
        .await
        .unwrap();
    let end = result(&ended).await;
    let expected = vec![
        (receipt, unsupported),
        (seed.receipt().clone(), seed_result),
        (first.receipt().clone(), waiting),
        (approved.receipt().clone(), answered),
        (ended.receipt().clone(), end),
    ];
    assert_eq!(fault.failures(), 1);
    drop((
        inbox, seed, first, approved, ended, session, alice, fault, handle,
    ));
    cold(fixture, expected, 2, 1).await;
}
