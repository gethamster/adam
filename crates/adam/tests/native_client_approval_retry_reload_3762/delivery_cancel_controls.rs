//! Consumed cancellation and unconsumed withdrawal remain separate actual delivery facts.
use super::*;

const HELD: &str = "Hold this actual provider until cancellation.";
const REMAINDER: &str = "Leave this actual carrier unconsumed.";

struct ProviderDropped(Arc<tokio::sync::Notify>);
impl Drop for ProviderDropped {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

pub(super) async fn unconsumed_remainder_ignores_at_real_session_end() {
    let entered = Arc::new(tokio::sync::Notify::new());
    let dropped = Arc::new(tokio::sync::Notify::new());
    let (start, finish) = (entered.clone(), dropped.clone());
    let cancelled = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let (cancel_entered, cancel_release) = (cancelled.clone(), release.clone());
    let fixture = Fixture::start_with_routes(
        move |app, observed| {
            let app = configure_delivery_app(app, observed.clone(), None);
            let model = MockModel::respond_async(move |request| {
                let (observed, entered, dropped) =
                    (observed.clone(), start.clone(), finish.clone());
                Box::pin(async move {
                    assert_eq!(request.user_messages.last().map(String::as_str), Some(HELD));
                    let _dropped = ProviderDropped(dropped);
                    observed.models.fetch_add(1, Ordering::SeqCst);
                    entered.notify_one();
                    // There is no fabricated Finish or result: actual cancellation drops this body.
                    std::future::pending::<Result<MockModelResponse, adam_channel::BoxError>>()
                        .await
                })
            });
            let hook = Arc::new(adam_definitions::hook::HookDefinition {
                events: std::collections::BTreeMap::from([(
                    adam_definitions::hook::HookEventKey::Event("turn.cancelled"),
                    Arc::new(
                        move |event: adam_protocol::StreamEvent,
                              _ctx: adam_definitions::hook::HookContext| {
                            let (entered, release) =
                                (cancel_entered.clone(), cancel_release.clone());
                            Box::pin(async move {
                                assert!(matches!(
                                    event.body,
                                    adam_protocol::StreamEventBody::TurnCancelled(_)
                                ));
                                entered.notify_one();
                                release.acquire().await.unwrap().forget();
                                Ok(())
                            })
                                as adam_definitions::BoxFuture<
                                    'static,
                                    Result<(), adam_definitions::BoxError>,
                                >
                        },
                    ) as adam_definitions::hook::HookHandler,
                )]),
            });
            app.with_model(Arc::new(model) as SharedModel).with_module(
                adam_compiler::source_graph::ProgrammaticAgentModule::default_export(
                    "hooks/terminal-withdrawal-barrier.rs",
                    move || Ok(adam_definitions::Export::Hook(hook.clone())),
                ),
            )
        },
        true,
        Some(tempfile::tempdir().unwrap()),
    )
    .await;
    let alice = client(&fixture, Some("alice"));
    let (held, session) = bounded(
        alice
            .delivery_sessions()
            .create(HELD.into(), DeliverySendOptions::default()),
    )
    .await
    .unwrap();
    bounded(entered.notified()).await;
    owner_is_alice(&fixture, session.id()).await;
    assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
    // End is retained first. Its real cancelled callback keeps the native producer open
    // while a later carrier is classified, without changing the queue's FIFO policy.
    let ended = bounded(session.end(None, command("end-held-provider-and-queued-remainder")))
        .await
        .unwrap();
    bounded(cancelled.notified()).await;
    bounded(dropped.notified()).await;
    let held_native = fixture
        .database
        .list_steps(session.id())
        .await
        .unwrap()
        .into_iter()
        .find(|step| {
            step.step_name == "settleCancelledTurn"
                && step.status == adam_workflow::StepStatus::Running
        })
        .expect("actual cancelled callback still owns its running native producer");
    let queued = bounded(session.send(
        REMAINDER.into(),
        DeliverySendOptions {
            options: SendTurnOptions {
                turn_policy: Some(adam_client::types::TurnPolicy::Queue),
                ..Default::default()
            },
            idempotency_key: Some("unconsumed-c".into()),
        },
    ))
    .await
    .unwrap();
    bounded(async {
        loop {
            let records = chunks(&fixture, session.id(), PUBLICATION_RECEIPTS_STREAM).await;
            let registered = records.iter().enumerate().find_map(|(index, bytes)| {
                let SessionJournalRecord::NativeIngress(record) = SessionJournalRecord::decode(bytes,index as u64).unwrap() else { return None; };
                record.registered.iter().find(|entry| entry.delivery_id == queued.receipt().delivery_id)
                    .map(|_| record.event_id.clone())
            });
            if let Some(event_id) = registered {
                let events = native(&fixture, session.id()).await;
                if let Some(created) = events.iter().find(|event| matches!(&event.data,
                    EventData::StepCreated { step_name,input } if step_name == "classifySessionIngressSource" && input["eventId"] == event_id))
                    && events.iter().any(|event| event.correlation_id == created.correlation_id
                        && matches!(&event.data, EventData::StepCompleted { result,.. } if result == &json!([]))) { break; }
            }
            tokio::task::yield_now().await;
        }
    }).await;
    assert_unconsumed(&fixture, queued.receipt()).await;
    assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 1);
    assert_eq!(
        fixture
            .database
            .get_step(session.id(), &held_native.step_id)
            .await
            .unwrap()
            .status,
        adam_workflow::StepStatus::Running
    );
    release.add_permits(1);
    let terminal_result = result(&ended).await;
    assert_eq!(terminal_result.outcome, DeliveryOutcome::Applied);
    assert!(terminal_result.session_ended);
    let handled = result(&held).await;
    assert_eq!(handled.outcome, DeliveryOutcome::Handled);
    assert_eq!(handled.status, RequestStatus::Cancelled);
    assert!(handled.reply.is_none());
    assert!(matches!(
        handled.data,
        adam_protocol::OutputPresence::Absent
    ));
    let withdrawn = result(&queued).await;
    assert_eq!(withdrawn.outcome, DeliveryOutcome::Ignored);
    assert_eq!(withdrawn.status, RequestStatus::Completed);
    assert!(withdrawn.reply.is_none());
    assert!(matches!(
        withdrawn.data,
        adam_protocol::OutputPresence::Absent
    ));
    assert_unconsumed(&fixture, queued.receipt()).await;
    assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
    assert!(fixture.observed.policies.lock().unwrap().is_empty());
    terminal(&fixture, session.id()).await;
    assert_terminal_source(&fixture, session.id(), EventType::RunCompleted).await;
    assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
    fixture.close().await;
}

async fn assert_unconsumed(fixture: &Fixture, receipt: &DeliveryReceipt) {
    for (index, bytes) in chunks(fixture, &receipt.session_id, PUBLICATION_RECEIPTS_STREAM)
        .await
        .iter()
        .enumerate()
    {
        if let SessionJournalRecord::Publication(record) =
            SessionJournalRecord::decode(bytes, index as u64).unwrap()
        {
            let transition: adam_workflow::SessionPublicationTransition =
                serde_json::from_slice(&record.transition).unwrap();
            assert!(
                !transition
                    .terminal
                    .consumed
                    .iter()
                    .any(|entry| entry.delivery_id == receipt.delivery_id)
            );
        }
    }
}
