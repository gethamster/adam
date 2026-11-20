//! Actual accepted input can end before its MessageReceived during connection preparation.
//! No fabricated events: native dynamic resolver → normal failure/cancellation → SQLite stream.

use super::*;
use adam_client::message_reducer_types::MessageStatus;
use adam_compiler::source_graph::ProgrammaticAgentModule;
use adam_definitions::connection::DynamicConnectionResult;
use adam_definitions::dynamic::DynamicDefinition;
use adam_workflow::WorldStore;
use std::sync::atomic::AtomicBool;

const UNREAD: &str = "SELECTED-UNREAD-SUBMISSION";
const QUEUED: &str = "RETAIN-UNRELATED-QUEUED-SUBMISSION";

#[derive(Default)]
struct ResolverGate {
    armed: AtomicBool,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    owner: Mutex<Option<String>>,
    active: AtomicUsize,
    retired: AtomicUsize,
    saw_cancel: AtomicBool,
}

struct ActiveResolver(
    Arc<ResolverGate>,
    Option<adam_definitions::context::CancelToken>,
);
impl Drop for ActiveResolver {
    fn drop(&mut self) {
        self.0.saw_cancel.store(
            self.1.as_ref().is_some_and(|signal| signal.is_cancelled()),
            Ordering::SeqCst,
        );
        self.0.active.fetch_sub(1, Ordering::SeqCst);
        self.0.retired.fetch_add(1, Ordering::SeqCst);
    }
}

fn connection_module(gate: Arc<ResolverGate>) -> ProgrammaticAgentModule {
    ProgrammaticAgentModule::default_export("connections/unread_gate.rs", move || {
        let gate = gate.clone();
        Ok(adam_definitions::Export::DynamicConnections(Arc::new(
            DynamicDefinition::new(Arc::new(move |ctx| {
                let gate = gate.clone();
                Box::pin(async move {
                    if gate.armed.swap(false, Ordering::SeqCst) {
                        gate.active.fetch_add(1, Ordering::SeqCst);
                        let _active = ActiveResolver(gate.clone(), ctx.abort.clone());
                        *gate.owner.lock().unwrap() = Some(ctx.session.id.clone());
                        gate.entered.notify_one();
                        gate.release.notified().await;
                        return Err("private unread resolver failure".into());
                    }
                    Ok(DynamicConnectionResult::Map(Default::default()))
                })
            })),
        )))
    })
}

fn client(fixture: &Fixture) -> Client {
    let mut options = ClientOptions::new(&fixture.host);
    options.headers = Some(HeadersValue::Static(vec![(HEADER.into(), "alice".into())]));
    options.redirect = Some(RedirectPolicy::Follow);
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

fn names(event: &Value, delivery: &str) -> bool {
    event["meta"]["deliveryIds"]
        .as_array()
        .is_some_and(|ids| ids.contains(&json!(delivery)))
}

async fn probe(cancel: bool, queued_control: bool) {
    let gate = Arc::new(ResolverGate {
        armed: AtomicBool::new(true),
        ..Default::default()
    });
    let configured = gate.clone();
    let fixture = Fixture::start_with(move |app, observed| {
        let models = observed.clone();
        let model = MockModel::respond(move |_| {
            models.models.fetch_add(1, Ordering::SeqCst);
            MockModelResponse::from("NATIVE-SESSION-RECOVERED")
        });
        app.with_module(connection_module(configured))
            .with_model(Arc::new(model) as SharedModel)
    })
    .await;
    let checked = AssertUnwindSafe(async {
        let client = client(&fixture);
        let created = bounded(
            client
                .sessions
                .create(UserContent::text(UNREAD), SendTurnOptions::default()),
        )
        .await
        .unwrap();
        let session = created.session;
        let id = session.state().session_id;
        let unread = created
            .response
            .delivery_id
            .clone()
            .expect("real accepted unread delivery");
        bounded(gate.entered.notified()).await;
        assert_eq!(gate.owner.lock().unwrap().as_deref(), Some(id.as_str()));
        assert_eq!(gate.active.load(Ordering::SeqCst), 1);
        assert_eq!(gate.retired.load(Ordering::SeqCst), 0);
        assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 0);
        let before = fixture.history(&id).await;
        assert!(
            !before
                .iter()
                .any(|event| event["type"] == "message.received" && names(event, &unread))
        );
        let queued = if queued_control {
            Some(
                bounded(session.send(
                    UserContent::text(QUEUED),
                    SendTurnOptions {
                        turn_policy: Some(adam_client::types::TurnPolicy::Queue),
                        ..Default::default()
                    },
                ))
                .await
                .unwrap(),
            )
        } else {
            None
        };
        if cancel {
            // The response has no announced turn ID yet. Use the existing current-session
            // control from another view, never a guessed turn ID or a fabricated event.
            assert_eq!(
                bounded(session.cancel(None)).await.unwrap(),
                CancelTurnResult::Accepted {
                    session_id: id.clone()
                }
            );
        }
        gate.release.notify_one();
        let _result = bounded(created.response.result::<Value>()).await.unwrap();
        let kind = if cancel {
            "turn.cancelled"
        } else {
            "turn.failed"
        };
        let ended = bounded(async {
            loop {
                let events = fixture.history(&id).await;
                if gate.retired.load(Ordering::SeqCst) == 1
                    && events
                        .iter()
                        .any(|event| event["type"] == kind && names(event, &unread))
                {
                    break events;
                }
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert_eq!(
            gate.active.load(Ordering::SeqCst),
            0,
            "actual resolver retired before runtime close"
        );
        assert_eq!(gate.retired.load(Ordering::SeqCst), 1);
        assert_eq!(gate.saw_cancel.load(Ordering::SeqCst), cancel);
        let terminal = ended
            .iter()
            .filter(|event| event["type"] == kind && names(event, &unread))
            .collect::<Vec<_>>();
        assert_eq!(terminal.len(), 1);
        assert!(
            !ended
                .iter()
                .any(|event| event["type"] == "message.received" && names(event, &unread)),
            "producer must prove named but unread, not a scripted terminal"
        );
        assert!(
            !serde_json::to_string(&ended)
                .unwrap()
                .contains("private unread resolver failure")
        );
        assert!(matching(&ended, "session.failed").is_empty());
        if let Some(queued) = queued {
            let queued_id = queued
                .delivery_id
                .clone()
                .expect("accepted queued control delivery");
            assert!(
                !names(terminal[0], &queued_id),
                "generic cancellation does not end unrelated queued work"
            );
            bounded(queued.result::<Value>()).await.unwrap();
            let after = fixture.history(&id).await;
            assert_eq!(
                after
                    .iter()
                    .filter(|event| event["type"] == "message.received" && names(event, &queued_id))
                    .count(),
                1
            );
            assert!(!after.iter().any(|event| matches!(
                event["type"].as_str(),
                Some("turn.cancelled" | "turn.failed")
            ) && names(event, &queued_id)));
            assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 1);
        } else {
            assert_eq!(
                fixture.observed.models.load(Ordering::SeqCst),
                0,
                "unread terminal made no provider call"
            );
            let next = bounded(session.send(
                UserContent::text("RECOVER-AFTER-UNREAD"),
                SendTurnOptions::default(),
            ))
            .await
            .unwrap();
            assert_eq!(
                bounded(next.result::<Value>())
                    .await
                    .unwrap()
                    .message
                    .as_deref(),
                Some("NATIVE-SESSION-RECOVERED")
            );
            assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 1);
        }
        assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
    })
    .catch_unwind()
    .await;
    fixture.close().await;
    if let Err(panic) = checked {
        std::panic::resume_unwind(panic);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_connection_failure_names_accepted_unread_delivery_without_a_provider_call() {
    probe(false, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_cancellation_during_connection_preparation_names_only_its_unread_delivery() {
    probe(true, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ordinary_queued_follow_up_survives_cancellation_of_the_selected_unread_delivery() {
    probe(true, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_agent_store_settles_actual_unread_failure_then_sends_a_distinct_message() {
    let gate = Arc::new(ResolverGate {
        armed: AtomicBool::new(true),
        ..Default::default()
    });
    let configured = gate.clone();
    let fixture = Fixture::start_with(move |app, observed| {
        let models = observed.clone();
        let model = MockModel::respond(move |_| {
            models.models.fetch_add(1, Ordering::SeqCst);
            MockModelResponse::from("NATIVE-STORE-RECOVERED")
        });
        app.with_module(connection_module(configured))
            .with_model(Arc::new(model) as SharedModel)
    })
    .await;
    let page = fixture.store(None);
    let checked = AssertUnwindSafe(async {
        let sending = page.send(UserContent::text(UNREAD), SendTurnOptions::default());
        let drive_producer =
            async {
                bounded(gate.entered.notified()).await;
                let opening = bounded(async {
                    loop {
                        let snapshot = page.snapshot();
                        if snapshot.session.is_some()
                            && snapshot.data.messages.iter().any(|message| {
                                message.metadata.status == Some(MessageStatus::Submitted)
                            })
                        {
                            break snapshot;
                        }
                        tokio::task::yield_now().await;
                    }
                })
                .await;
                let id = opening.session.as_ref().unwrap().session_id.clone();
                assert_eq!(gate.owner.lock().unwrap().as_deref(), Some(id.as_str()));
                let submitted = opening
                    .data
                    .messages
                    .iter()
                    .filter(|message| message.metadata.status == Some(MessageStatus::Submitted))
                    .collect::<Vec<_>>();
                assert_eq!(submitted.len(), 1);
                assert!(submitted[0].parts.iter().any(|part| matches!(part,
                    EveMessagePart::Text { text, .. } if text == UNREAD
                )));
                let original_message_id = submitted[0].id.clone();
                // Read the exact accepted delivery from the real running turn's journal input;
                // neither this fixture nor the projection supplies a substitute receipt ID.
                let steps = bounded(fixture.database.list_steps(&id)).await.unwrap();
                let opening_step = steps
                    .iter()
                    .find(|step| step.step_name == "turnStep")
                    .expect("actual native turn step already owns the gated resolver");
                let metadata = opening_step.input["input"]["delivery"]["deliveryMetadata"]
                    .as_array()
                    .expect("native accepted initial-delivery metadata");
                assert_eq!(metadata.len(), 1);
                let delivery = metadata[0]["deliveryId"].as_str().unwrap().to_owned();
                assert!(!delivery.is_empty());
                assert_eq!(gate.active.load(Ordering::SeqCst), 1);
                assert_eq!(gate.retired.load(Ordering::SeqCst), 0);
                assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 0);
                assert!(!fixture.history(&id).await.iter().any(|event| {
                    event["type"] == "message.received" && names(event, &delivery)
                }));
                gate.release.notify_one();
                (id, delivery, original_message_id)
            };
        // Drive the public Store send and the real backend gate concurrently, without an
        // unjoined task or a scripted stream. The Store performs its own receipt correlation.
        let (sent, (id, delivery, original_message_id)) =
            bounded(async { tokio::join!(sending, drive_producer) }).await;
        sent.unwrap();
        let after = page.snapshot();
        assert!(!matches!(
            after.status,
            EveAgentStoreStatus::Submitted
                | EveAgentStoreStatus::Streaming
                | EveAgentStoreStatus::Resuming
        ));
        assert!(
            after
                .data
                .messages
                .iter()
                .all(|message| { message.metadata.status != Some(MessageStatus::Submitted) }),
            "no public submitted placeholder remains after send settles"
        );
        let failed = after
            .data
            .messages
            .iter()
            .filter(|message| message.metadata.status == Some(MessageStatus::Failed))
            .collect::<Vec<_>>();
        assert_eq!(failed.len(), 1);
        assert_eq!(failed[0].id, original_message_id);
        assert!(failed[0].parts.iter().any(|part| matches!(part,
            EveMessagePart::Text { text, .. } if text == UNREAD
        )));
        let native = fixture.history(&id).await;
        assert_eq!(
            native
                .iter()
                .filter(|event| { event["type"] == "turn.failed" && names(event, &delivery) })
                .count(),
            1
        );
        assert!(
            !native
                .iter()
                .any(|event| { event["type"] == "message.received" && names(event, &delivery) })
        );
        assert!(
            after.events.iter().any(|event| {
                event.event_type() == "turn.failed"
                    && event
                        .meta
                        .as_ref()
                        .and_then(|meta| meta.delivery_ids.as_ref())
                        .is_some_and(|ids| ids.contains(&delivery))
            }),
            "the actual named native event reached Store reconciliation"
        );
        assert_eq!(gate.active.load(Ordering::SeqCst), 0);
        assert_eq!(gate.retired.load(Ordering::SeqCst), 1);
        assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 0);
        bounded(page.send(
            UserContent::text("DISTINCT-NATIVE-STORE-FOLLOWUP"),
            SendTurnOptions::default(),
        ))
        .await
        .unwrap();
        let recovered = page.snapshot();
        assert_eq!(recovered.session.as_ref().unwrap().session_id, id);
        assert!(
            recovered
                .data
                .messages
                .iter()
                .all(|message| { message.metadata.status != Some(MessageStatus::Submitted) })
        );
        let original = recovered
            .data
            .messages
            .iter()
            .find(|message| message.id == original_message_id)
            .expect("original failed text retains its own message identity");
        assert_eq!(original.metadata.status, Some(MessageStatus::Failed));
        assert!(recovered.data.messages.iter().any(|message| {
            message.id != original_message_id
                && message.metadata.status == Some(MessageStatus::Complete)
                && message.parts.iter().any(|part| matches!(part,
                    EveMessagePart::Text { text, .. } if text == "DISTINCT-NATIVE-STORE-FOLLOWUP"
                ))
        }));
        assert!(
            recovered
                .data
                .messages
                .iter()
                .flat_map(|message| &message.parts)
                .any(|part| matches!(part, EveMessagePart::Text { text, .. }
                if text == "NATIVE-STORE-RECOVERED"))
        );
        assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 1);
        assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
        assert_eq!(gate.retired.load(Ordering::SeqCst), 1);
    })
    .catch_unwind()
    .await;
    page.reset();
    fixture.close().await;
    if let Err(panic) = checked {
        std::panic::resume_unwind(panic);
    }
}
