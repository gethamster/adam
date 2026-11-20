//! Actual accepted input can end before its MessageReceived during connection preparation.
//! No fabricated events: native dynamic resolver → normal failure/cancellation → SQLite stream.

use super::*;
use adam_compiler::source_graph::ProgrammaticAgentModule;
use adam_definitions::connection::DynamicConnectionResult;
use adam_definitions::dynamic::DynamicDefinition;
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

struct ActiveResolver(Arc<ResolverGate>);
impl Drop for ActiveResolver {
    fn drop(&mut self) {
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
                        let _active = ActiveResolver(gate.clone());
                        *gate.owner.lock().unwrap() = Some(ctx.session.id.clone());
                        gate.entered.notify_one();
                        gate.release.notified().await;
                        gate.saw_cancel.store(
                            ctx.abort
                                .as_ref()
                                .is_some_and(|signal| signal.is_cancelled()),
                            Ordering::SeqCst,
                        );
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
        let _result = bounded(created.response.result()).await.unwrap();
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
            bounded(queued.result()).await.unwrap();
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
                bounded(next.result()).await.unwrap().message.as_deref(),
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
