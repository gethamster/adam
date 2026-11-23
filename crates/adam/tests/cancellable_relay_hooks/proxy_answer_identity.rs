//! Original inbox identity on consumed proxy text, through persisted native parent streams.
use super::*;
use journeys::{kind, request_id, send};

fn retained_app(origin: &str, observed: Arc<Observations>) -> adam_test_runtime::TestApp {
    use adam_definitions::agent::{
        AgentDefinition, Experimental, WorkflowConfig, WorkflowRetention,
    };
    let app = authored::app(origin, observed);
    let agent = AgentDefinition {
        experimental: Some(Experimental {
            workflow: Some(WorkflowConfig {
                retention: Some(WorkflowRetention::Default),
                ..Default::default()
            }),
        }),
        ..AgentDefinition::new(app.model.clone())
    };
    app.with_agent(agent)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_proxy_text_keeps_original_delivery_once_after_duplicate_and_sqlite_reopen() {
    let _installation = INSTALLATION_LOCK.lock().await;
    let retained_root =
        std::env::var_os("ADAM_PROXY_ANSWER_DIAGNOSTIC_ROOT").map(std::path::PathBuf::from);
    let directory = match &retained_root {
        Some(root) => tempfile::Builder::new()
            .prefix("parent-proxy-")
            .tempdir_in(root)
            .unwrap(),
        None => tempfile::tempdir().unwrap(),
    };
    let database = directory.path().join("proxy-identity.sqlite");
    let sqlite = Arc::new(adam_workflow::SqliteStore::open(&database).await.unwrap());
    let observed = Arc::new(Observations::default());
    let peer = peer::Peer::start().await;
    let app = retained_app(&peer.origin, observed.clone()).with_store({
        let sqlite = sqlite.clone();
        move |_| sqlite
    });
    let owner = runtime::Owner::start(app).await;
    let fixture = runtime::Fixture::new(&owner);
    let outcome = std::panic::AssertUnwindSafe(async {
        let mut snapshots = BTreeMap::new();
        for (command, text) in [("open-direct", true), ("open-local", true), ("open-direct-explicit", false)] {
            let parent = fixture.create(command).await;
            let requested = fixture.wait_event(&parent, "input.requested", 0).await;
            let request = request_id(&requested);
            let route = fixture.assert_held_question(&parent, &request).await;
            if command == "open-local" {
                assert!(route.request_owner.is_some(), "actual local descendant route");
            } else {
                assert!(route.answer_hook.is_some(), "actual workflow ask route");
            }
            let before = fixture.events(&parent).await.len();
            let resumed = observed.resumed.load(Ordering::SeqCst);
            let source = format!("original-answer-{command}");
            let body = if text {
                json!({"deliveryId":source,"message":"Yes"})
            } else {
                json!({"deliveryId":source,"inputResponses":[{"requestId":request,"optionId":"yes"}]})
            };
            let accepted = send(&fixture, &parent, body.clone()).await;
            let duplicate = send(&fixture, &parent, body).await;
            assert_eq!(accepted["receipt"]["receiptId"], duplicate["receipt"]["receiptId"], "native ingress deduplicates the original delivery");
            let journal = adam_workflow::store::load_all_events(fixture.engine.store().as_ref(), &parent).await.unwrap();
            let original = journal.iter().find(|event| event.event_id == accepted["receipt"]["receiptId"].as_str().unwrap()).expect("receipt identifies the committed original inbox event");
            let adam_workflow::EventData::HookReceived { payload, .. } = &original.data else { panic!("actual accepted inbox event") };
            let original_id = payload["delivery"]["deliveryId"].clone();
            assert!(original_id.as_str().is_some_and(|id| !id.is_empty()));
            assert_eq!(payload["deliveryId"], original_id, "the original native envelope and metadata agree");
            fixture.wait_event(&parent, "session.completed", before).await;
            let events = fixture.events(&parent).await;
            let answers = kind(&events[before..], "message.received");
            assert_eq!(answers.len(), usize::from(text), "only consumed text is visible as a parent message");
            if text {
                assert!(serde_json::to_string(&answers[0]["data"]).unwrap().contains("Yes"));
                let ids = answers[0]["meta"]["deliveryIds"].as_array().expect("persisted parent delivery metadata");
                assert_eq!(ids, &vec![original_id], "parent stream retains the original committed source identity");
                assert!(ids.iter().all(|id| !id.as_str().unwrap().starts_with("forwarded:")), "child share identities cannot replace parent identity");
            }
            assert_eq!(observed.resumed.load(Ordering::SeqCst), resumed + 1, "actual workflow answer continuation executes once");
            assert!(kind(&events, "session.failed").is_empty());
            assert!(kind(&events, "turn.failed").is_empty());
            snapshots.insert(parent, events);
        }
        snapshots
    }).catch_unwind().await;
    drop(fixture);
    owner.shutdown().await;
    sqlite.pool().close().await;
    let snapshots = match outcome {
        Ok(snapshots) => snapshots,
        Err(error) => {
            eprintln!(
                "QUIESCENT_FAILED_PROXY_SQLITE {}",
                directory.keep().display()
            );
            std::panic::resume_unwind(error);
        }
    };
    let reopened = Arc::new(adam_workflow::SqliteStore::open(&database).await.unwrap());
    let app = retained_app(&peer.origin, observed).with_store({
        let reopened = reopened.clone();
        move |_| reopened
    });
    let artifacts = authored::compile(&app);
    let owner = runtime::Owner::open_legacy(app, artifacts).await;
    let fixture = runtime::Fixture::new(&owner);
    let outcome = std::panic::AssertUnwindSafe(async {
        for (parent, expected) in snapshots {
            assert_eq!(
                fixture.events(&parent).await,
                expected,
                "database reopen retains exact parent events and original delivery metadata"
            );
        }
    })
    .catch_unwind()
    .await;
    drop(fixture);
    owner.shutdown().await;
    reopened.pool().close().await;
    if let Err(error) = outcome {
        eprintln!(
            "QUIESCENT_FAILED_PROXY_SQLITE {}",
            directory.keep().display()
        );
        std::panic::resume_unwind(error);
    }
    if retained_root.is_some() {
        eprintln!(
            "QUIESCENT_PASSED_PROXY_SQLITE {}",
            directory.keep().display()
        );
    }
}
