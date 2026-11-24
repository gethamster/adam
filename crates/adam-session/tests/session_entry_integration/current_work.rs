//! Current work facts must come from real native lifecycle transitions, not a read-only fixture.
use super::*;
use adam_channel::delivery::SessionLineReadOptions;

async fn lines(h: &Harness, id: &str) -> Vec<Value> {
    let tail = h.runtime.get_session_line_tail(id).await.unwrap();
    let mut stream = h
        .runtime
        .get_session_lines(id, SessionLineReadOptions::default())
        .await
        .unwrap();
    let mut lines = Vec::new();
    for _ in 0..=tail {
        lines.push(serde_json::from_slice(&stream.next().await.unwrap().unwrap()).unwrap());
    }
    lines
}

#[tokio::test]
async fn a_real_modern_model_run_is_introduced_started_and_settled_once() {
    install_bundle().await;
    let mut artifacts = adam_runtime::runtime_session::read_bundled_compiled_artifacts().unwrap();
    Arc::make_mut(&mut artifacts.manifest)
        .node
        .config
        .experimental = Some(
        adam_compiler::manifest::CompiledAgentExperimentalDefinition {
            workflow: Some(adam_compiler::manifest::CompiledAgentWorkflowDefinition {
                retention: Some(adam_definitions::agent::WorkflowRetention::Default),
                ..Default::default()
            }),
        },
    );
    adam_runtime::runtime_session::with_bundled_compiled_artifacts(
        artifacts,
        Some("retained-current-model"),
        async {
            let h = harness().await;
            let accepted = h
                .runtime
                .create_delivery(run_input(
                    "native model lifecycle",
                    "native-model-lifecycle",
                ))
                .await
                .unwrap();
            let id = accepted.receipt.session_id;
            drive(&h.engine, &id).await;
            let original = lines(&h, &id).await;
            let facts: Vec<_> = original
                .iter()
                .flat_map(|line| line["facts"].as_array().unwrap())
                .collect();
            let requested: Vec<_> = facts
                .iter()
                .filter(|fact| fact["type"] == "model.requested")
                .collect();
            assert_eq!(
                requested.len(),
                1,
                "the real modern producer must introduce its actual model run; types={:?}",
                facts.iter().map(|f| f["type"].clone()).collect::<Vec<_>>()
            );
            let run = requested[0]["data"]["runId"].as_str().unwrap();
            let turn = requested[0]["data"]["owner"]["turnId"].as_str().unwrap();
            let started: Vec<_> = facts
                .iter()
                .filter(|fact| fact["type"] == "model.started" && fact["data"]["runId"] == run)
                .collect();
            let settled: Vec<_> = facts
                .iter()
                .filter(|fact| fact["type"] == "model.settled" && fact["data"]["runId"] == run)
                .collect();
            assert_eq!(started.len(), 1);
            assert_eq!(settled.len(), 1);
            assert_eq!(started[0]["data"]["attempt"], 0);
            assert_eq!(settled[0]["data"]["outcome"], "completed");
            assert!(
                facts
                    .iter()
                    .any(|fact| fact["type"] == "turn.started" && fact["data"]["turnId"] == turn)
            );
            assert!(
                original.iter().any(|line| {
                    let facts = line["facts"].as_array().unwrap();
                    facts
                        .iter()
                        .any(|f| f["type"] == "model.requested" && f["data"]["runId"] == run)
                        && facts
                            .iter()
                            .any(|f| f["type"] == "model.started" && f["data"]["runId"] == run)
                }),
                "introduction and first attempt belong to one committed native transition"
            );
            assert_eq!(
                lines(&h, &id).await,
                original,
                "observing again cannot republish lifecycle effects"
            );
        },
    )
    .await
}

#[tokio::test]
async fn actual_model_retries_preserve_the_failed_disposition() {
    let h = harness().await;
    let accepted = h
        .runtime
        .create_delivery(run_input("__native_retry_failure__", "native-model-retry"))
        .await
        .unwrap();
    let id = accepted.receipt.session_id;
    drive(&h.engine, &id).await;
    let records = lines(&h, &id).await;
    let facts: Vec<_> = records
        .iter()
        .flat_map(|line| line["facts"].as_array().unwrap())
        .collect();
    let starts: Vec<_> = facts
        .iter()
        .filter(|f| f["type"] == "model.started")
        .collect();
    assert_eq!(starts.len(), 2, "{facts:?}");
    assert_eq!(starts[0]["data"]["attempt"], 0);
    assert_eq!(starts[1]["data"]["attempt"], 1);
    let ends: Vec<_> = facts
        .iter()
        .filter(|f| f["type"] == "model.settled")
        .collect();
    assert_eq!(ends.len(), 2);
    assert_eq!(ends[0]["data"]["runId"], starts[0]["data"]["runId"]);
    assert_eq!(ends[0]["data"]["outcome"], "failed");
    assert_eq!(ends[1]["data"]["runId"], starts[1]["data"]["runId"]);
    assert_eq!(ends[1]["data"]["outcome"], "completed");
    let first_end = facts
        .iter()
        .position(|f| f["type"] == "model.settled")
        .unwrap();
    let second_start = facts
        .iter()
        .rposition(|f| f["type"] == "model.started")
        .unwrap();
    assert!(
        first_end < second_start,
        "the observed failure must settle before retry admission"
    );
}

fn from_store(store: adam_workflow::SharedStore) -> Harness {
    let registry = WorkflowRegistry::new();
    register_session_workflows(&registry);
    let engine = Engine::new(
        store,
        registry,
        EngineConfig {
            park_after: std::time::Duration::from_millis(50),
            poll_interval: std::time::Duration::from_millis(10),
            ..EngineConfig::for_deployment("build:test")
        },
    );
    let runtime = SessionRuntime::new(
        engine.clone(),
        SessionRuntimeConfig {
            compiled_artifacts_source: RuntimeCompiledArtifactsSource::bundled(),
            ..Default::default()
        },
    );
    Harness { runtime, engine }
}

#[tokio::test]
async fn model_lifecycle_survives_sqlite_reopen_without_republication() {
    let _installed = harness().await;
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("native-model.db");
    let store = Arc::new(adam_workflow::SqliteStore::open(&path).await.unwrap());
    let h = from_store(store.clone());
    let accepted = h
        .runtime
        .create_delivery(run_input("sqlite model lifecycle", "native-model-sqlite"))
        .await
        .unwrap();
    let id = accepted.receipt.session_id;
    drive(&h.engine, &id).await;
    let before = lines(&h, &id).await;
    assert_eq!(
        before
            .iter()
            .flat_map(|l| l["facts"].as_array().unwrap())
            .filter(|f| f["type"] == "model.settled" && f["data"]["outcome"] == "completed")
            .count(),
        1
    );
    drop(h);
    store.pool().close().await;
    drop(store);
    let store = Arc::new(adam_workflow::SqliteStore::open(&path).await.unwrap());
    let recovered = from_store(store.clone());
    assert_eq!(lines(&recovered, &id).await, before);
    drive(&recovered.engine, &id).await;
    assert_eq!(lines(&recovered, &id).await, before);
    let accepted = recovered
        .runtime
        .dispatch_delivery_session(
            &id,
            adam_channel::delivery::DeliveryCommand::Send(SendCommand {
                payload: DeliverPayload {
                    message: Some(UserContent::text("healthy after reopen")),
                    ..Default::default()
                },
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    assert_eq!(accepted.receipt.session_id, id);
    drive(&recovered.engine, &id).await;
    let after = lines(&recovered, &id).await;
    assert!(after.starts_with(&before));
    let facts: Vec<_> = after
        .iter()
        .flat_map(|l| l["facts"].as_array().unwrap())
        .collect();
    assert_eq!(
        facts
            .iter()
            .filter(|f| f["type"] == "model.requested")
            .count(),
        2
    );
    assert_eq!(
        facts
            .iter()
            .filter(|f| f["type"] == "model.settled" && f["data"]["outcome"] == "completed")
            .count(),
        2
    );
    drop(recovered);
    store.pool().close().await;
}

#[tokio::test]
async fn nonretryable_model_failure_settles_the_actual_run() {
    let h = harness().await;
    let accepted = h
        .runtime
        .create_delivery(run_input("__native_model_failure__", "native-model-failed"))
        .await
        .unwrap();
    let id = accepted.receipt.session_id;
    drive(&h.engine, &id).await;
    let records = lines(&h, &id).await;
    let facts: Vec<_> = records
        .iter()
        .flat_map(|l| l["facts"].as_array().unwrap())
        .collect();
    let ends: Vec<_> = facts
        .iter()
        .filter(|f| f["type"] == "model.settled")
        .collect();
    assert_eq!(ends.len(), 1, "{facts:?}");
    assert_eq!(ends[0]["data"]["outcome"], "failed");
    assert!(
        facts
            .iter()
            .any(|f| f["type"] == "turn.settled" && f["data"]["outcome"] == "failed")
    );
    assert!(
        !h.engine
            .store()
            .get_run_metadata(&id)
            .await
            .unwrap()
            .status
            .is_terminal()
    );
}

#[expect(
    clippy::disallowed_methods,
    reason = "bounded test-driver observation outside workflow execution"
)]
#[tokio::test]
async fn cancelling_an_admitted_provider_settles_only_its_known_model_run() {
    let h = harness().await;
    let accepted = h
        .runtime
        .create_delivery(run_input("__native_model_hold__", "native-model-cancel"))
        .await
        .unwrap();
    let id = accepted.receipt.session_id;
    let engine = h.engine.clone();
    let driven_id = id.clone();
    let driver = tokio::spawn(async move { Box::pin(engine.drive(&driven_id)).await });
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let observed = lines(&h, &id).await;
            if observed
                .iter()
                .flat_map(|l| l["facts"].as_array().unwrap())
                .any(|f| f["type"] == "model.started")
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    h.runtime
        .dispatch_delivery_session(
            &id,
            adam_channel::delivery::DeliveryCommand::Control {
                action: adam_channel::delivery::DeliveryControl::Cancel {
                    target: adam_channel::delivery::CancelTarget::Current,
                    task_id: None,
                    tasks: None,
                },
                auth: None,
                idempotency_key: Some("native-model-cancel-control".into()),
                delivery_id: None,
                delivery: None,
            },
        )
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), driver)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    drive(&h.engine, &id).await;
    let records = lines(&h, &id).await;
    let facts: Vec<_> = records
        .iter()
        .flat_map(|l| l["facts"].as_array().unwrap())
        .collect();
    let requested: Vec<_> = facts
        .iter()
        .filter(|f| f["type"] == "model.requested")
        .collect();
    let settled: Vec<_> = facts
        .iter()
        .filter(|f| f["type"] == "model.settled")
        .collect();
    assert_eq!(requested.len(), 1);
    assert_eq!(settled.len(), 1, "{facts:?}");
    assert_eq!(settled[0]["data"]["runId"], requested[0]["data"]["runId"]);
    assert!(matches!(
        settled[0]["data"]["outcome"].as_str(),
        Some("failed" | "interrupted" | "abandoned")
    ));
    assert!(
        facts
            .iter()
            .any(|f| f["type"] == "turn.settled" && f["data"]["outcome"] == "cancelled")
    );
    assert!(
        !h.engine
            .store()
            .get_run_metadata(&id)
            .await
            .unwrap()
            .status
            .is_terminal()
    );
}
