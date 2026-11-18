//! Exact callback capability and sender ordering survive fresh processes and SQLite reopen.
#![allow(clippy::disallowed_methods)] // Native process fixture, never a durable body.

use std::path::Path;
use std::sync::Arc;

use adam_workflow::*;
use serde_json::json;

const RUN: &str = "public-fixed-callback-run";
const WORKFLOW: &str = "workflow//callback-capability//process";
const DATABASE_ENV: &str = "ADAM_CALLBACK_CAPABILITY_DATABASE";
const PHASE_ENV: &str = "ADAM_CALLBACK_CAPABILITY_PHASE";

async fn open(database: &Path) -> Arc<Engine> {
    let registry = WorkflowRegistry::new();
    registry.register_fn(WORKFLOW, |ctx, _| {
        Box::pin(async move {
            let hook = ctx.create_hook(HookOptions {
                purpose: Some(HookPurpose::RemoteReply),
                ..Default::default()
            });
            let first = hook.next().await?;
            let second = hook.next().await?;
            Ok(json!([first, second]))
        })
    });
    Engine::new(
        Arc::new(SqliteStore::open(database).await.unwrap()),
        registry,
        EngineConfig {
            park_after: std::time::Duration::ZERO,
            ..EngineConfig::for_deployment("callback-capability-process")
        },
    )
}

#[tokio::test]
#[ignore = "invoked as a fresh process by callback_capability_survives_process_reopen"]
async fn callback_capability_process_fixture() {
    let database = std::env::var_os(DATABASE_ENV).expect("task-owned fixture database");
    let phase = std::env::var(PHASE_ENV).expect("explicit fixture phase");
    let engine = open(Path::new(&database)).await;
    if phase == "create" {
        engine
            .start(
                WORKFLOW,
                json!(null),
                StartOptions {
                    run_id: Some(RUN.into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        engine.execute_once(RUN).await.unwrap();
    } else {
        let hooks = engine.store().list_hooks(RUN).await.unwrap();
        let hook = &hooks[0];
        assert_eq!(hook.purpose, Some(HookPurpose::RemoteReply));
        engine
            .resume_hook_for_purpose(
                &hook.token,
                json!({"sender":phase,"value":phase}),
                &[HookPurpose::RemoteReply],
            )
            .await
            .unwrap();
        engine.execute_once(RUN).await.unwrap();
    }
}

fn child(database: &Path, phase: &str) {
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "callback_capability_process_fixture",
            "--ignored",
            "--nocapture",
        ])
        .env(DATABASE_ENV, database)
        .env(PHASE_ENV, phase)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "native {phase} child failed: {} {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test]
async fn callback_capability_survives_process_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let first = directory.path().join("first.sqlite");
    child(&first, "create");
    let engine = open(&first).await;
    let original = engine.store().list_hooks(RUN).await.unwrap().remove(0);
    assert_eq!(original.purpose, Some(HookPurpose::RemoteReply));
    assert!(original.token.starts_with("hk_") && original.token.len() == 67);
    drop(engine);
    child(&first, "alice");
    let engine = open(&first).await;
    assert_eq!(
        engine.store().list_hooks(RUN).await.unwrap()[0].token,
        original.token
    );
    assert_eq!(
        engine.store().get_run(RUN).await.unwrap().status,
        RunStatus::Running
    );
    drop(engine);
    child(&first, "bob");
    let engine = open(&first).await;
    assert_eq!(
        engine.get_run(RUN).return_value().await.unwrap(),
        json!([
            {"sender":"alice","value":"alice"},{"sender":"bob","value":"bob"}
        ])
    );
    let events = load_all_events(engine.store().as_ref(), RUN).await.unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(&event.data, EventData::HookCreated { .. }))
            .count(),
        1
    );
    drop(engine);
    let second = directory.path().join("second.sqlite");
    child(&second, "create");
    let engine = open(&second).await;
    let independent = engine.store().list_hooks(RUN).await.unwrap().remove(0);
    assert_eq!(
        independent.hook_id, original.hook_id,
        "same public run and operation identity"
    );
    assert_ne!(
        independent.token, original.token,
        "capability must not derive from public identity"
    );
}
