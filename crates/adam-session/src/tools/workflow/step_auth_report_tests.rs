//! Replayed owner-report success must prove the checked send actually completed.
use super::*;
use adam_workflow::{Engine, EngineConfig, MemoryStore, RunStatus, StartOptions, WorkflowRegistry};

const SENDER: &str = "workflow//adam-report-test//sender";

fn engine() -> Arc<Engine> {
    Engine::new(
        Arc::new(MemoryStore::new()),
        WorkflowRegistry::new(),
        EngineConfig {
            park_after: std::time::Duration::ZERO,
            ..EngineConfig::for_deployment("report-test")
        },
    )
}
fn register_sender(engine: &Arc<Engine>, old_unproven_result: bool) {
    engine.registry().register_fn(SENDER, move |ctx, _| {
        Box::pin(async move {
            let acknowledged = ctx.create_hook(HookOptions {
                token: Some("ack".into()),
                ..Default::default()
            });
            let message = serde_json::json!({"kind":"request","replyTo":acknowledged.token()});
            if old_unproven_result {
                // Exact historical step shape: delivery errors were swallowed and Null memoized.
                ctx.step(
                    RESUME_OWNER_HOOK_STEP,
                    serde_json::json!({"inbox":"owner","message":message}),
                    |_, _| async { Ok(JsonValue::Null) },
                )
                .await?;
            } else if send_authorization_report(&ctx, "owner", message)
                .await
                .is_err()
            {
                acknowledged.dispose();
                return Ok(serde_json::json!({"refused":true}));
            }
            acknowledged.next().await?;
            acknowledged.dispose();
            Ok(serde_json::json!({"acknowledged":true}))
        })
    });
}
async fn start(engine: &Arc<Engine>, workflow: &str, run: &str) {
    engine
        .start(
            workflow,
            JsonValue::Null,
            StartOptions {
                run_id: Some(run.into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
}
async fn pump(engine: &Arc<Engine>, run: &str) {
    for _ in 0..10 {
        engine.execute_once(run).await.unwrap();
        if engine.get_run(run).status().await.unwrap().is_terminal() {
            break;
        }
    }
}

#[tokio::test]
async fn a_memoized_unproven_owner_report_refuses_before_waiting_and_never_resends() {
    let engine = engine();
    register_sender(&engine, true);
    start(&engine, SENDER, "sender").await;
    pump(&engine, "sender").await;
    let before = engine.store().list_steps("sender").await.unwrap();
    assert_eq!(before.len(), 1);
    assert_eq!(before[0].output, Some(JsonValue::Null));
    assert!(
        !engine
            .get_run("sender")
            .status()
            .await
            .unwrap()
            .is_terminal()
    );
    // Rebind the current implementation over the same retained run and native operation IDs.
    register_sender(&engine, false);
    pump(&engine, "sender").await;
    assert_eq!(
        engine.get_run("sender").status().await.unwrap(),
        RunStatus::Completed
    );
    assert_eq!(
        engine.get_run("sender").return_value().await.unwrap(),
        serde_json::json!({"refused":true})
    );
    let after = engine.store().list_steps("sender").await.unwrap();
    assert_eq!(
        after.len(),
        1,
        "an unproven result cannot authorize another send"
    );
    assert_eq!(
        after[0].output,
        Some(JsonValue::Null),
        "committed history is preserved"
    );
    let events = adam_workflow::store::load_all_events(engine.store().as_ref(), "sender")
        .await
        .unwrap();
    assert!(
        events
            .iter()
            .all(|event| !matches!(event.data, adam_workflow::EventData::HookReceived { .. }))
    );
}

#[tokio::test]
async fn a_checked_owner_report_replays_once_and_still_requires_the_actual_ack() {
    let engine = engine();
    let owner = "workflow//adam-report-test//owner";
    engine.registry().register_fn(owner, |ctx, _| {
        Box::pin(async move {
            let inbox = ctx.create_hook(HookOptions {
                token: Some("owner".into()),
                ..Default::default()
            });
            while inbox.next().await.is_ok() {}
            Ok(JsonValue::Null)
        })
    });
    start(&engine, owner, "owner-run").await;
    pump(&engine, "owner-run").await;
    register_sender(&engine, false);
    start(&engine, SENDER, "sender").await;
    pump(&engine, "sender").await;
    assert!(
        !engine
            .get_run("sender")
            .status()
            .await
            .unwrap()
            .is_terminal()
    );
    assert_eq!(
        engine.store().list_steps("sender").await.unwrap()[0].output,
        Some(JsonValue::Bool(true))
    );
    pump(&engine, "sender").await;
    let events = adam_workflow::store::load_all_events(engine.store().as_ref(), "owner-run")
        .await
        .unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event.data, adam_workflow::EventData::HookReceived { .. }))
            .count(),
        1
    );
    engine.resume_hook("ack", JsonValue::Null).await.unwrap();
    pump(&engine, "sender").await;
    assert_eq!(
        engine.get_run("sender").return_value().await.unwrap(),
        serde_json::json!({"acknowledged":true})
    );
}
