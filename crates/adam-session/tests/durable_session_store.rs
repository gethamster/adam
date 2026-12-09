//! Port of eve's `execution/durable-session-store.integration.test.ts`: exercises
//! `create_durable_session_state`/`read_durable_session` from inside real workflow steps on a
//! real [`adam_workflow::Engine`], including a step retry, instead of eve's `createTestRuntime`
//! harness.

use std::sync::Arc;

use adam_harness::types::{HarnessSession, SessionAgent};
use adam_protocol::ModelMessage;
use adam_session::durable_session_store::{
    DurableSessionState, create_durable_session_state, read_durable_session,
};
use adam_workflow::{
    Engine, EngineConfig, MemoryStore, StartOptions, StepError, StepOptions, WorkflowError,
    WorkflowRegistry, workflow_id,
};
use serde_json::json;

/// eve's `buildSyntheticSession`.
fn synthetic_session(session_id: &str, marker: &str, history_depth: usize) -> HarnessSession {
    let history: Vec<ModelMessage> = (0..history_depth)
        .map(|index| {
            serde_json::from_value(json!({
                "content": format!("{marker} message {index}"),
                "role": "user",
            }))
            .expect("message")
        })
        .collect();
    HarnessSession {
        agent: SessionAgent {
            system: marker.to_string(),
            ..Default::default()
        },
        continuation_token: format!("test:{session_id}"),
        history: history.into(),
        session_id: session_id.to_string(),
        ..Default::default()
    }
}

fn write_step_input(marker: &str, history_depth: usize, session_id: &str) -> serde_json::Value {
    json!({"marker": marker, "historyDepth": history_depth, "sessionId": session_id})
}

fn read_projection(state: &DurableSessionState) -> serde_json::Value {
    let durable = read_durable_session(state).expect("read the embedded checkpoint");
    json!({
        "marker": durable.agent.system,
        "historyDepth": durable.history.len(),
        "sessionId": durable.session_id,
    })
}

/// eve: "each step's readDurableSession returns the immediately-preceding write" and "a
/// standalone read step after several writes returns the latest returned state", driven off one
/// registered workflow the way eve's fixture drives both cases off `durableSessionStoreFixtureWorkflow`.
fn register_store_fixture(registry: &WorkflowRegistry) {
    registry.register_fn(
        workflow_id("adam", "durableSessionStoreFixture"),
        |ctx, input| {
            Box::pin(async move {
                let session_id = ctx.run_id();
                let markers = input["markers"].as_array().cloned().unwrap_or_default();
                let mut reads_after_each_write = Vec::new();
                let mut current_state: Option<DurableSessionState> = None;
                for marker in &markers {
                    let marker_name = marker["marker"].as_str().unwrap_or_default().to_string();
                    let history_depth = marker["historyDepth"].as_u64().unwrap_or(0) as usize;
                    let written = ctx
                        .step(
                            "write",
                            write_step_input(&marker_name, history_depth, &session_id),
                            |_step, input| async move {
                                let marker = input["marker"].as_str().unwrap_or_default();
                                let history_depth =
                                    input["historyDepth"].as_u64().unwrap_or(0) as usize;
                                let session_id = input["sessionId"].as_str().unwrap_or_default();
                                let session = synthetic_session(session_id, marker, history_depth);
                                let state = create_durable_session_state(&session);
                                Ok(serde_json::to_value(state).expect("serializable state"))
                            },
                        )
                        .await?;
                    let state: DurableSessionState =
                        serde_json::from_value(written).expect("durable session state");
                    let read = ctx
                        .step(
                            "read",
                            serde_json::to_value(&state).expect("serializable state"),
                            |_step, input| async move {
                                let state: DurableSessionState =
                                    serde_json::from_value(input).expect("durable session state");
                                Ok(read_projection(&state))
                            },
                        )
                        .await?;
                    reads_after_each_write.push(read);
                    current_state = Some(state);
                }
                let current_state = current_state.expect("fixture requires at least one marker");
                let tail_read = ctx
                    .step(
                        "read",
                        serde_json::to_value(&current_state).expect("serializable state"),
                        |_step, input| async move {
                            let state: DurableSessionState =
                                serde_json::from_value(input).expect("durable session state");
                            Ok(read_projection(&state))
                        },
                    )
                    .await?;
                Ok(json!({
                    "sessionId": session_id,
                    "readsAfterEachWrite": reads_after_each_write,
                    "tailReadAfterAllWrites": tail_read,
                }))
            })
        },
    );
}

/// eve: "a write-step retry's returned state is what the subsequent read returns".
fn register_retry_fixture(registry: &WorkflowRegistry) {
    registry.register_fn(
        workflow_id("adam", "durableSessionRetryFixture"),
        |ctx, _input| {
            Box::pin(async move {
                let session_id = ctx.run_id();
                // Seed write mirrors production, where `createSessionStep` always creates the
                // first durable session state before later turns run.
                ctx.step(
                    "write",
                    write_step_input("seed", 0, &session_id),
                    |_step, input| async move {
                        let marker = input["marker"].as_str().unwrap_or_default();
                        let history_depth = input["historyDepth"].as_u64().unwrap_or(0) as usize;
                        let session_id = input["sessionId"].as_str().unwrap_or_default();
                        let session = synthetic_session(session_id, marker, history_depth);
                        let state = create_durable_session_state(&session);
                        Ok(serde_json::to_value(state).expect("serializable state"))
                    },
                )
                .await?;

                let with_retry = ctx
                    .step_with(
                        "write-with-retry",
                        write_step_input("after-retry", 9, &session_id),
                        StepOptions { max_retries: 3, ..Default::default() },
                        |step, input| async move {
                            if step.attempt == 1 {
                                return Err(StepError::retryable(
                                    "durable-session-write-with-retry: intentional first-attempt failure",
                                    None,
                                ));
                            }
                            let marker = input["marker"].as_str().unwrap_or_default();
                            let history_depth =
                                input["historyDepth"].as_u64().unwrap_or(0) as usize;
                            let session_id = input["sessionId"].as_str().unwrap_or_default();
                            let session = synthetic_session(session_id, marker, history_depth);
                            let state = create_durable_session_state(&session);
                            Ok(json!({
                                "attempt": step.attempt,
                                "sessionState": state,
                            }))
                        },
                    )
                    .await?;
                let write_attempt = with_retry["attempt"].as_u64().unwrap_or_default();
                let session_state: DurableSessionState =
                    serde_json::from_value(with_retry["sessionState"].clone())
                        .expect("durable session state");

                let read_after_retry = ctx
                    .step(
                        "read",
                        serde_json::to_value(&session_state).expect("serializable state"),
                        |_step, input| async move {
                            let state: DurableSessionState =
                                serde_json::from_value(input).expect("durable session state");
                            Ok(read_projection(&state))
                        },
                    )
                    .await?;

                Ok::<_, WorkflowError>(json!({
                    "sessionId": session_id,
                    "writeAttempt": write_attempt,
                    "readAfterRetry": read_after_retry,
                }))
            })
        },
    );
}

/// eve: "each step's readDurableSession returns the immediately-preceding write".
#[tokio::test]
async fn each_steps_read_durable_session_returns_the_immediately_preceding_write() {
    let registry = WorkflowRegistry::new();
    register_store_fixture(&registry);
    let engine = Engine::new(
        Arc::new(MemoryStore::new()),
        registry,
        EngineConfig {
            park_after: std::time::Duration::ZERO,
            ..EngineConfig::for_deployment("test")
        },
    );
    let run = engine
        .start(
            &workflow_id("adam", "durableSessionStoreFixture"),
            json!({
                "markers": [
                    {"marker": "alpha", "historyDepth": 1},
                    {"marker": "beta", "historyDepth": 3},
                    {"marker": "gamma", "historyDepth": 5},
                ],
            }),
            StartOptions::default(),
        )
        .await
        .unwrap();
    engine.drive(run.run_id()).await.unwrap();
    let result = run.return_value().await.unwrap();
    let session_id = result["sessionId"].as_str().unwrap().to_string();
    assert_eq!(
        result["readsAfterEachWrite"],
        json!([
            {"historyDepth": 1, "marker": "alpha", "sessionId": session_id},
            {"historyDepth": 3, "marker": "beta", "sessionId": session_id},
            {"historyDepth": 5, "marker": "gamma", "sessionId": session_id},
        ])
    );
}

/// eve: "a standalone read step after several writes returns the latest returned state".
#[tokio::test]
async fn a_standalone_read_step_after_several_writes_returns_the_latest_returned_state() {
    let registry = WorkflowRegistry::new();
    register_store_fixture(&registry);
    let engine = Engine::new(
        Arc::new(MemoryStore::new()),
        registry,
        EngineConfig {
            park_after: std::time::Duration::ZERO,
            ..EngineConfig::for_deployment("test")
        },
    );
    let run = engine
        .start(
            &workflow_id("adam", "durableSessionStoreFixture"),
            json!({
                "markers": [
                    {"marker": "first", "historyDepth": 0},
                    {"marker": "second", "historyDepth": 2},
                    {"marker": "third", "historyDepth": 4},
                    {"marker": "fourth", "historyDepth": 6},
                ],
            }),
            StartOptions::default(),
        )
        .await
        .unwrap();
    engine.drive(run.run_id()).await.unwrap();
    let result = run.return_value().await.unwrap();
    let session_id = result["sessionId"].as_str().unwrap().to_string();
    assert_eq!(
        result["tailReadAfterAllWrites"],
        json!({"historyDepth": 6, "marker": "fourth", "sessionId": session_id})
    );
}

/// eve: "a write-step retry's returned state is what the subsequent read returns".
#[tokio::test]
async fn a_write_step_retrys_returned_state_is_what_the_subsequent_read_returns() {
    let registry = WorkflowRegistry::new();
    register_retry_fixture(&registry);
    let engine = Engine::new(
        Arc::new(MemoryStore::new()),
        registry,
        EngineConfig {
            park_after: std::time::Duration::ZERO,
            step_retry_delay: std::time::Duration::from_millis(5),
            ..EngineConfig::for_deployment("test")
        },
    );
    let run = engine
        .start(
            &workflow_id("adam", "durableSessionRetryFixture"),
            serde_json::Value::Null,
            StartOptions::default(),
        )
        .await
        .unwrap();
    engine.drive(run.run_id()).await.unwrap();
    let result = run.return_value().await.unwrap();
    let session_id = result["sessionId"].as_str().unwrap().to_string();
    assert_eq!(result["writeAttempt"], json!(2));
    assert_eq!(
        result["readAfterRetry"],
        json!({"historyDepth": 9, "marker": "after-retry", "sessionId": session_id})
    );
}
