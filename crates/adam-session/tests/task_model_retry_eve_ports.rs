//! Port of eve's `execution/task-model-retry.integration.test.ts`, with its fixture
//! (`internal/testing/task-model-retry-workflow.ts`) rebuilt here.
//!
//! eve exercises real Workflow step retry over a task-mode model call: the model throws a
//! recoverable error on every attempt up to `failThroughAttempt`, and Workflow retries the durable
//! step (reading the same committed [`DurableSessionState`] snapshot fresh each time) until it
//! succeeds or exhausts its default 3 retries. Here the fixture workflow is a real
//! [`adam_workflow::Engine`] run: one step commits the initial session snapshot, a second step
//! (default [`StepOptions`]) runs [`ToolLoopHarness::run_step`] in [`RunMode::Task`] against a
//! [`MockModel`] that fails through the current [`StepCtx::attempt`], and — since a task-mode
//! recoverable model failure is rethrown by the harness for the durable step to retry — the
//! workflow body's `try`/`catch` around that step runs one more step to notify the parent exactly
//! once after retries are exhausted.

#[path = "support/mod.rs"]
mod support;

use adam_compiler::manifest::CompiledRuntimeModelReference;
use adam_context::keys::RuntimeModelReference;
use adam_definitions::agent::ModelRouting;
use adam_harness::{
    CompactionConfig, HarnessSession, HarnessToolMap, SessionAgent, StepInput, StepNext,
    ToolLoopHarness, ToolLoopHarnessConfig,
};
use adam_model::{MockModel, MockModelResponse, SharedModel};
use adam_protocol::{JsonValue, ModelMessage, RunMode, UserContent, UserMessageKind};
use adam_session::durable_session_store::{DurableSessionState, create_durable_session_state};
use adam_workflow::StepError;
use serde_json::json;

fn model_reference() -> RuntimeModelReference {
    RuntimeModelReference {
        model: CompiledRuntimeModelReference {
            id: "task-model-retry-fixture".into(),
            routing: ModelRouting::External {
                provider: "eve-integration-mock".into(),
            },
            context_window_tokens: None,
            max_output_tokens: None,
            provider_options: None,
            prompt_cache_ttl: None,
            source: None,
        },
        reasoning: None,
    }
}

fn prior_history() -> Vec<ModelMessage> {
    vec![
        ModelMessage::User {
            content: adam_protocol::UserMessageContent::Text(
                "Complete the delegated task.".to_string(),
            ),
            kind: Some(UserMessageKind::User),
            metadata: None,
            provider_options: None,
        },
        ModelMessage::assistant_text("Prior durable work is complete."),
    ]
}

fn initial_session(session_id: &str) -> HarnessSession {
    HarnessSession {
        agent: SessionAgent {
            system: "You are a test assistant.".into(),
            model_reference: Some(model_reference()),
            ..SessionAgent::default()
        },
        compaction: CompactionConfig {
            recent_window_size: 10,
            threshold: 100_000,
            threshold_percent: Some(0.9),
            ..CompactionConfig::default()
        },
        continuation_token: format!("subagent:{session_id}"),
        history: prior_history().into(),
        session_id: session_id.into(),
        ..HarnessSession::default()
    }
}

fn resolve_model(model: MockModel) -> adam_harness::ResolveModelFn {
    let model: SharedModel = std::sync::Arc::new(model);
    std::sync::Arc::new(move |_reference, _instance| {
        let model = model.clone();
        Box::pin(async move { Ok(model) })
    })
}

/// The real clock, except that the harness's pauses between reissues of a failed model call
/// (2 to 32 s, about a minute per Workflow attempt) end at once. These tests are about the
/// Workflow step retry and the parent notification, not about how long the harness waits.
struct InstantPauses;

impl adam_harness::HarnessClock for InstantPauses {
    fn now_ms(&self) -> u64 {
        adam_harness::SystemClock.now_ms()
    }
    fn sleep(&self, _ms: u64) -> adam_definitions::BoxFuture<'static, ()> {
        Box::pin(async {})
    }
    fn random_unit(&self) -> f64 {
        adam_harness::SystemClock.random_unit()
    }
}

/// The fixture's `taskModelRetryStep`: one Workflow attempt of the task-mode model call.
// `HarnessError` is the harness's own fixed error type.
#[allow(clippy::result_large_err)]
async fn task_model_retry_step(
    attempt: u32,
    fail_through_attempt: u64,
    session_state: &DurableSessionState,
) -> Result<JsonValue, adam_harness::HarnessError> {
    let durable = session_state.session();
    let session = HarnessSession {
        agent: SessionAgent {
            system: durable.agent.system.clone(),
            model_reference: Some(model_reference()),
            ..SessionAgent::default()
        },
        compaction: CompactionConfig {
            recent_window_size: 10,
            threshold: 100_000,
            ..CompactionConfig::default()
        },
        continuation_token: durable.continuation_token.clone(),
        history: durable.history.clone(),
        session_id: durable.session_id.clone(),
        ..HarnessSession::default()
    };
    let history_before_model_call = session.history.clone();

    let model = if u64::from(attempt) <= fail_through_attempt {
        let message = format!("recoverable task failure on Workflow attempt {attempt}");
        MockModel::respond_async(move |_| {
            let message = message.clone();
            Box::pin(async move { Err(message.into()) })
        })
    } else {
        MockModel::respond_async(|_| {
            Box::pin(async move { Ok(MockModelResponse::from("Recovered task output.")) })
        })
    };
    let mut config =
        ToolLoopHarnessConfig::new(RunMode::Task, HarnessToolMap::new(), resolve_model(model));
    config.deployment_host = None;
    config.clock = std::sync::Arc::new(InstantPauses);
    let harness = ToolLoopHarness::new(config);
    let result = harness
        .run_step(
            session,
            Some(StepInput {
                message: Some(UserContent::text("Continue the delegated task.")),
                ..StepInput::default()
            }),
        )
        .await?;
    let StepNext::Done(done) = result.next else {
        panic!(
            "task model retry fixture expected a completed task result: {:?}",
            result.next
        );
    };
    let output = done
        .output
        .as_str()
        .expect("a string task output")
        .to_string();
    Ok(json!({
        "attempt": attempt,
        "historyBeforeModelCall": history_before_model_call,
        "history": result.session.history,
        "output": output,
    }))
}

const TASK_MODEL_RETRY_WORKFLOW: &str = "workflow//adam-session-tests//taskModelRetryFixture";

fn register_task_model_retry_workflow(world: &support::World) {
    world
        .engine
        .registry()
        .register_fn(TASK_MODEL_RETRY_WORKFLOW, |ctx, input| {
            Box::pin(async move {
                let session_id = ctx.run_id().to_string();
                let fail_through_attempt = input
                    .get("failThroughAttempt")
                    .and_then(JsonValue::as_u64)
                    .unwrap_or(0);

                let session_state = ctx
                    .step(
                        "createTaskModelRetrySession",
                        json!({ "sessionId": session_id }),
                        |_step, input| async move {
                            let session_id = input
                                .get("sessionId")
                                .and_then(JsonValue::as_str)
                                .unwrap_or_default()
                                .to_string();
                            let state = create_durable_session_state(&initial_session(&session_id));
                            serde_json::to_value(state)
                                .map_err(|error| StepError::fatal(error.to_string()))
                        },
                    )
                    .await?;
                let session_state: DurableSessionState =
                    serde_json::from_value(session_state).expect("a valid committed session state");

                match ctx
                    .step(
                        "taskModelRetry",
                        serde_json::to_value(&session_state).unwrap(),
                        move |step, input| {
                            let session_state: DurableSessionState =
                                serde_json::from_value(input).expect("a valid session state");
                            async move {
                                task_model_retry_step(step.attempt, fail_through_attempt, &session_state)
                                    .await
                                    .map_err(|error| StepError::failed(error.to_string()))
                            }
                        },
                    )
                    .await
                {
                    Ok(result) => Ok(json!({
                        "kind": "completed",
                        "parentNotifications": 0,
                        "result": result,
                    })),
                    Err(error) => {
                        let notification = ctx
                            .step(
                                "recordTaskModelFailureForParent",
                                json!({ "message": error.to_string() }),
                                |_step, input| async move { Ok(input) },
                            )
                            .await?;
                        Ok(json!({
                            "kind": "failed",
                            "parentNotifications": 1,
                            "failureMessage": notification.get("message").cloned().unwrap_or(JsonValue::Null),
                        }))
                    }
                }
            })
        });
}

#[tokio::test]
async fn retries_a_recoverable_task_error_from_the_committed_session_snapshot() {
    let world = support::World::new();
    register_task_model_retry_workflow(&world);
    let handle = world
        .engine
        .start(
            TASK_MODEL_RETRY_WORKFLOW,
            json!({ "failThroughAttempt": 1 }),
            adam_workflow::StartOptions::default(),
        )
        .await
        .expect("start the fixture workflow");
    world.drive(handle.run_id(), 200).await;
    let outcome = handle
        .return_value()
        .await
        .expect("the fixture workflow completes");

    assert_eq!(outcome["kind"], "completed");
    assert_eq!(outcome["parentNotifications"], 0);
    assert_eq!(outcome["result"]["attempt"], 2);
    assert_eq!(outcome["result"]["output"], "Recovered task output.");
    assert_eq!(
        outcome["result"]["historyBeforeModelCall"],
        json!([
            { "content": "Complete the delegated task.", "kind": "user", "role": "user" },
            { "content": "Prior durable work is complete.", "role": "assistant" },
        ])
    );
    let history = outcome["result"]["history"]
        .as_array()
        .expect("a history array");
    assert!(
        history.iter().any(|message| message.get("content")
            == Some(&JsonValue::String(
                "Prior durable work is complete.".to_string()
            ))),
        "{history:?}"
    );
    assert!(
        serde_json::to_string(history)
            .unwrap()
            .contains("Recovered task output."),
        "{history:?}"
    );
}

#[tokio::test]
async fn notifies_the_parent_once_after_workflow_exhausts_persistent_failures() {
    let world = support::World::new();
    register_task_model_retry_workflow(&world);
    let handle = world
        .engine
        .start(
            TASK_MODEL_RETRY_WORKFLOW,
            json!({ "failThroughAttempt": u64::MAX }),
            adam_workflow::StartOptions::default(),
        )
        .await
        .expect("start the fixture workflow");
    world.drive(handle.run_id(), 200).await;
    let outcome = handle
        .return_value()
        .await
        .expect("the fixture workflow completes");

    assert_eq!(outcome["kind"], "failed");
    assert_eq!(outcome["parentNotifications"], 1);
    let failure_message = outcome["failureMessage"]
        .as_str()
        .expect("a failure message");
    assert!(
        failure_message
            .contains("failed after 3 retries: recoverable task failure on Workflow attempt 4"),
        "{failure_message}"
    );
}
