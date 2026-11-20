//! Actual ordinary provider failures inside one native Session turnStep, not a writer cut.
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use adam_channel::runtime::{RunInput, RunInputMessage, Runtime};
use adam_context::keys::RuntimeModelReference;
use adam_definitions::BoxFuture;
use adam_definitions::agent::ModelInstance;
use adam_instrumentation::lifecycle::InstrumentationEvent;
use adam_model::resolve::ModelResolver;
use adam_model::{
    FinishReason, LanguageModel, ModelError, ModelRequest, ModelStream, ModelStreamPart,
    ResponseMetadata,
};
use adam_protocol::{FailureEffect, RunMode, UserContent};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_session::session::turn_step_types::DurableStepResult;
use adam_session::{SessionRuntime, SessionRuntimeConfig};
use adam_workflow::{EventData, SqliteStore, StepStatus, WorldStore};
use parking_lot::Mutex;
use serde_json::json;

use super::host::{self, Capture};

#[derive(Clone, Copy, Debug)]
enum Failure {
    Method503,
    Stream503ReusedId,
    MissingFinish,
    PersistentUnknown,
    InlineAfterEffect,
}
impl Failure {
    fn exhausted(self) -> bool {
        matches!(self, Self::PersistentUnknown)
    }
}
struct ProviderModel {
    failure: Failure,
    calls: AtomicUsize,
    requests: Mutex<Vec<ModelRequest>>,
}
impl ProviderModel {
    fn new(failure: Failure) -> Self {
        Self {
            failure,
            calls: AtomicUsize::new(0),
            requests: Mutex::default(),
        }
    }
}
fn unavailable() -> ModelError {
    ModelError::ApiCall {
        provider: "fixture".into(),
        status: 503,
        message: "Service unavailable".into(),
        body: "{}".into(),
        data: None,
        retryable: Some(true),
    }
}
impl LanguageModel for ProviderModel {
    fn provider(&self) -> &str {
        "fixture"
    }
    fn model_id(&self) -> &str {
        "native-ordinary-provider-retry"
    }
    fn is_mock(&self) -> bool {
        true
    }
    fn stream(&self, request: ModelRequest) -> BoxFuture<'_, adam_model::ModelResult<ModelStream>> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        if matches!(self.failure, Failure::InlineAfterEffect) && call > 0 {
            assert_eq!(
                call, 1,
                "no provider retry may replay the already executed tool"
            );
            assert_eq!(crate::bundle::INLINE_EFFECTS.load(Ordering::SeqCst), 1);
            let results = request
                .messages
                .iter()
                .filter_map(|message| match message {
                    adam_protocol::ModelMessage::Tool { content, .. } => Some(content),
                    _ => None,
                })
                .flatten()
                .filter_map(|part| match part {
                    adam_protocol::ToolContentPart::ToolResult {
                        tool_call_id,
                        output,
                        ..
                    } if tool_call_id == "kept-inline-call" => Some(output),
                    _ => None,
                })
                .collect::<Vec<_>>();
            assert_eq!(
                results,
                vec![&adam_protocol::ToolResultOutput::Json {
                    value: json!({"kept":"effect-once"})
                }]
            );
        }
        self.requests.lock().push(request);
        let failure = self.failure;
        Box::pin(async move {
            if failure.exhausted() {
                // Existing shared six-call budget, not the three-attempt short 503 policy.
                // No Finish means no verified zero-spend/billing conclusion is available.
                return Err(ModelError::call_failed(
                    "fixture provider reply was lost",
                    FailureEffect::Unknown,
                    true,
                    None,
                ));
            }
            if call == 0 && matches!(failure, Failure::InlineAfterEffect) {
                let parts = futures::stream::iter(vec![
                    Ok(ModelStreamPart::StreamStart {
                        warnings: Vec::new(),
                    }),
                    Ok(ModelStreamPart::ToolCall {
                        tool_call_id: "kept-inline-call".into(),
                        tool_name: "kept_effect".into(),
                        input: json!({}),
                        raw_input: "{}".into(),
                        provider_executed: false,
                        invalid: None,
                        provider_metadata: None,
                    }),
                ]);
                // The actual tool-body effect signal precedes this error.
                // The next request's retained result independently proves adoption.
                let error = futures::stream::once(async {
                    crate::bundle::INLINE_RETURNED.notified().await;
                    assert_eq!(crate::bundle::INLINE_EFFECTS.load(Ordering::SeqCst), 1);
                    Err(unavailable())
                });
                return Ok(Box::pin(futures::StreamExt::chain(parts, error)) as ModelStream);
            }
            let reused_id = matches!(failure, Failure::Stream503ReusedId);
            if call == 0 && matches!(failure, Failure::Method503) {
                return Err(unavailable());
            }
            let mut parts = vec![Ok(ModelStreamPart::StreamStart {
                warnings: Vec::new(),
            })];
            if reused_id {
                // Transport metadata is intentionally equal on both invocations. It is not
                // used as a native key or inserted into a custom/signed metadata namespace.
                parts.push(Ok(ModelStreamPart::ResponseMetadata(ResponseMetadata {
                    id: Some("reused-provider-response".into()),
                    ..Default::default()
                })));
            }
            if call == 0 {
                match failure {
                    Failure::Stream503ReusedId => parts.push(Err(unavailable())),
                    Failure::MissingFinish => {}
                    _ => unreachable!(),
                }
            } else {
                parts.extend([
                    Ok(ModelStreamPart::TextStart {
                        id: "answer".into(),
                        provider_metadata: None,
                    }),
                    Ok(ModelStreamPart::TextDelta {
                        id: "answer".into(),
                        delta: "Ordinary provider retry completed.".into(),
                    }),
                    Ok(ModelStreamPart::TextEnd {
                        id: "answer".into(),
                        provider_metadata: None,
                    }),
                    Ok(ModelStreamPart::Finish {
                        finish_reason: FinishReason::Stop,
                        usage: adam_model::ModelUsage {
                            input_tokens: 10,
                            output_tokens: 2,
                            ..Default::default()
                        },
                        provider_metadata: Some(
                            json!({"gateway":{"cost":0.125}})
                                .as_object()
                                .unwrap()
                                .clone(),
                        ),
                    }),
                ]);
            }
            Ok(Box::pin(futures::stream::iter(parts)) as ModelStream)
        })
    }
}
struct Resolver(Arc<ProviderModel>);
impl ModelResolver for Resolver {
    fn resolve(
        &self,
        _: &RuntimeModelReference,
        _: Option<&ModelInstance>,
    ) -> BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let model = self.0.clone();
        Box::pin(async move { Ok(model as adam_model::SharedModel) })
    }
    fn resolve_id(
        &self,
        _: &str,
    ) -> BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let model = self.0.clone();
        Box::pin(async move { Ok(model as adam_model::SharedModel) })
    }
}

fn terminals(events: &[InstrumentationEvent]) -> Vec<(&str, &str)> {
    events
        .iter()
        .filter_map(|event| match event {
            InstrumentationEvent::ModelCallFailed(data) => {
                Some(("failed", data.idempotency_key.as_str()))
            }
            InstrumentationEvent::ModelCallCompleted(data) => {
                Some(("completed", data.idempotency_key.as_str()))
            }
            InstrumentationEvent::ModelCallAbandoned(data) => {
                Some(("abandoned", data.idempotency_key.as_str()))
            }
            _ => None,
        })
        .collect()
}

async fn run_case(path: &Path, failure: Failure, capture: Capture) {
    let events = host::install_capture(capture);
    let model = Arc::new(ProviderModel::new(failure));
    adam_session::install_default_model_resolver(Arc::new(Resolver(model.clone())));
    let database = Arc::new(SqliteStore::open(path).await.unwrap());
    let engine = host::engine(database.clone());
    let runtime = SessionRuntime::new(
        engine.clone(),
        SessionRuntimeConfig {
            compiled_artifacts_source: RuntimeCompiledArtifactsSource::bundled(),
            session_timeout_ms: Some(None),
            ..Default::default()
        },
    );
    let handle = runtime
        .create_session(RunInput::new(
            adam_channel::ChannelAdapter::bare("http"),
            None,
            RunInputMessage {
                message: Some(UserContent::text(
                    "Exercise actual provider admission and retry",
                )),
                ..Default::default()
            },
            RunMode::Conversation,
        ))
        .await
        .unwrap();
    let id = handle.session_id;
    drop(handle.events);
    // No HarnessClock override exists in this genuine SessionRuntime path. Leave its policy
    // unchanged: the one six-call exhaustion case waits2+4+8+16+32s using the accepted clock.
    #[expect(
        clippy::disallowed_methods,
        reason = "bounded native fixture host wait outside workflow bodies"
    )]
    tokio::time::timeout(
        Duration::from_secs(if failure.exhausted() { 90 } else { 20 }),
        engine.drive(&id),
    )
    .await
    .unwrap()
    .unwrap();
    let expected_calls = if failure.exhausted() {
        adam_harness::model_call_recovery::MODEL_CALL_RECOVERY_MAX_FAILURES as usize + 1
    } else {
        2
    };
    assert_eq!(model.calls.load(Ordering::SeqCst), expected_calls);
    assert_eq!(
        model.requests.lock().len(),
        expected_calls,
        "all observed native starts correspond to actual LanguageModel::stream invocations"
    );
    let steps = database.list_steps(&id).await.unwrap();
    let turns = steps
        .iter()
        .filter(|step| step.step_name == "turnStep")
        .collect::<Vec<_>>();
    assert_eq!(
        turns.len(),
        1,
        "ordinary recovery stays inside one native durable step"
    );
    let step = turns[0];
    assert_eq!(step.attempt, 1);
    assert_eq!(step.status, StepStatus::Completed);
    let journal = adam_workflow::load_all_events(database.as_ref(), &id)
        .await
        .unwrap();
    assert!(
        !journal.iter().any(
            |event| event.correlation_id.as_deref() == Some(step.step_id.as_str())
                && matches!(event.data, EventData::StepRetrying { .. })
        ),
        "ordinary provider failure is not a durable writer retry"
    );
    let public = host::chunks(&database, &id, "default").await;
    assert_eq!(
        public
            .iter()
            .filter(|event| event["type"] == "step.started")
            .count(),
        1
    );
    assert_eq!(
        public
            .iter()
            .filter(|event| event["type"] == "step.completed")
            .count(),
        usize::from(!failure.exhausted())
    );
    assert_eq!(
        public
            .iter()
            .filter(|event| event["type"] == "step.failed")
            .count(),
        usize::from(failure.exhausted())
    );
    assert_eq!(
        public
            .iter()
            .filter(|event| event["type"] == "action.result")
            .count(),
        0,
        "observer mode cannot manufacture an effect"
    );
    if failure.exhausted() {
        let result: DurableStepResult =
            serde_json::from_value(step.output.clone().unwrap()).unwrap();
        let adam_session::session::turn_step_types::DurableStepAction::Park {
            settled: Some(settled),
            ..
        } = result.action
        else {
            panic!("exhaustion must remain a settled recoverable conversation failure")
        };
        assert_eq!(settled.is_error, Some(true));
    } else {
        assert_eq!(
            public
                .iter()
                .filter(|event| event["type"] == "turn.completed")
                .count(),
            1
        );
        assert!(
            public
                .iter()
                .any(|event| event["type"] == "message.completed"
                    && event["data"]["message"] == "Ordinary provider retry completed.")
        );
    }
    {
        let captured = events.lock();
        if matches!(capture, Capture::Filtered | Capture::Unregistered) {
            assert!(
                captured.is_empty(),
                "capture registration/filtering cannot authorize provider lifecycle or change actual admission"
            );
        } else {
            let starts = captured
                .iter()
                .filter_map(|event| match event {
                    InstrumentationEvent::ModelCallStarted(data) => Some(data),
                    _ => None,
                })
                .collect::<Vec<_>>();
            assert_eq!(starts.len(), expected_calls);
            assert_eq!(
                starts
                    .iter()
                    .map(|data| &data.idempotency_key)
                    .collect::<std::collections::BTreeSet<_>>()
                    .len(),
                expected_calls
            );
            for started in &starts {
                let owner = adam_harness::usage_handoff::model_attempt_id(
                    &id,
                    &step.step_id,
                    1,
                    &started.scope.turn_id,
                    u64::from(started.scope.step_index),
                    started.scope.attempt_index,
                );
                assert_eq!(started.scope.attempt_id, owner);
                assert_eq!(
                    started.idempotency_key,
                    format!("model:{owner}:{}", started.scope.step_index)
                );
            }
            let expected = starts
                .iter()
                .enumerate()
                .map(|(index, data)| {
                    (
                        if !failure.exhausted() && index + 1 == expected_calls {
                            "completed"
                        } else {
                            "failed"
                        },
                        data.idempotency_key.as_str(),
                    )
                })
                .collect::<Vec<_>>();
            assert_eq!(
                terminals(&captured),
                expected,
                "each actually started/admitted invocation settles once, including earlier recovered failures"
            );
            for started in starts
                .iter()
                .take(expected_calls - usize::from(!failure.exhausted()))
            {
                let failed=captured.iter().position(|event|matches!(event,InstrumentationEvent::ModelCallFailed(data) if data.idempotency_key==started.idempotency_key)).unwrap();
                let step_failed=captured.iter().position(|event|matches!(event,InstrumentationEvent::StepAttemptFailed(data) if data.scope.attempt_id==started.scope.attempt_id)).unwrap();
                assert!(
                    failed < step_failed,
                    "ordinary native failed fact precedes clearing its prepared attempt scope"
                );
            }
            if matches!(failure, Failure::Stream503ReusedId) {
                let completed = captured
                    .iter()
                    .find_map(|event| match event {
                        InstrumentationEvent::ModelCallCompleted(data) => Some(data),
                        _ => None,
                    })
                    .unwrap();
                // The accepted native Completed projection does not expose the provider's
                // response ID. Both actual streams still emit the same transport metadata;
                // the native owner/key assertions above remain independent of that ID.
                assert_eq!(completed.response_id, None);
            }
        }
    }
    let lifecycle_counts = || {
        let observed = events.lock();
        (
            model.calls.load(Ordering::SeqCst),
            observed
                .iter()
                .filter(|event| matches!(event, InstrumentationEvent::ModelCallStarted(_)))
                .count(),
            terminals(&observed).len(),
        )
    };
    let counts = lifecycle_counts();
    let reopened = Arc::new(SqliteStore::open(path).await.unwrap());
    let fresh = host::engine(reopened.clone());
    #[expect(
        clippy::disallowed_methods,
        reason = "bounded native fixture replay wait"
    )]
    tokio::time::timeout(Duration::from_secs(20), fresh.drive(&id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(lifecycle_counts(), counts);
    assert_eq!(
        host::chunks(&reopened, &id, "default").await,
        public,
        "SQLite reopen replays the exact completed step, not another provider call or terminal projection"
    );
    drop(fresh);
    reopened.pool().close().await;
    drop(runtime);
    drop(engine);
    database.pool().close().await;
}

async fn interrupted_inline_work(path: &Path) {
    eprintln!("MODEL_ORDINARY_FAILURE_CASE=interrupted-after-actual-inline-effect");
    crate::bundle::INLINE_EFFECTS.store(0, Ordering::SeqCst);
    let events = host::install_capture(Capture::Registered);
    let model = Arc::new(ProviderModel::new(Failure::InlineAfterEffect));
    adam_session::install_default_model_resolver(Arc::new(Resolver(model.clone())));
    let database = Arc::new(SqliteStore::open(path).await.unwrap());
    let engine = host::engine(database.clone());
    let runtime = SessionRuntime::new(
        engine.clone(),
        SessionRuntimeConfig {
            compiled_artifacts_source: RuntimeCompiledArtifactsSource::bundled(),
            session_timeout_ms: Some(None),
            ..Default::default()
        },
    );
    let handle = runtime
        .create_session(RunInput::new(
            adam_channel::ChannelAdapter::bare("http"),
            None,
            RunInputMessage {
                message: Some(UserContent::text("Keep the executed inline result")),
                ..Default::default()
            },
            RunMode::Conversation,
        ))
        .await
        .unwrap();
    let id = handle.session_id;
    drop(handle.events);
    #[expect(
        clippy::disallowed_methods,
        reason = "bounded actual native fixture host wait"
    )]
    tokio::time::timeout(Duration::from_secs(20), engine.drive(&id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(model.calls.load(Ordering::SeqCst), 2);
    assert_eq!(crate::bundle::INLINE_EFFECTS.load(Ordering::SeqCst), 1);
    let public = host::chunks(&database, &id, "default").await;
    let results = public
        .iter()
        .filter(|event| {
            event["type"] == "action.result"
                && event["data"]["result"]["callId"] == "kept-inline-call"
        })
        .collect::<Vec<_>>();
    assert_eq!(results.len(), 1);
    assert_eq!(
        results[0]["data"]["result"]["output"],
        json!({"kept":"effect-once"})
    );
    assert_eq!(
        public
            .iter()
            .filter(|event| event["type"] == "step.completed")
            .count(),
        2
    );
    assert!(
        public
            .iter()
            .any(|event| event["type"] == "message.completed"
                && event["data"]["message"] == "Ordinary provider retry completed.")
    );
    {
        let captured = events.lock();
        let starts = captured
            .iter()
            .filter_map(|event| match event {
                InstrumentationEvent::ModelCallStarted(data) => Some(data),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(starts.len(), 2);
        assert_ne!(starts[0].idempotency_key, starts[1].idempotency_key);
        assert_eq!(
            terminals(&captured),
            vec![
                ("failed", starts[0].idempotency_key.as_str()),
                ("completed", starts[1].idempotency_key.as_str())
            ]
        );
        let failed = captured.iter().position(|event| matches!(event, InstrumentationEvent::ModelCallFailed(data) if data.idempotency_key==starts[0].idempotency_key)).unwrap();
        let step_failed = captured.iter().position(|event| matches!(event, InstrumentationEvent::StepAttemptFailed(data) if data.scope.attempt_id==starts[0].scope.attempt_id)).unwrap();
        assert!(failed < step_failed);
    }
    let before = events.lock().len();
    let reopened = Arc::new(SqliteStore::open(path).await.unwrap());
    let fresh = host::engine(reopened.clone());
    #[expect(
        clippy::disallowed_methods,
        reason = "bounded actual native fixture replay wait"
    )]
    tokio::time::timeout(Duration::from_secs(20), fresh.drive(&id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(model.calls.load(Ordering::SeqCst), 2);
    assert_eq!(crate::bundle::INLINE_EFFECTS.load(Ordering::SeqCst), 1);
    assert_eq!(events.lock().len(), before);
    assert_eq!(host::chunks(&reopened, &id, "default").await, public);
    drop(fresh);
    reopened.pool().close().await;
    drop(runtime);
    drop(engine);
    database.pool().close().await;
}

pub async fn run_all(dir: &Path) {
    interrupted_inline_work(&dir.join("interrupted-inline.sqlite")).await;
    for (name, failure, capture) in [
        (
            "503-method-absent-id",
            Failure::Method503,
            Capture::Registered,
        ),
        (
            "503-stream-reused-id",
            Failure::Stream503ReusedId,
            Capture::Registered,
        ),
        (
            "missing-finish",
            Failure::MissingFinish,
            Capture::Registered,
        ),
        (
            "unknown-six-call-exhaustion",
            Failure::PersistentUnknown,
            Capture::Registered,
        ),
        ("503-filtered", Failure::Method503, Capture::Filtered),
        (
            "503-unregistered",
            Failure::Method503,
            Capture::Unregistered,
        ),
    ] {
        eprintln!("MODEL_ORDINARY_FAILURE_CASE={name}");
        run_case(
            &dir.join(format!("ordinary-{name}.sqlite")),
            failure,
            capture,
        )
        .await;
    }
}
