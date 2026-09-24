//! Rendering channel-owned live activity effects (`execution/session-activity-renderer-step.ts`).
//!
//! Ports eve `execution/session-activity-renderer-step.test.ts`'s "isolates renderer state and
//! continues after a renderer failure": each renderer gets up to two attempts with a real 250ms
//! delay between them; a renderer that exhausts both attempts keeps its prior state and the loop
//! moves on to the next renderer (failure isolation), while a renderer that succeeds records its
//! new state. The whole render runs inside one durable step (eve's `"use step"`), so the retry
//! delay is an ordinary real-time wait, not a journaled durable sleep — the same distinction
//! [`WorkflowCtx::sleep`] draws between a workflow body and a step body. eve's companion
//! `disposeSessionActivityStep` (best-effort `.dispose()` cleanup, no retry) is not covered by
//! the test file this ports and is out of scope here.

use adam_channel::activity_renderer::{ActivityRenderInput, ChannelActivityPresentation};
use adam_context::ContextReaderExt as _;
use adam_context::deserialize_context;
use adam_protocol::activity::ActivitySnapshotV1;
use adam_protocol::{JsonObject, JsonValue};
use adam_runtime::runtime_context_keys::CHANNEL_KEY;
use adam_workflow::{StepError, WorkflowCtx};

use crate::error::{SessionError, SessionResult};

/// Inputs for [`render_session_activity_step`].
#[derive(Clone, Debug)]
pub struct RenderSessionActivityStepInput {
    pub renderer_states: JsonObject,
    pub serialized_context: JsonObject,
    pub snapshot: ActivitySnapshotV1,
}

/// Runs channel-owned activity effects from collector-owned immutable context, inside a durable
/// step so each renderer's retries are ordinary real-time waits.
pub async fn render_session_activity_step(
    ctx: &WorkflowCtx,
    input: RenderSessionActivityStepInput,
) -> SessionResult<JsonObject> {
    let payload = serde_json::json!({
        "rendererStates": input.renderer_states,
        "serializedContext": input.serialized_context,
        "snapshot": input.snapshot,
    });
    let step_ctx = ctx.clone();
    let value = ctx
        .step("renderSessionActivity", payload, move |_step, input| {
            let ctx = step_ctx.clone();
            async move {
                render_session_activity(&ctx, input)
                    .await
                    .map_err(|error| StepError::fatal(error.to_string()))
            }
        })
        .await?;
    let rendered = value
        .as_object()
        .cloned()
        .ok_or_else(|| SessionError::message("renderSessionActivity did not return an object"))?;
    Ok(rendered)
}

async fn render_session_activity(ctx: &WorkflowCtx, input: JsonValue) -> SessionResult<JsonValue> {
    let renderer_states = input
        .get("rendererStates")
        .and_then(JsonValue::as_object)
        .cloned()
        .unwrap_or_default();
    let serialized_context = input
        .get("serializedContext")
        .and_then(JsonValue::as_object)
        .cloned()
        .unwrap_or_default();
    let snapshot: ActivitySnapshotV1 = serde_json::from_value(
        input
            .get("snapshot")
            .cloned()
            .ok_or_else(|| SessionError::message("renderSessionActivity requires a snapshot"))?,
    )?;

    let container = deserialize_context(serialized_context).await?;
    let adapter = container.require(&CHANNEL_KEY)?;
    let presentation = adam_channel::activity_renderer::get_channel_activity_presentation(adapter)
        .ok_or_else(|| SessionError::message("Channel has no activity presentation."))?;
    let destination = (presentation.destination)(adapter.state.as_ref());

    let rendered =
        render_activity_presentation(ctx, &presentation, destination, &snapshot, renderer_states)
            .await?;
    Ok(JsonValue::Object(rendered))
}

/// The renderer retry/isolation loop, independent of context plumbing so it can be exercised
/// directly against a hand-built [`ChannelActivityPresentation`].
async fn render_activity_presentation(
    ctx: &WorkflowCtx,
    presentation: &ChannelActivityPresentation,
    destination: JsonObject,
    snapshot: &ActivitySnapshotV1,
    renderer_states: JsonObject,
) -> SessionResult<JsonObject> {
    let mut states = renderer_states;
    for renderer in &presentation.renderers {
        for attempt in 0..2u32 {
            let state = states
                .get(renderer.id())
                .cloned()
                .unwrap_or(JsonValue::Null);
            let outcome = renderer
                .render(ActivityRenderInput {
                    destination: destination.clone(),
                    snapshot: snapshot.clone(),
                    state,
                })
                .await;
            match outcome {
                Ok(next_state) => {
                    states.insert(renderer.id().to_string(), next_state);
                    break;
                }
                Err(error) => {
                    tracing::error!(
                        renderer_id = renderer.id(),
                        attempt = attempt + 1,
                        revision = snapshot.revision,
                        error = %error,
                        "activity renderer failed"
                    );
                    if attempt == 0 {
                        ctx.sleep(chrono::Duration::milliseconds(250)).await?;
                    }
                }
            }
        }
    }
    Ok(states)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use adam_channel::activity_renderer::ChannelActivityRenderer;
    use adam_definitions::BoxFuture;
    use adam_workflow::{Engine, EngineConfig, MemoryStore, WorkflowRegistry};
    use parking_lot::Mutex;

    use super::*;

    /// `ActivityRenderInput` carries no `Clone`/`Debug` upstream, so calls are recorded as their
    /// three plain fields instead of the struct itself.
    #[derive(Clone, Debug, PartialEq)]
    struct RecordedCall {
        destination: JsonObject,
        snapshot: ActivitySnapshotV1,
        state: JsonValue,
    }

    struct RecordingRenderer {
        id: &'static str,
        calls: Mutex<Vec<RecordedCall>>,
        attempts: AtomicUsize,
        outcome: fn(usize) -> Result<JsonValue, String>,
    }

    impl RecordingRenderer {
        fn new(id: &'static str, outcome: fn(usize) -> Result<JsonValue, String>) -> Arc<Self> {
            Arc::new(Self {
                id,
                calls: Mutex::new(Vec::new()),
                attempts: AtomicUsize::new(0),
                outcome,
            })
        }

        fn call_count(&self) -> usize {
            self.calls.lock().len()
        }

        fn last_call(&self) -> RecordedCall {
            self.calls.lock().last().expect("at least one call").clone()
        }
    }

    impl ChannelActivityRenderer for RecordingRenderer {
        fn id(&self) -> &str {
            self.id
        }
        fn render(
            &self,
            input: ActivityRenderInput,
        ) -> BoxFuture<'_, Result<JsonValue, adam_channel::BoxError>> {
            self.calls.lock().push(RecordedCall {
                destination: input.destination,
                snapshot: input.snapshot,
                state: input.state,
            });
            let attempt = self.attempts.fetch_add(1, Ordering::SeqCst);
            let outcome = (self.outcome)(attempt);
            Box::pin(async move { outcome.map_err(|error| error.into()) })
        }
    }

    fn engine(registry: WorkflowRegistry) -> Arc<Engine> {
        Engine::new(
            Arc::new(MemoryStore::new()),
            registry,
            EngineConfig::for_deployment("build:test"),
        )
    }

    #[tokio::test]
    async fn isolates_renderer_state_and_continues_after_a_renderer_failure() {
        let failed =
            RecordingRenderer::new("failed", |_attempt| Err("provider unavailable".to_string()));
        let status = RecordingRenderer::new("status", |_attempt| {
            Ok(serde_json::json!({ "status": "Working..." }))
        });
        let mut destination = JsonObject::new();
        destination.insert("channelId".into(), JsonValue::from("C1"));
        destination.insert("threadTs".into(), JsonValue::from("T1"));
        let presentation = ChannelActivityPresentation {
            destination: {
                let destination = destination.clone();
                Arc::new(move |_state| destination.clone())
            },
            renderers: vec![
                failed.clone() as Arc<dyn ChannelActivityRenderer>,
                status.clone() as Arc<dyn ChannelActivityRenderer>,
            ],
        };
        let snapshot = ActivitySnapshotV1::default();
        let mut renderer_states = JsonObject::new();
        renderer_states.insert("failed".into(), serde_json::json!({ "attempt": 1 }));
        renderer_states.insert(
            "status".into(),
            serde_json::json!({ "status": "Thinking..." }),
        );

        let registry = WorkflowRegistry::new();
        let workflow_destination = destination.clone();
        registry.register_fn("workflow//tests//renderActivity", move |ctx, _input| {
            let presentation = presentation.clone();
            let destination = workflow_destination.clone();
            let snapshot = snapshot.clone();
            let renderer_states = renderer_states.clone();
            Box::pin(async move {
                // Runs the retry loop from inside a step body, exactly as
                // `render_session_activity_step` does, so its `ctx.sleep` calls take the
                // inline real-timer path (`WorkflowCtx::sleep`'s step-body branch) instead of
                // the durable journaled path a bare workflow body would hit.
                let step_ctx = ctx.clone();
                let value = ctx
                    .step("renderActivity", JsonValue::Null, move |_step, _input| {
                        let ctx = step_ctx.clone();
                        let presentation = presentation.clone();
                        let destination = destination.clone();
                        let snapshot = snapshot.clone();
                        let renderer_states = renderer_states.clone();
                        async move {
                            let rendered = render_activity_presentation(
                                &ctx,
                                &presentation,
                                destination,
                                &snapshot,
                                renderer_states,
                            )
                            .await
                            .map_err(|error| StepError::fatal(error.to_string()))?;
                            Ok(JsonValue::Object(rendered))
                        }
                    })
                    .await
                    .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
                Ok(value)
            })
        });
        let engine = engine(registry);
        let run = engine
            .start(
                "workflow//tests//renderActivity",
                JsonValue::Null,
                Default::default(),
            )
            .await
            .expect("start");
        // `start` only creates the run; nothing executes it until driven.
        engine
            .drive(run.run_id())
            .await
            .expect("drive the run to completion");
        let output = run.return_value().await.expect("the render step completes");

        assert_eq!(
            output,
            serde_json::json!({
                "failed": { "attempt": 1 },
                "status": { "status": "Working..." },
            }),
            "the failing renderer's prior state is left untouched; the succeeding renderer's new state is recorded"
        );

        assert_eq!(
            failed.call_count(),
            2,
            "a renderer that exhausts both attempts is retried exactly once"
        );
        let last_failed_call = failed.last_call();
        assert_eq!(last_failed_call.destination, destination);
        assert_eq!(last_failed_call.state, serde_json::json!({ "attempt": 1 }));

        assert_eq!(
            status.call_count(),
            1,
            "a renderer that succeeds is not retried"
        );
        let status_call = status.last_call();
        assert_eq!(status_call.destination, destination);
        assert_eq!(
            status_call.state,
            serde_json::json!({ "status": "Thinking..." })
        );
    }
}
