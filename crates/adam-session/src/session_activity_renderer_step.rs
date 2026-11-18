//! Runs channel-owned activity render/dispose effects from collector-owned immutable context
//! (`execution/session-activity-renderer-step.ts`).
//!
//! The activity collector (`activity_collector.rs`) owns reduction; a channel's presentation
//! (`adam-channel`'s `ChannelActivityRenderer`s, stamped on the adapter) owns every side effect. A
//! failed renderer is retried once after a short backoff and otherwise logged, never fails the
//! collector; a channel with no activity presentation is the one error that does.

use std::time::Duration;

use adam_channel::activity_renderer::{
    ActivityDisposeInput, ActivityRenderInput, ChannelActivityPresentation,
    get_channel_activity_presentation,
};
use adam_channel::adapter::ChannelAdapter;
use adam_context::ContextContainer;
use adam_context::key::ContextReaderExt as _;
use adam_context::serialize::deserialize_context;
use adam_protocol::activity::ActivitySnapshotV1;
use adam_protocol::{JsonObject, JsonValue};
use adam_runtime::runtime_context_keys::CHANNEL_KEY;

use crate::error::{SessionError, SessionResult};

const RENDERER_RETRY_BACKOFF: Duration = Duration::from_millis(250);

/// Runs every renderer of the resolved channel presentation, retrying each once on failure.
pub async fn render_session_activity_step(
    renderer_states: JsonObject,
    serialized_context: JsonObject,
    snapshot: ActivitySnapshotV1,
) -> SessionResult<JsonObject> {
    let ctx = deserialize_context(serialized_context).await?;
    render_from_context(&ctx, renderer_states, &snapshot).await
}

/// Best-effort cleanup of transient provider state when collector ownership expires.
pub async fn dispose_session_activity_step(
    renderer_states: JsonObject,
    serialized_context: JsonObject,
) -> SessionResult<()> {
    let ctx = deserialize_context(serialized_context).await?;
    dispose_from_context(&ctx, renderer_states).await
}

async fn render_from_context(
    ctx: &ContextContainer,
    renderer_states: JsonObject,
    snapshot: &ActivitySnapshotV1,
) -> SessionResult<JsonObject> {
    let (adapter, destination, presentation) = resolve_activity_presentation(ctx)?;
    let mut states = renderer_states;
    for renderer in &presentation.renderers {
        for attempt in 0..2u32 {
            let state = states
                .get(renderer.id())
                .cloned()
                .unwrap_or(JsonValue::Null);
            match renderer
                .render(ActivityRenderInput {
                    destination: destination.clone(),
                    snapshot: snapshot.clone(),
                    state,
                })
                .await
            {
                Ok(next_state) => {
                    states.insert(renderer.id().to_string(), next_state);
                    break;
                }
                Err(error) => {
                    tracing::error!(
                        adapter_kind = %adapter.kind,
                        attempt = attempt + 1,
                        renderer_id = renderer.id(),
                        revision = snapshot.revision,
                        %error,
                        "activity renderer failed"
                    );
                    if attempt == 0 {
                        tokio::time::sleep(RENDERER_RETRY_BACKOFF).await;
                    }
                }
            }
        }
    }
    Ok(states)
}

async fn dispose_from_context(
    ctx: &ContextContainer,
    renderer_states: JsonObject,
) -> SessionResult<()> {
    let (adapter, destination, presentation) = resolve_activity_presentation(ctx)?;
    for renderer in &presentation.renderers {
        let state = renderer_states
            .get(renderer.id())
            .cloned()
            .unwrap_or(JsonValue::Null);
        if let Err(error) = renderer
            .dispose(ActivityDisposeInput {
                destination: destination.clone(),
                state,
            })
            .await
        {
            tracing::error!(
                adapter_kind = %adapter.kind,
                renderer_id = renderer.id(),
                %error,
                "activity renderer disposal failed"
            );
        }
    }
    Ok(())
}

fn resolve_activity_presentation(
    ctx: &ContextContainer,
) -> SessionResult<(
    ChannelAdapter,
    JsonObject,
    std::sync::Arc<ChannelActivityPresentation>,
)> {
    let adapter = ctx.require(&CHANNEL_KEY)?.clone();
    let Some(presentation) = get_channel_activity_presentation(&adapter) else {
        return Err(SessionError::message(
            "Channel has no activity presentation.",
        ));
    };
    let destination = (presentation.destination)(adapter.state.as_ref());
    Ok((adapter, destination, presentation))
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_channel::activity_renderer::{
        ChannelActivityRenderer, attach_channel_activity_presentation,
    };
    use adam_channel::adapter::AdapterBehavior;
    use adam_definitions::BoxFuture;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct BareBehavior;
    impl AdapterBehavior for BareBehavior {}

    struct FailOnceRenderer {
        id: String,
        calls: Arc<AtomicUsize>,
    }
    impl ChannelActivityRenderer for FailOnceRenderer {
        fn id(&self) -> &str {
            &self.id
        }
        fn render(
            &self,
            input: ActivityRenderInput,
        ) -> BoxFuture<'_, Result<JsonValue, adam_channel::BoxError>> {
            let calls = self.calls.clone();
            Box::pin(async move {
                let attempt = calls.fetch_add(1, Ordering::SeqCst);
                if attempt == 0 {
                    return Err("transient failure".into());
                }
                Ok(serde_json::json!({ "revision": input.snapshot.revision }))
            })
        }
    }

    struct RecordingRenderer {
        id: String,
        disposed: Arc<AtomicUsize>,
    }
    impl ChannelActivityRenderer for RecordingRenderer {
        fn id(&self) -> &str {
            &self.id
        }
        fn render(
            &self,
            input: ActivityRenderInput,
        ) -> BoxFuture<'_, Result<JsonValue, adam_channel::BoxError>> {
            Box::pin(async move { Ok(serde_json::json!({ "revision": input.snapshot.revision })) })
        }
        fn dispose(
            &self,
            _input: ActivityDisposeInput,
        ) -> BoxFuture<'_, Result<(), adam_channel::BoxError>> {
            let disposed = self.disposed.clone();
            Box::pin(async move {
                disposed.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
        }
    }

    fn adapter_with(presentation: ChannelActivityPresentation) -> ChannelAdapter {
        let mut adapter = ChannelAdapter {
            kind: "slack".into(),
            state: None,
            behavior: Arc::new(BareBehavior),
            upload_policy: None,
            activity_presentation: None,
        };
        attach_channel_activity_presentation(&mut adapter, presentation);
        adapter
    }

    #[tokio::test]
    async fn retries_a_failed_renderer_once_before_giving_up() {
        let calls = Arc::new(AtomicUsize::new(0));
        let presentation = ChannelActivityPresentation {
            destination: Arc::new(|_state| JsonObject::new()),
            renderers: vec![Arc::new(FailOnceRenderer {
                id: "slack".into(),
                calls: calls.clone(),
            })],
        };
        let mut ctx = ContextContainer::new();
        ctx.set(&CHANNEL_KEY, adapter_with(presentation));

        let states = render_from_context(&ctx, JsonObject::new(), &ActivitySnapshotV1::default())
            .await
            .expect("render succeeds after one retry");

        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            states.get("slack"),
            Some(&serde_json::json!({ "revision": 0 }))
        );
    }

    #[tokio::test]
    async fn disposes_every_renderer_with_its_recorded_state() {
        let disposed = Arc::new(AtomicUsize::new(0));
        let presentation = ChannelActivityPresentation {
            destination: Arc::new(|_state| JsonObject::new()),
            renderers: vec![Arc::new(RecordingRenderer {
                id: "slack".into(),
                disposed: disposed.clone(),
            })],
        };
        let mut ctx = ContextContainer::new();
        ctx.set(&CHANNEL_KEY, adapter_with(presentation));
        let mut renderer_states = JsonObject::new();
        renderer_states.insert("slack".into(), serde_json::json!({ "ts": "1" }));

        dispose_from_context(&ctx, renderer_states)
            .await
            .expect("dispose succeeds");

        assert_eq!(disposed.load(Ordering::SeqCst), 1);
    }

    struct AlwaysFailsRenderer {
        id: String,
        calls: Arc<AtomicUsize>,
    }
    impl ChannelActivityRenderer for AlwaysFailsRenderer {
        fn id(&self) -> &str {
            &self.id
        }
        fn render(
            &self,
            _input: ActivityRenderInput,
        ) -> BoxFuture<'_, Result<JsonValue, adam_channel::BoxError>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move { Err("provider unavailable".into()) })
        }
    }

    struct SucceedsRenderer {
        id: String,
    }
    impl ChannelActivityRenderer for SucceedsRenderer {
        fn id(&self) -> &str {
            &self.id
        }
        fn render(
            &self,
            _input: ActivityRenderInput,
        ) -> BoxFuture<'_, Result<JsonValue, adam_channel::BoxError>> {
            Box::pin(async move { Ok(serde_json::json!({ "status": "Working..." })) })
        }
    }

    /// eve: "isolates renderer state and continues after a renderer failure".
    #[tokio::test]
    async fn isolates_renderer_state_and_continues_after_a_renderer_failure() {
        let failed_calls = Arc::new(AtomicUsize::new(0));
        let presentation = ChannelActivityPresentation {
            destination: Arc::new(|_state| JsonObject::new()),
            renderers: vec![
                Arc::new(AlwaysFailsRenderer {
                    id: "failed".into(),
                    calls: failed_calls.clone(),
                }),
                Arc::new(SucceedsRenderer {
                    id: "status".into(),
                }),
            ],
        };
        let mut ctx = ContextContainer::new();
        ctx.set(&CHANNEL_KEY, adapter_with(presentation));
        let mut renderer_states = JsonObject::new();
        renderer_states.insert("failed".into(), serde_json::json!({ "attempt": 1 }));
        renderer_states.insert(
            "status".into(),
            serde_json::json!({ "status": "Thinking..." }),
        );

        let states = render_from_context(&ctx, renderer_states, &ActivitySnapshotV1::default())
            .await
            .expect("a failing renderer never fails the whole render");

        assert_eq!(failed_calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            states.get("failed"),
            Some(&serde_json::json!({ "attempt": 1 }))
        );
        assert_eq!(
            states.get("status"),
            Some(&serde_json::json!({ "status": "Working..." }))
        );
    }

    #[tokio::test]
    async fn a_channel_with_no_activity_presentation_fails_to_resolve() {
        let mut ctx = ContextContainer::new();
        ctx.set(
            &CHANNEL_KEY,
            ChannelAdapter {
                kind: "slack".into(),
                state: None,
                behavior: Arc::new(BareBehavior),
                upload_policy: None,
                activity_presentation: None,
            },
        );
        let error = render_from_context(&ctx, JsonObject::new(), &ActivitySnapshotV1::default())
            .await
            .unwrap_err();
        assert!(error.to_string().contains("no activity presentation"));
    }
}
