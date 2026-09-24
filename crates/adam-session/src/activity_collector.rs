//! The root-session activity collector (`execution/activity-collector.ts`).
//!
//! A root session whose channel renders activity gets a collector run: a long-lived hook the
//! session and its descendants post activity to, so a channel can render progress without
//! reading the event stream. The collector reduces every batch into one [`ActivitySnapshotV1`]
//! (`crate::session_activity::reduce_activity_batch`), buffers further batches for up to
//! [`RENDER_DEBOUNCE_MS`] once a presentation-affecting change lands, then renders through the
//! channel's presentation (`crate::session_activity_renderer_step`) before waiting for the next
//! batch. The collector holds the activity until its retention expires, at which point it
//! disposes the presentation's transient state and ends.
//!
//! Unlike eve, `renderSessionActivityStep`/`disposeSessionActivityStep` run here as ordinary
//! async calls rather than journaled `ctx.step`s: a process restart mid-render could re-run one
//! render attempt against a channel provider. Revisit if that proves to matter in practice.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use adam_protocol::activity::{ActivityBatchV1, ActivitySnapshotV1};
use adam_protocol::{JsonObject, JsonValue};
use adam_workflow::{HookOptions, WorkflowCtx, WorkflowError};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::error::SessionResult;
use crate::session_activity::{create_activity_snapshot, reduce_activity_batch};

/// eve's `RENDER_DEBOUNCE_MS`.
pub const RENDER_DEBOUNCE_MS: i64 = 350;

/// The collector's durable input.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActivityCollectorInput {
    pub expires_at: DateTime<Utc>,
    pub serialized_context: JsonObject,
    /// The opaque token the activity route addresses this collector by.
    pub token: String,
}

type RenderFuture = Pin<Box<dyn Future<Output = SessionResult<JsonObject>> + Send>>;
type DisposeFuture = Pin<Box<dyn Future<Output = SessionResult<()>> + Send>>;

/// The collector's render/dispose seam: production defaults to the real, bundle-backed steps in
/// [`crate::session_activity_renderer_step`]; tests substitute a fake to drive the collector's
/// hook/debounce/expiry timing without a compiled bundle (eve's tests `vi.mock` the same two
/// functions for the same reason).
#[derive(Clone)]
pub struct ActivityCollectorSteps {
    render: Arc<dyn Fn(JsonObject, JsonObject, ActivitySnapshotV1) -> RenderFuture + Send + Sync>,
    dispose: Arc<dyn Fn(JsonObject, JsonObject) -> DisposeFuture + Send + Sync>,
}

impl Default for ActivityCollectorSteps {
    fn default() -> Self {
        Self {
            render: Arc::new(|renderer_states, serialized_context, snapshot| {
                Box::pin(
                    crate::session_activity_renderer_step::render_session_activity_step(
                        renderer_states,
                        serialized_context,
                        snapshot,
                    ),
                )
            }),
            dispose: Arc::new(|renderer_states, serialized_context| {
                Box::pin(
                    crate::session_activity_renderer_step::dispose_session_activity_step(
                        renderer_states,
                        serialized_context,
                    ),
                )
            }),
        }
    }
}

impl ActivityCollectorSteps {
    /// A seam whose render/dispose are the given fakes, for tests.
    pub fn fake(
        render: impl Fn(JsonObject, JsonObject, ActivitySnapshotV1) -> RenderFuture
        + Send
        + Sync
        + 'static,
        dispose: impl Fn(JsonObject, JsonObject) -> DisposeFuture + Send + Sync + 'static,
    ) -> Self {
        Self {
            render: Arc::new(render),
            dispose: Arc::new(dispose),
        }
    }
}

/// Collects activity until the session's retention expires.
pub async fn activity_collector_workflow(
    ctx: WorkflowCtx,
    input: JsonValue,
) -> Result<JsonValue, WorkflowError> {
    run_activity_collector(ctx, input, ActivityCollectorSteps::default()).await
}

enum CollectorStop {
    /// The retention window elapsed: eve's `next.kind === "expired"` outer break and inner
    /// `return`, both of which end the run cleanly.
    Expired,
    Failed(WorkflowError),
}

/// [`activity_collector_workflow`] with an injectable render/dispose seam.
pub async fn run_activity_collector(
    ctx: WorkflowCtx,
    input: JsonValue,
    steps: ActivityCollectorSteps,
) -> Result<JsonValue, WorkflowError> {
    let input: ActivityCollectorInput = serde_json::from_value(input).map_err(|error| {
        WorkflowError::failed(format!("invalid activity collector input: {error}"))
    })?;
    let hook = ctx.create_hook(HookOptions {
        token: Some(activity_collector_hook_token(&input.token)),
        is_system: true,
        ..Default::default()
    });

    // eve's `claimHookOwnership`: a token another live run already owns ends this run quietly.
    match hook.get_conflict().await {
        Ok(None) => {}
        Ok(Some(_conflicting_run_id)) => {
            hook.dispose();
            return Ok(JsonValue::Null);
        }
        Err(error) => {
            hook.dispose();
            return Err(error);
        }
    }

    let mut snapshot = create_activity_snapshot();
    let mut renderer_states = JsonObject::new();
    let deadline = ctx.sleep_until(input.expires_at);
    tokio::pin!(deadline);

    let stop = 'outer: loop {
        let read = hook.next();
        tokio::select! {
            biased;
            outcome = &mut deadline => {
                break 'outer match outcome {
                    Ok(()) => CollectorStop::Expired,
                    Err(error) => CollectorStop::Failed(error),
                };
            }
            payload = read => {
                match payload {
                    Ok(payload) => {
                        let Ok(batch) = serde_json::from_value::<ActivityBatchV1>(payload) else {
                            continue;
                        };
                        let previous_revision = snapshot.revision;
                        snapshot = reduce_activity_batch(&snapshot, &batch);
                        if snapshot.revision == previous_revision {
                            continue;
                        }
                    }
                    Err(error) => break 'outer CollectorStop::Failed(error),
                }
            }
        }

        // Buffer further batches for up to RENDER_DEBOUNCE_MS before rendering.
        let debounce = ctx.sleep(chrono::Duration::milliseconds(RENDER_DEBOUNCE_MS));
        tokio::pin!(debounce);
        loop {
            let read = hook.next();
            tokio::select! {
                biased;
                outcome = &mut deadline => {
                    break 'outer match outcome {
                        Ok(()) => CollectorStop::Expired,
                        Err(error) => CollectorStop::Failed(error),
                    };
                }
                _ = &mut debounce => break,
                payload = read => {
                    match payload {
                        Ok(payload) => {
                            if let Ok(batch) = serde_json::from_value::<ActivityBatchV1>(payload) {
                                snapshot = reduce_activity_batch(&snapshot, &batch);
                            }
                        }
                        Err(error) => break 'outer CollectorStop::Failed(error),
                    }
                }
            }
        }

        match (steps.render)(
            renderer_states.clone(),
            input.serialized_context.clone(),
            snapshot.clone(),
        )
        .await
        {
            Ok(next_states) => renderer_states = next_states,
            Err(error) => {
                break 'outer CollectorStop::Failed(WorkflowError::failed(error.to_string()));
            }
        }
    };

    // Best-effort cleanup, as in eve's `finally`: a disposal failure never replaces the run's own
    // outcome.
    let _ = (steps.dispose)(renderer_states, input.serialized_context.clone()).await;

    match stop {
        CollectorStop::Expired => Ok(JsonValue::Null),
        CollectorStop::Failed(error) => Err(error),
    }
}

/// Applies one activity batch, reporting whether the presented entities changed
/// (`reduceCollectorActivity`).
pub struct ReducedCollectorActivity {
    pub presentation_changed: bool,
    pub snapshot: ActivitySnapshotV1,
}

/// `reduceCollectorActivity`: wraps [`reduce_activity_batch`], reporting whether the revision
/// advanced (a presentation-affecting change) rather than only bookkeeping.
pub fn reduce_collector_activity(
    snapshot: &ActivitySnapshotV1,
    batch: &ActivityBatchV1,
) -> ReducedCollectorActivity {
    let previous_revision = snapshot.revision;
    let next = reduce_activity_batch(snapshot, batch);
    ReducedCollectorActivity {
        presentation_changed: next.revision != previous_revision,
        snapshot: next,
    }
}

/// The hook token one collector answers to.
pub fn activity_collector_hook_token(token: &str) -> String {
    format!("eve:activity:v1:{token}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn derives_the_collector_hook_token() {
        assert_eq!(activity_collector_hook_token("abc"), "eve:activity:v1:abc");
    }

    /// eve: "marks only presentation revision advances as changed".
    #[test]
    fn marks_only_presentation_revision_advances_as_changed() {
        let work = serde_json::json!({
            "id": "root:work",
            "kind": "root-turn",
            "rootSessionId": "session",
            "rootTurnId": "turn",
        });
        let visible = reduce_collector_activity(
            &create_activity_snapshot(),
            &serde_json::from_value(serde_json::json!({
                "events": [{ "eventId": "start", "kind": "work.started", "startedAt": "1", "work": work }],
                "version": 1,
            }))
            .unwrap(),
        );
        assert!(visible.presentation_changed);

        let bookkeeping = reduce_collector_activity(
            &visible.snapshot,
            &serde_json::from_value(serde_json::json!({
                "events": [{
                    "blockerId": "missing",
                    "eventId": "settled-before-start",
                    "kind": "blocker.settled",
                    "outcome": "completed",
                    "settledAt": "2",
                }],
                "version": 1,
            }))
            .unwrap(),
        );
        assert!(!bookkeeping.presentation_changed);
        assert_eq!(bookkeeping.snapshot.revision, visible.snapshot.revision);

        let settled = reduce_collector_activity(
            &bookkeeping.snapshot,
            &serde_json::from_value(serde_json::json!({
                "events": [{
                    "eventId": "work-settled",
                    "kind": "work.settled",
                    "outcome": "completed",
                    "settledAt": "3",
                    "workId": "root:work",
                }],
                "version": 1,
            }))
            .unwrap(),
        );
        assert!(settled.presentation_changed);
    }
}
