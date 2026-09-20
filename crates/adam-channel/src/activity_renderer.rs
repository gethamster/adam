//! Live activity presentation stamped on adapters (`channel/activity-renderer.ts`).

use std::sync::Arc;

use adam_protocol::activity::ActivitySnapshotV1;
use adam_protocol::{JsonObject, JsonValue};

use crate::BoxError;
use crate::BoxFuture;
use crate::adapter::ChannelAdapter;

/// Input for [`ChannelActivityRenderer::render`].
pub struct ActivityRenderInput {
    pub destination: JsonObject,
    pub snapshot: ActivitySnapshotV1,
    pub state: JsonValue,
}

/// Input for [`ChannelActivityRenderer::dispose`].
pub struct ActivityDisposeInput {
    pub destination: JsonObject,
    pub state: JsonValue,
}

/// One renderer of the live activity artifact (status post, tree, plan, ...).
pub trait ChannelActivityRenderer: Send + Sync {
    fn id(&self) -> &str;
    fn render(&self, input: ActivityRenderInput) -> BoxFuture<'_, Result<JsonValue, BoxError>>;
    fn dispose(&self, _input: ActivityDisposeInput) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
}

/// Where and how a channel renders live activity.
#[derive(Clone)]
pub struct ChannelActivityPresentation {
    /// Derives the render destination (Slack channel + thread, ...) from adapter state.
    pub destination: Arc<dyn Fn(Option<&JsonObject>) -> JsonObject + Send + Sync>,
    pub renderers: Vec<Arc<dyn ChannelActivityRenderer>>,
}

/// Stamps a presentation on an adapter (`attachChannelActivityPresentation`).
pub fn attach_channel_activity_presentation(
    adapter: &mut ChannelAdapter,
    presentation: ChannelActivityPresentation,
) {
    adapter.activity_presentation = Some(Arc::new(presentation));
}

/// Copies the presentation stamp from one adapter to another (`copyChannelActivityPresentation`).
pub fn copy_channel_activity_presentation(source: &ChannelAdapter, target: &mut ChannelAdapter) {
    if let Some(presentation) = &source.activity_presentation {
        target.activity_presentation = Some(presentation.clone());
    }
}

/// Reads the presentation stamp (`getChannelActivityPresentation`).
pub fn get_channel_activity_presentation(
    adapter: &ChannelAdapter,
) -> Option<Arc<ChannelActivityPresentation>> {
    adapter.activity_presentation.clone()
}
