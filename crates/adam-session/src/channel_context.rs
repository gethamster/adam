//! Writing the active channel adapter back onto the durable context
//! (`execution/channel-context.ts`).

use adam_channel::adapter::ChannelAdapter;
use adam_channel::instrumentation::{
    ChannelInstrumentationInput, build_channel_instrumentation_projection,
};
use adam_context::keys::{CHANNEL_INSTRUMENTATION_KEY, ChannelInstrumentationProjection};
use adam_context::{ContextContainer, ContextReaderExt};
use adam_runtime::runtime_context_keys::CHANNEL_KEY;

/// Stamps the adapter (with its current state) onto the context, refreshing its observability
/// projection under `eve.channelInstrumentation`.
pub fn set_channel_context(ctx: &mut ContextContainer, adapter: ChannelAdapter) {
    set_named_channel_context(ctx, adapter, None);
}

/// [`set_channel_context`] for a root session started from a registered channel route
/// (`setChannelContext(ctx, adapter, { channelName })`).
///
/// An existing projection keeps its kind, and keeps its metadata when the adapter has no
/// metadata projector of its own (a subagent grafting its parent's channel metadata).
pub fn set_named_channel_context(
    ctx: &mut ContextContainer,
    adapter: ChannelAdapter,
    channel_name: Option<&str>,
) {
    let existing = ctx.get(&CHANNEL_INSTRUMENTATION_KEY).cloned();
    let projection = build_channel_instrumentation_projection(ChannelInstrumentationInput {
        adapter: &adapter,
        channel_name,
        existing_kind: existing.as_ref().map(|existing| existing.kind.as_str()),
    });
    let metadata = match existing {
        Some(existing) if adapter.instrumentation().metadata.is_none() => existing.metadata,
        _ => projection.metadata,
    };
    ctx.set(&CHANNEL_KEY, adapter);
    ctx.set(
        &CHANNEL_INSTRUMENTATION_KEY,
        ChannelInstrumentationProjection {
            metadata,
            ..projection
        },
    );
}

/// Stamps the adapter with a fresh state snapshot taken from its live adapter context.
pub fn set_channel_context_state(
    ctx: &mut ContextContainer,
    adapter: &ChannelAdapter,
    state: adam_protocol::JsonObject,
) {
    set_channel_context(ctx, adapter.with_state(state));
}
