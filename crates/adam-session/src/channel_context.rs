//! Writing the active channel adapter back onto the durable context
//! (`execution/channel-context.ts`).

use adam_channel::adapter::ChannelAdapter;
use adam_context::{ContextContainer, ContextReaderExt as _};
use adam_runtime::runtime_context_keys::CHANNEL_KEY;

/// Stamps the adapter (with its current state) onto the context.
pub fn set_channel_context(ctx: &mut ContextContainer, adapter: ChannelAdapter) {
    set_channel_context_named(ctx, adapter, None);
}

/// [`set_channel_context`] with the route's channel name (`setChannelContext(ctx, adapter,
/// { channelName })`): stores the adapter and refreshes its `eve.channelInstrumentation`
/// projection, keeping an already-recorded kind and — when the adapter projects no metadata of its
/// own — the already-recorded metadata (a subagent inherits its parent's custom metadata).
pub fn set_channel_context_named(
    ctx: &mut ContextContainer,
    adapter: ChannelAdapter,
    channel_name: Option<&str>,
) {
    let existing = ctx
        .get(&adam_context::keys::CHANNEL_INSTRUMENTATION_KEY)
        .cloned();
    let projection = adam_channel::instrumentation::build_channel_instrumentation_projection(
        adam_channel::instrumentation::ChannelInstrumentationInput {
            adapter: &adapter,
            channel_name,
            existing_kind: existing.as_ref().map(|existing| existing.kind.as_str()),
        },
    );
    let metadata = match &existing {
        Some(existing) if adapter.instrumentation().metadata.is_none() => existing.metadata.clone(),
        _ => projection.metadata.clone(),
    };
    ctx.set(&CHANNEL_KEY, adapter);
    ctx.set(
        &adam_context::keys::CHANNEL_INSTRUMENTATION_KEY,
        adam_context::keys::ChannelInstrumentationProjection {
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
