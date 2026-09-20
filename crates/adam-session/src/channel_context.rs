//! Writing the active channel adapter back onto the durable context
//! (`execution/channel-context.ts`).

use adam_channel::adapter::ChannelAdapter;
use adam_context::ContextContainer;
use adam_runtime::runtime_context_keys::CHANNEL_KEY;

/// Stamps the adapter (with its current state) onto the context.
pub fn set_channel_context(ctx: &mut ContextContainer, adapter: ChannelAdapter) {
    ctx.set(&CHANNEL_KEY, adapter);
}

/// Stamps the adapter with a fresh state snapshot taken from its live adapter context.
pub fn set_channel_context_state(
    ctx: &mut ContextContainer,
    adapter: &ChannelAdapter,
    state: adam_protocol::JsonObject,
) {
    set_channel_context(ctx, adapter.with_state(state));
}
