//! The canonical `http` adapter (`channel/http.ts`).
//!
//! The value is locked at `"http"` because it is persisted into durable workflow state under
//! `serializedContext["eve.channel"].kind`. It labels the adapter's transport class, not the
//! channel's name, and is the rehydration target for every behaviorless authored channel.

pub use adam_definitions::channel::HTTP_ADAPTER_KIND;

use crate::adapter::ChannelAdapter;

/// Framework adapter installed for the canonical session channel and for every behaviorless
/// user-authored channel. Carries no behavior.
pub fn http_adapter() -> ChannelAdapter {
    ChannelAdapter::bare(HTTP_ADAPTER_KIND)
}
