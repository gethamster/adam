//! The context handed to adapter hooks (`channel/adapter.ts` `ChannelAdapterContext`,
//! `channel/adapter-context.ts`).

use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::sync::Arc;

use adam_context::SharedContext;
use adam_protocol::JsonObject;
use parking_lot::Mutex;

use crate::adapter::ChannelAdapter;
use crate::session::{SessionHandle, build_session_handle};

/// Mutable adapter state shared by every handler of one step. The runtime snapshots it at the
/// step boundary; handlers read and write it directly.
pub type SharedAdapterState = Arc<Mutex<JsonObject>>;

/// Context available to every adapter handler (`deliver` and event handlers).
#[derive(Clone)]
pub struct AdapterContext {
    /// Native publication source, forwarded as correlation rather than answer authority.
    pub input_source: Option<String>,
    /// Mutable adapter state, auto-serialized at step boundaries.
    pub state: SharedAdapterState,
    /// Read/write access to durable context keys.
    pub ctx: SharedContext,
    /// Live handle to the current session.
    pub session: SessionHandle,
    /// Per-step channel-owned context values built by `define_channel`'s `context()` factory.
    extensions: Arc<Mutex<HashMap<TypeId, Arc<dyn Any + Send + Sync>>>>,
}

impl std::fmt::Debug for AdapterContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AdapterContext")
            .field("state", &*self.state.lock())
            .finish_non_exhaustive()
    }
}

impl AdapterContext {
    pub fn new(state: JsonObject, ctx: SharedContext) -> Self {
        let session = build_session_handle(ctx.clone());
        Self {
            input_source: None,
            state: Arc::new(Mutex::new(state)),
            ctx,
            session,
            extensions: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Snapshot of the current state.
    pub fn state_snapshot(&self) -> JsonObject {
        self.state.lock().clone()
    }

    /// Shallow-merges an adapter-state patch onto the live state: `{ ...state, ...patch }`.
    ///
    /// A convenience for a channel's `deliver` hook that wants the same semantics
    /// [`crate::adapter::ChannelAdapter::merge_state`] applies when a patch creates a new
    /// session. The runtime never calls it on its own: `DeliverPayload.state` reaching an
    /// already-running session is consumed only by the channel's `deliver` hook, exactly as in
    /// eve, so a hook with its own precedence rules (Teams keeps existing
    /// `pendingApprovalCards` entries over the patch's) sees the live state untouched.
    pub fn merge_state(&self, patch: &JsonObject) {
        let mut state = self.state.lock();
        for (key, value) in patch {
            state.insert(key.clone(), value.clone());
        }
    }

    /// Returns the channel-owned context value of type `C`, building it on first use within
    /// this step.
    pub fn extension<C: Send + Sync + 'static>(
        &self,
        build: impl FnOnce() -> Result<C, crate::BoxError>,
    ) -> Result<Arc<C>, crate::BoxError> {
        let id = TypeId::of::<C>();
        if let Some(existing) = self.extensions.lock().get(&id)
            && let Ok(existing) = existing.clone().downcast::<C>()
        {
            return Ok(existing);
        }
        let built = Arc::new(build()?);
        self.extensions.lock().insert(id, built.clone());
        Ok(built)
    }
}

/// Builds the [`AdapterContext`] the runtime hands to an adapter's `deliver` hook, event
/// handlers, and attachment resolver (`buildAdapterContext`).
///
/// The adapter's state is stored loosely because it round-trips through JSON at step
/// boundaries; the adapter seeds it in whatever shape its handlers expect.
pub fn build_adapter_context(adapter: &ChannelAdapter, ctx: SharedContext) -> AdapterContext {
    AdapterContext::new(adapter.state.clone().unwrap_or_default(), ctx)
}

#[cfg(test)]
mod tests {
    use adam_context::{ContextContainer, share};
    use serde_json::json;

    use super::*;

    fn adapter_context(initial: JsonObject) -> AdapterContext {
        AdapterContext::new(initial, share(ContextContainer::new()))
    }

    #[test]
    fn merge_state_shallow_merges_the_patch_over_the_live_state() {
        let ctx = adapter_context(
            json!({"pendingApprovalCards": {"r1": "old"}, "untouched": true})
                .as_object()
                .unwrap()
                .clone(),
        );
        let patch = json!({"pendingApprovalCards": {"r2": "new"}})
            .as_object()
            .unwrap()
            .clone();
        ctx.merge_state(&patch);
        assert_eq!(
            ctx.state_snapshot(),
            json!({
                // The whole `pendingApprovalCards` value is replaced (top-level shallow merge),
                // not deep-merged key by key.
                "pendingApprovalCards": {"r2": "new"},
                "untouched": true,
            })
            .as_object()
            .unwrap()
            .clone()
        );
    }
}
