//! Explicit native receiving-runtime binding; no process singleton or serialized authority.
use crate::{
    BoxError, Chat, ChatAdapter, SERIALIZED_THREAD_TYPE, SerializedThread, StateAdapter,
    TextStreamOptions, Thread,
};
use std::sync::Arc;

#[derive(Clone)]
pub(crate) struct ThreadOwner {
    adapter: Arc<dyn ChatAdapter>,
    state: Arc<dyn StateAdapter>,
    options: TextStreamOptions,
}

impl Chat {
    /// Restore with this receiving bot's registered adapter, state and streaming defaults.
    pub fn restore_thread(&self, serialized: &SerializedThread) -> Result<Thread, BoxError> {
        let adapter = self
            .try_get_adapter(&serialized.adapter_name)
            .ok_or("Thread adapter is not registered with this Chat")?;
        self.restore_thread_with_adapter(adapter, serialized)
    }

    /// Explicit adapters must be this exact registered instance, under any registration key.
    pub fn restore_thread_with_adapter(
        &self,
        adapter: Arc<dyn ChatAdapter>,
        serialized: &SerializedThread,
    ) -> Result<Thread, BoxError> {
        if serialized.type_marker != SERIALIZED_THREAD_TYPE {
            return Err("Invalid serialized Chat thread type".into());
        }
        if !self
            .inner
            .config
            .adapters
            .values()
            .any(|registered| Arc::ptr_eq(registered, &adapter))
        {
            return Err("Thread adapter does not belong to this Chat".into());
        }
        let owner = ThreadOwner {
            adapter: adapter.clone(),
            state: self.get_state(),
            options: self.inner.streaming_options.clone(),
        };
        Ok(Thread {
            owner: Some(owner),
            ..Thread::from_serialized(adapter, serialized)
        })
    }
}

impl Thread {
    fn checked_owner(&self) -> Result<&ThreadOwner, BoxError> {
        let owner = self
            .owner
            .as_ref()
            .ok_or("Thread has no owning Chat state binding")?;
        if !Arc::ptr_eq(&owner.adapter, &self.adapter) {
            return Err("Thread adapter differs from its owning Chat binding".into());
        }
        Ok(owner)
    }

    pub async fn state(&self) -> Result<Option<serde_json::Value>, BoxError> {
        self.checked_owner()?
            .state
            .get(&format!("thread-state:{}", self.id))
            .await
    }
    pub async fn set_state(&self, value: serde_json::Value) -> Result<(), BoxError> {
        self.checked_owner()?
            .state
            .set(&format!("thread-state:{}", self.id), value)
            .await
    }
    /// Subscribe using the captured owner, without an ambient or caller-selected state store.
    pub async fn subscribe_owned(&self) -> Result<(), BoxError> {
        self.checked_owner()?.state.subscribe(&self.id).await
    }
    /// Explicit per-thread overrides. Runtime bindings and options stay out of `to_json()`.
    pub fn with_streaming_options(&self, options: TextStreamOptions) -> Self {
        Self {
            streaming_overrides: options,
            ..self.clone()
        }
    }
    pub(crate) fn resolve_stream_options(
        &self,
        call: TextStreamOptions,
    ) -> Result<crate::ResolvedTextStreamOptions, BoxError> {
        let defaults = self
            .owner
            .as_ref()
            .map(|_| self.checked_owner())
            .transpose()?
            .map(|owner| &owner.options);
        Ok(crate::ResolvedTextStreamOptions {
            update_interval_ms: call
                .update_interval_ms
                .or(self.streaming_overrides.update_interval_ms)
                .or(defaults.and_then(|options| options.update_interval_ms))
                .unwrap_or(500),
            // Upstream explicit thread/owner placeholder overrides a caller placeholder;
            // caller options supply it only when neither receiving scope configured one.
            fallback_placeholder: self
                .streaming_overrides
                .fallback_placeholder
                .clone()
                .or_else(|| defaults.and_then(|options| options.fallback_placeholder.clone()))
                .or(call.fallback_placeholder),
        })
    }
}
