//! Restore current messages from authorized delivery state, without ambient adapter lookup.
use crate::{BoxError, ChatSdkChannelContext};
use adam_chat_adapter::{MessageHandle, SerializedThread, Thread};
use serde_json::Value;
use std::sync::Arc;

fn serialized(value: Option<&Value>) -> Result<Option<SerializedThread>, BoxError> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(value) => Ok(Some(serde_json::from_value(value.clone())?)),
    }
}

impl ChatSdkChannelContext {
    fn validate_message_thread(
        &self,
        candidate: &SerializedThread,
        baseline: Option<&SerializedThread>,
    ) -> Result<Thread, BoxError> {
        let restored = self.bot.restore_thread(candidate)?;
        let current = baseline
            .map(|thread| self.bot.restore_thread(thread))
            .transpose()?;
        for expected in self.thread.iter().chain(current.iter()) {
            if expected.id != restored.id
                || !Arc::ptr_eq(&expected.adapter, &restored.adapter)
                || expected.channel_id != restored.channel_id
                || expected.is_dm != restored.is_dm
                || expected.channel_visibility != restored.channel_visibility
            {
                return Err("Delivered Chat thread differs from its receiving context".into());
            }
        }
        // Validate current-message and reply identities before publishing the snapshot.
        restored.current_message_handle()?;
        Ok(restored)
    }

    /// Reads the latest authorized message, including in a cached per-step context. The
    /// receiving Chat supplies the adapter; serialized data supplies no ownership or authority.
    pub fn current_message_handle(&self) -> Result<Option<MessageHandle>, BoxError> {
        let snapshot = serialized(self.state.lock().get("thread"))?;
        snapshot
            .as_ref()
            .map(|thread| {
                self.validate_message_thread(thread, None)?
                    .current_message_handle()
            })
            .transpose()
            .map(Option::flatten)
    }

    pub(crate) fn apply_message_delivery(
        &self,
        payload: &adam_protocol::DeliverPayload,
    ) -> Result<(), BoxError> {
        let Some(thread) = payload.state.as_ref().and_then(|state| state.get("thread")) else {
            return Ok(());
        };
        let candidate: SerializedThread = serde_json::from_value(thread.clone())?;
        // No awaits under this lock: validation and publication share one snapshot. Caller
        // patches cannot overwrite anchor/edit/auth/stream bookkeeping owned by this channel.
        let mut state = self.state.lock();
        let baseline = serialized(state.get("thread"))?;
        self.validate_message_thread(&candidate, baseline.as_ref())?;
        state.insert("thread".into(), serde_json::to_value(candidate)?);
        Ok(())
    }
}
