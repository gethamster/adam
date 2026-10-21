//! `StateAdapter`: subscriptions, locks, key/value storage and queues shared across a `Chat`
//! runtime's adapters (`chat`'s `StateAdapter`, used by `@chat-adapter/state-memory` and every
//! provider's dedupe/lock bookkeeping).

use async_trait::async_trait;
use serde_json::Value as JsonValue;

use crate::BoxError;

/// A held lock on a thread, returned by [`StateAdapter::acquire_lock`].
#[derive(Clone, Debug, PartialEq)]
pub struct Lock {
    pub thread_id: String,
    pub token: String,
    /// Unix epoch milliseconds.
    pub expires_at: i64,
}

/// Durable state a `Chat` runtime needs: thread subscriptions, dedupe/lock keys, and a small
/// queue. Implemented for local development by [`crate::memory_state::MemoryState`]; production
/// deployments back this with Redis, Upstash, or similar (eve's own guidance for
/// `@chat-adapter/state-memory`).
#[async_trait]
pub trait StateAdapter: Send + Sync {
    async fn connect(&self) -> Result<(), BoxError> {
        Ok(())
    }
    async fn disconnect(&self) -> Result<(), BoxError> {
        Ok(())
    }

    async fn get(&self, key: &str) -> Result<Option<JsonValue>, BoxError>;
    async fn set(&self, key: &str, value: JsonValue) -> Result<(), BoxError>;
    async fn set_if_not_exists(&self, key: &str, value: JsonValue) -> Result<bool, BoxError>;
    /// Atomically replace or delete an existing value only when its current JSON exactly
    /// matches `expected`. Missing keys never match, including an expected JSON null.
    /// Backends must implement an actual compare-and-swap; callers never emulate it with
    /// separate reads/writes. The default preserves external implementations and fails closed.
    async fn compare_exchange(
        &self,
        _key: &str,
        _expected: &JsonValue,
        _replacement: Option<JsonValue>,
    ) -> Result<bool, BoxError> {
        Err("Chat state adapter does not support atomic record replacement".into())
    }
    async fn delete(&self, key: &str) -> Result<(), BoxError>;

    async fn append_to_list(&self, key: &str, value: JsonValue) -> Result<(), BoxError>;
    async fn get_list(&self, key: &str) -> Result<Vec<JsonValue>, BoxError>;

    async fn subscribe(&self, thread_id: &str) -> Result<(), BoxError>;
    async fn unsubscribe(&self, thread_id: &str) -> Result<(), BoxError>;
    async fn is_subscribed(&self, thread_id: &str) -> Result<bool, BoxError>;

    async fn acquire_lock(&self, thread_id: &str) -> Result<Lock, BoxError>;
    async fn extend_lock(&self, lock: &Lock) -> Result<bool, BoxError>;
    async fn release_lock(&self, lock: &Lock) -> Result<(), BoxError>;
    async fn force_release_lock(&self, thread_id: &str) -> Result<(), BoxError>;

    async fn enqueue(&self, key: &str, value: JsonValue) -> Result<u64, BoxError>;
    async fn dequeue(&self, key: &str) -> Result<Option<JsonValue>, BoxError>;
    async fn queue_depth(&self, key: &str) -> Result<u64, BoxError>;
}
