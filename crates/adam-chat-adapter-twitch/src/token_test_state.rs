//! A test backend with real atomic storage and deterministic capability/write failures.
use adam_chat_adapter::{BoxError, Lock, MemoryState, StateAdapter};
use async_trait::async_trait;
use serde_json::Value as JsonValue;
use std::sync::atomic::{AtomicBool, Ordering};
pub(super) struct TestState {
    pub inner: MemoryState,
    pub cas_enabled: bool,
    pub fail_next_write: AtomicBool,
}
impl TestState {
    pub fn new(cas_enabled: bool) -> Self {
        Self {
            inner: MemoryState::new(),
            cas_enabled,
            fail_next_write: AtomicBool::new(false),
        }
    }
}
#[async_trait]
impl StateAdapter for TestState {
    async fn get(&self, key: &str) -> Result<Option<JsonValue>, BoxError> {
        self.inner.get(key).await
    }
    async fn set(&self, key: &str, value: JsonValue) -> Result<(), BoxError> {
        if self.fail_next_write.swap(false, Ordering::SeqCst) {
            return Err("test state write unavailable".into());
        }
        self.inner.set(key, value).await
    }
    async fn set_if_not_exists(&self, key: &str, value: JsonValue) -> Result<bool, BoxError> {
        self.inner.set_if_not_exists(key, value).await
    }
    async fn delete(&self, key: &str) -> Result<(), BoxError> {
        self.inner.delete(key).await
    }
    async fn append_to_list(&self, key: &str, value: JsonValue) -> Result<(), BoxError> {
        self.inner.append_to_list(key, value).await
    }
    async fn get_list(&self, key: &str) -> Result<Vec<JsonValue>, BoxError> {
        self.inner.get_list(key).await
    }
    async fn subscribe(&self, thread_id: &str) -> Result<(), BoxError> {
        self.inner.subscribe(thread_id).await
    }
    async fn unsubscribe(&self, thread_id: &str) -> Result<(), BoxError> {
        self.inner.unsubscribe(thread_id).await
    }
    async fn is_subscribed(&self, thread_id: &str) -> Result<bool, BoxError> {
        self.inner.is_subscribed(thread_id).await
    }
    async fn acquire_lock(&self, thread_id: &str) -> Result<Lock, BoxError> {
        self.inner.acquire_lock(thread_id).await
    }
    async fn extend_lock(&self, lock: &Lock) -> Result<bool, BoxError> {
        self.inner.extend_lock(lock).await
    }
    async fn release_lock(&self, lock: &Lock) -> Result<(), BoxError> {
        self.inner.release_lock(lock).await
    }
    async fn force_release_lock(&self, thread_id: &str) -> Result<(), BoxError> {
        self.inner.force_release_lock(thread_id).await
    }
    async fn enqueue(&self, key: &str, value: JsonValue) -> Result<u64, BoxError> {
        self.inner.enqueue(key, value).await
    }
    async fn dequeue(&self, key: &str) -> Result<Option<JsonValue>, BoxError> {
        self.inner.dequeue(key).await
    }
    async fn queue_depth(&self, key: &str) -> Result<u64, BoxError> {
        self.inner.queue_depth(key).await
    }
    async fn compare_exchange(
        &self,
        key: &str,
        expected: &JsonValue,
        replacement: Option<JsonValue>,
    ) -> Result<bool, BoxError> {
        if !self.cas_enabled {
            return Err("test atomic capability unavailable".into());
        }
        self.inner
            .compare_exchange(key, expected, replacement)
            .await
    }
}
