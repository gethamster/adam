//! In-process [`StateAdapter`] (`@chat-adapter/state-memory`'s `createMemoryState`). Fine for
//! local development and tests; a real deployment needs a durable backend so subscriptions and
//! inbound dedupe survive restarts (eve's own guidance, `docs/channels/chat-sdk.mdx`).

use std::collections::{HashMap, HashSet, VecDeque};

use async_trait::async_trait;
use parking_lot::Mutex;
use serde_json::Value as JsonValue;

use crate::BoxError;
use crate::state::{Lock, StateAdapter};

#[derive(Default)]
struct Store {
    values: HashMap<String, JsonValue>,
    lists: HashMap<String, Vec<JsonValue>>,
    subscriptions: HashSet<String>,
    locks: HashMap<String, String>,
    queues: HashMap<String, VecDeque<JsonValue>>,
}

/// `createMemoryState()`.
#[derive(Default)]
pub struct MemoryState {
    store: Mutex<Store>,
}

impl MemoryState {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl StateAdapter for MemoryState {
    async fn get(&self, key: &str) -> Result<Option<JsonValue>, BoxError> {
        Ok(self.store.lock().values.get(key).cloned())
    }

    async fn set(&self, key: &str, value: JsonValue) -> Result<(), BoxError> {
        self.store.lock().values.insert(key.to_string(), value);
        Ok(())
    }

    async fn set_if_not_exists(&self, key: &str, value: JsonValue) -> Result<bool, BoxError> {
        let mut store = self.store.lock();
        if store.values.contains_key(key) {
            return Ok(false);
        }
        store.values.insert(key.to_string(), value);
        Ok(true)
    }

    async fn delete(&self, key: &str) -> Result<(), BoxError> {
        self.store.lock().values.remove(key);
        Ok(())
    }

    async fn append_to_list(&self, key: &str, value: JsonValue) -> Result<(), BoxError> {
        self.store
            .lock()
            .lists
            .entry(key.to_string())
            .or_default()
            .push(value);
        Ok(())
    }

    async fn get_list(&self, key: &str) -> Result<Vec<JsonValue>, BoxError> {
        Ok(self
            .store
            .lock()
            .lists
            .get(key)
            .cloned()
            .unwrap_or_default())
    }

    async fn subscribe(&self, thread_id: &str) -> Result<(), BoxError> {
        self.store
            .lock()
            .subscriptions
            .insert(thread_id.to_string());
        Ok(())
    }

    async fn unsubscribe(&self, thread_id: &str) -> Result<(), BoxError> {
        self.store.lock().subscriptions.remove(thread_id);
        Ok(())
    }

    async fn is_subscribed(&self, thread_id: &str) -> Result<bool, BoxError> {
        Ok(self.store.lock().subscriptions.contains(thread_id))
    }

    async fn acquire_lock(&self, thread_id: &str) -> Result<Lock, BoxError> {
        let token = format!("lock-{thread_id}");
        self.store
            .lock()
            .locks
            .insert(thread_id.to_string(), token.clone());
        Ok(Lock {
            thread_id: thread_id.to_string(),
            token,
            expires_at: 0,
        })
    }

    async fn extend_lock(&self, lock: &Lock) -> Result<bool, BoxError> {
        let store = self.store.lock();
        Ok(store.locks.get(&lock.thread_id) == Some(&lock.token))
    }

    async fn release_lock(&self, lock: &Lock) -> Result<(), BoxError> {
        let mut store = self.store.lock();
        if store.locks.get(&lock.thread_id) == Some(&lock.token) {
            store.locks.remove(&lock.thread_id);
        }
        Ok(())
    }

    async fn force_release_lock(&self, thread_id: &str) -> Result<(), BoxError> {
        self.store.lock().locks.remove(thread_id);
        Ok(())
    }

    async fn enqueue(&self, key: &str, value: JsonValue) -> Result<u64, BoxError> {
        let mut store = self.store.lock();
        let queue = store.queues.entry(key.to_string()).or_default();
        queue.push_back(value);
        Ok(queue.len() as u64)
    }

    async fn dequeue(&self, key: &str) -> Result<Option<JsonValue>, BoxError> {
        Ok(self
            .store
            .lock()
            .queues
            .get_mut(key)
            .and_then(VecDeque::pop_front))
    }

    async fn queue_depth(&self, key: &str) -> Result<u64, BoxError> {
        Ok(self
            .store
            .lock()
            .queues
            .get(key)
            .map(VecDeque::len)
            .unwrap_or(0) as u64)
    }
}

/// `createMemoryState()`.
pub fn create_memory_state() -> MemoryState {
    MemoryState::new()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn tracks_subscriptions_locks_and_queues_independently() {
        let state = MemoryState::new();
        assert!(!state.is_subscribed("t1").await.unwrap());
        state.subscribe("t1").await.unwrap();
        assert!(state.is_subscribed("t1").await.unwrap());
        state.unsubscribe("t1").await.unwrap();
        assert!(!state.is_subscribed("t1").await.unwrap());

        assert!(
            state
                .set_if_not_exists("k", serde_json::json!(1))
                .await
                .unwrap()
        );
        assert!(
            !state
                .set_if_not_exists("k", serde_json::json!(2))
                .await
                .unwrap()
        );
        assert_eq!(state.get("k").await.unwrap(), Some(serde_json::json!(1)));

        let lock = state.acquire_lock("t1").await.unwrap();
        assert!(state.extend_lock(&lock).await.unwrap());
        state.release_lock(&lock).await.unwrap();
        assert!(!state.extend_lock(&lock).await.unwrap());

        assert_eq!(state.enqueue("q", serde_json::json!("a")).await.unwrap(), 1);
        assert_eq!(state.queue_depth("q").await.unwrap(), 1);
        assert_eq!(
            state.dequeue("q").await.unwrap(),
            Some(serde_json::json!("a"))
        );
        assert_eq!(state.dequeue("q").await.unwrap(), None);
    }
}
