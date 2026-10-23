use crate::*;
use std::{collections::BTreeMap, sync::Arc};

struct SubscriptionSpy {
    inner: MemoryState,
    reads: std::sync::atomic::AtomicUsize,
}
#[async_trait::async_trait]
impl StateAdapter for SubscriptionSpy {
    async fn get(&self, key: &str) -> Result<Option<serde_json::Value>, BoxError> {
        self.inner.get(key).await
    }
    async fn set(&self, key: &str, value: serde_json::Value) -> Result<(), BoxError> {
        self.inner.set(key, value).await
    }
    async fn set_if_not_exists(
        &self,
        key: &str,
        value: serde_json::Value,
    ) -> Result<bool, BoxError> {
        self.inner.set_if_not_exists(key, value).await
    }
    async fn delete(&self, key: &str) -> Result<(), BoxError> {
        self.inner.delete(key).await
    }
    async fn append_to_list(&self, key: &str, value: serde_json::Value) -> Result<(), BoxError> {
        self.inner.append_to_list(key, value).await
    }
    async fn get_list(&self, key: &str) -> Result<Vec<serde_json::Value>, BoxError> {
        self.inner.get_list(key).await
    }
    async fn subscribe(&self, id: &str) -> Result<(), BoxError> {
        self.inner.subscribe(id).await
    }
    async fn unsubscribe(&self, id: &str) -> Result<(), BoxError> {
        self.inner.unsubscribe(id).await
    }
    async fn is_subscribed(&self, id: &str) -> Result<bool, BoxError> {
        self.reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.is_subscribed(id).await
    }
    async fn acquire_lock(&self, id: &str) -> Result<Lock, BoxError> {
        self.inner.acquire_lock(id).await
    }
    async fn extend_lock(&self, lock: &Lock) -> Result<bool, BoxError> {
        self.inner.extend_lock(lock).await
    }
    async fn release_lock(&self, lock: &Lock) -> Result<(), BoxError> {
        self.inner.release_lock(lock).await
    }
    async fn force_release_lock(&self, id: &str) -> Result<(), BoxError> {
        self.inner.force_release_lock(id).await
    }
    async fn enqueue(&self, key: &str, value: serde_json::Value) -> Result<u64, BoxError> {
        self.inner.enqueue(key, value).await
    }
    async fn dequeue(&self, key: &str) -> Result<Option<serde_json::Value>, BoxError> {
        self.inner.dequeue(key).await
    }
    async fn queue_depth(&self, key: &str) -> Result<u64, BoxError> {
        self.inner.queue_depth(key).await
    }
}

#[tokio::test]
async fn review_receiving_chat_skips_self_before_state_and_every_dispatch_tier_but_accepts_other_bots()
 {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let mut failures = Vec::new();
    let pattern = regex::Regex::new("hello").unwrap();
    for tier in ["dm", "subscribed", "mention", "pattern", "catchall"] {
        let state = Arc::new(SubscriptionSpy {
            inner: MemoryState::new(),
            reads: AtomicUsize::new(0),
        });
        if tier == "subscribed" {
            state.subscribe("thread").await.unwrap();
        }
        let adapter = Arc::new(TestAdapter::new("test").with_dm(tier == "dm"));
        let chat = Chat::new(ChatConfig {
            user_name: "bot".into(),
            adapters: BTreeMap::from([("test".into(), adapter.clone() as Arc<dyn ChatAdapter>)]),
            state: state.clone(),
            concurrency: Concurrency::Sequential,
        });
        let hits = Arc::new(AtomicUsize::new(0));
        let handler = || {
            let hits = hits.clone();
            move |_: Thread, _: Message| {
                let hits = hits.clone();
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                }
            }
        };
        chat.on_direct_message(handler());
        chat.on_subscribed_message(handler());
        chat.on_new_mention(handler());
        chat.on_any_new_message(handler());
        if tier == "pattern" {
            chat.on_new_message(pattern.clone(), handler());
        }
        let message = Message {
            id: "self".into(),
            thread_id: "thread".into(),
            text: "hello".into(),
            is_mention: Some(tier == "mention"),
            author: Author {
                is_me: true,
                is_bot: IsBot::Known(true),
                ..Default::default()
            },
            ..Default::default()
        };
        chat.process_message(
            adapter.clone(),
            "thread",
            message.clone(),
            &WebhookOptions::default(),
        )
        .await
        .unwrap();
        let self_hits = hits.swap(0, Ordering::SeqCst);
        let self_reads = state.reads.swap(0, Ordering::SeqCst);
        if self_hits != 0 || self_reads != 0 {
            failures.push((tier, self_hits, self_reads));
        }
        chat.process_message(
            adapter,
            "thread",
            Message {
                author: Author {
                    is_me: false,
                    ..message.author.clone()
                },
                ..message
            },
            &WebhookOptions::default(),
        )
        .await
        .unwrap();
        assert_eq!(
            hits.load(Ordering::SeqCst),
            if tier == "pattern" { 2 } else { 1 },
            "nonself bot control {tier}"
        );
        assert_eq!(state.reads.load(Ordering::SeqCst), 1);
    }
    assert!(
        failures.is_empty(),
        "self messages entered state/dispatch: {failures:?}"
    );
}

#[tokio::test]
async fn scoped_tool_uses_only_the_configured_registered_adapter_and_thread() {
    let adapter = Arc::new(TestAdapter::new("test"));
    let chat = Chat::new(ChatConfig {
        user_name: "bot".into(),
        adapters: BTreeMap::from([("receiver".into(), adapter.clone() as Arc<dyn ChatAdapter>)]),
        state: Arc::new(MemoryState::new()),
        concurrency: Concurrency::Sequential,
    });
    let tools = ScopedChatTools::new(&chat, "receiver", "owned-thread").unwrap();
    tools
        .post(AdapterPostableMessage::markdown("hello"))
        .await
        .unwrap();
    tools
        .edit("target", AdapterPostableMessage::markdown("edited"))
        .await
        .unwrap();
    assert_eq!(adapter.posted()[0].thread_id, "owned-thread");
    assert_eq!(adapter.edited()[0].thread_id, "owned-thread");
    assert!(tools.fetch_message("target").await.is_err());
    assert!(
        tools
            .fetch_messages(FetchMessagesOptions::default())
            .await
            .is_err()
    );
    assert!(tools.delete("target").await.is_err());
    assert!(tools.add_reaction("target", "👍").await.is_err());
    assert!(tools.remove_reaction("target", "👍").await.is_err());
    assert!(ScopedChatTools::new(&chat, "missing", "owned-thread").is_err());
    assert!(ScopedChatTools::new(&chat, "receiver", "").is_err());
    let weak = chat.downgrade();
    assert!(weak == chat.clone().downgrade());
    let other = Chat::new(ChatConfig {
        user_name: "bot".into(),
        adapters: BTreeMap::new(),
        state: Arc::new(MemoryState::new()),
        concurrency: Concurrency::Sequential,
    });
    assert!(weak != other.downgrade());
    drop(chat);
    assert!(weak.upgrade().is_none());
    assert!(
        tools
            .post(AdapterPostableMessage::markdown("expired"))
            .await
            .unwrap_err()
            .to_string()
            .contains("expired")
    );
}
