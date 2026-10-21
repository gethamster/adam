//! Chat #967 bound Message.subject and cache-freshness native adaptation.
use crate::*;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
struct SubjectAdapter {
    inner: TestAdapter,
    title: parking_lot::Mutex<Option<String>>,
    calls: AtomicUsize,
    pending: AtomicBool,
}
#[async_trait::async_trait]
impl ChatAdapter for SubjectAdapter {
    fn name(&self) -> &str {
        "test"
    }
    fn user_name(&self) -> &str {
        "bot"
    }
    async fn handle_webhook(
        &self,
        _: adam_channel::ChannelRequest,
        _: WebhookOptions,
    ) -> ChatResult<adam_channel::ChannelResponse> {
        unreachable!()
    }
    fn parse_message(&self, raw: &serde_json::Value) -> ChatResult<Message> {
        self.inner.parse_message(raw)
    }
    async fn fetch_thread(&self, id: &str) -> ChatResult<ThreadInfo> {
        self.inner.fetch_thread(id).await
    }
    async fn post_message(
        &self,
        id: &str,
        message: AdapterPostableMessage,
    ) -> ChatResult<RawMessage> {
        self.inner.post_message(id, message).await
    }
    async fn fetch_message_subject(&self, message: &Message) -> ChatResult<Option<MessageSubject>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        tokio::task::yield_now().await;
        if self.pending.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        let title = self
            .title
            .lock()
            .clone()
            .ok_or_else(|| ChatAdapterError::Other("access revoked".into()))?;
        Ok(Some(MessageSubject {
            id: message.id.clone(),
            kind: "issue".into(),
            title: Some(title),
            raw: serde_json::json!({"private":"subject diagnostic"}),
            ..Default::default()
        }))
    }
}
fn provider(title: &str) -> Arc<SubjectAdapter> {
    Arc::new(SubjectAdapter {
        inner: TestAdapter::new("test"),
        title: parking_lot::Mutex::new(Some(title.into())),
        calls: AtomicUsize::new(0),
        pending: AtomicBool::new(false),
    })
}

#[tokio::test(start_paused = true)]
async fn subject_timeout_and_failed_initial_lookup_are_bounded_and_retryable() {
    let adapter = provider("A");
    adapter.pending.store(true, Ordering::SeqCst);
    let handle = bot(adapter.clone())
        .restore_message("alias", &message())
        .unwrap();
    let start = tokio::time::Instant::now();
    assert!(handle.subject().await.is_none());
    assert_eq!(start.elapsed(), std::time::Duration::from_secs(3));
    adapter.pending.store(false, Ordering::SeqCst);
    assert_eq!(handle.subject().await.unwrap().title, Some("A".into()));
    assert_eq!(adapter.calls.load(Ordering::SeqCst), 2);
    *adapter.title.lock() = None;
    assert!(handle.subject().await.is_none());
    *adapter.title.lock() = Some("Recovered".into());
    assert_eq!(
        handle.subject().await.unwrap().title,
        Some("Recovered".into())
    );
}

#[tokio::test]
async fn cancelled_initial_lookup_does_not_poison_shared_subject_initialization() {
    let adapter = provider("A");
    adapter.pending.store(true, Ordering::SeqCst);
    let handle = bot(adapter.clone())
        .restore_message("alias", &message())
        .unwrap();
    let lookup = tokio::spawn({
        let handle = handle.clone();
        async move { handle.subject().await }
    });
    while adapter.calls.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    lookup.abort();
    assert!(lookup.await.unwrap_err().is_cancelled());
    adapter.pending.store(false, Ordering::SeqCst);
    assert!(handle.subject().await.is_some());
    assert_eq!(adapter.calls.load(Ordering::SeqCst), 2);
}
fn bot(adapter: Arc<dyn ChatAdapter>) -> Chat {
    Chat::new(ChatConfig {
        user_name: "bot".into(),
        adapters: [("alias".into(), adapter)].into(),
        state: Arc::new(MemoryState::new()),
        concurrency: Concurrency::Sequential,
    })
}
fn message() -> Message {
    Message {
        id: "M1".into(),
        thread_id: "test:T1".into(),
        text: "current".into(),
        reply_to: Some(Box::new(Message {
            id: "P1".into(),
            thread_id: "test:T1".into(),
            text: "parent".into(),
            ..Default::default()
        })),
        ..Default::default()
    }
}
#[tokio::test]
async fn bound_messages_coalesce_initial_lookup_but_revalidate_populated_caches_and_receivers() {
    let a = provider("A");
    let b = provider("B");
    let owner = bot(a.clone());
    let other = bot(b.clone());
    let value = message();
    let handle = owner.restore_message("alias", &value).unwrap();
    let (first, second) = tokio::join!(handle.subject(), handle.subject());
    assert_eq!(first.unwrap().title, Some("A".into()));
    assert_eq!(second.unwrap().title, Some("A".into()));
    assert_eq!(a.calls.load(Ordering::SeqCst), 1);
    *a.title.lock() = None;
    assert!(handle.subject().await.is_none());
    assert_eq!(a.calls.load(Ordering::SeqCst), 2);
    *a.title.lock() = Some("Changed".into());
    assert_eq!(
        handle.subject().await.unwrap().title,
        Some("Changed".into())
    );
    assert_eq!(handle.reply_to().unwrap().subject().await.unwrap().id, "P1");
    let wire = serde_json::to_value(&handle).unwrap();
    assert_eq!(wire, serde_json::to_value(&value).unwrap());
    assert_eq!(handle.to_json(), value.to_json());
    assert!(!format!("{handle:?}").contains("subject diagnostic"));
    let rebound = other
        .restore_message("alias", &Message::from_json(wire).unwrap())
        .unwrap();
    assert_eq!(rebound.subject().await.unwrap().title, Some("B".into()));
    assert_eq!(b.calls.load(Ordering::SeqCst), 1);
    assert!(
        owner
            .restore_message_with_adapter(b.clone(), &value)
            .is_err()
    );
}
#[tokio::test]
async fn restored_current_message_rejects_wrong_thread_or_replaced_adapter_without_effects() {
    let a = provider("A");
    let owner = bot(a.clone());
    let mut serialized = SerializedThread::new("alias", "test:C1", "test:T1");
    serialized.current_message = Some(message());
    let thread = owner.restore_thread(&serialized).unwrap();
    let current = thread.current_message_handle().unwrap().unwrap();
    assert_eq!(current.subject().await.unwrap().title, Some("A".into()));
    let mut wrong = thread.clone();
    wrong.adapter = provider("foreign");
    assert!(wrong.current_message_handle().is_err());
    serialized.current_message.as_mut().unwrap().thread_id = "test:other".into();
    assert!(
        owner
            .restore_thread(&serialized)
            .unwrap()
            .current_message_handle()
            .is_err()
    );
    assert_eq!(a.calls.load(Ordering::SeqCst), 1);
}
#[test]
fn untrusted_message_identity_and_overdeep_reply_wrappers_are_rejected_without_changing_wire_data()
{
    let a = provider("A");
    let owner = bot(a.clone());
    let mut invalid = message();
    invalid.id = "\n".into();
    assert!(owner.restore_message("alias", &invalid).is_err());
    let mut value = message();
    for _ in 0..64 {
        value = Message {
            id: "deep".into(),
            thread_id: "test:T1".into(),
            reply_to: Some(Box::new(value)),
            ..Default::default()
        };
    }
    assert!(owner.restore_message("alias", &value).is_err());
    assert_eq!(a.calls.load(Ordering::SeqCst), 0);
}
