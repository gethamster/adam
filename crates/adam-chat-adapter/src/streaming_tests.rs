//! Source-derived #967 stream settings and native ownership qualification.
use crate::*;
use futures::{StreamExt, stream};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

fn bound(adapter: Arc<dyn ChatAdapter>, options: TextStreamOptions) -> Thread {
    Chat::new_with_streaming_options(
        ChatConfig {
            user_name: "bot".into(),
            adapters: std::collections::BTreeMap::from([("slack".into(), adapter)]),
            state: Arc::new(MemoryState::new()),
            concurrency: Concurrency::Sequential,
        },
        options,
    )
    .restore_thread(&SerializedThread::new("slack", "slack:C1", "slack:C1:123"))
    .unwrap()
}
struct Native {
    inner: TestAdapter,
    options: parking_lot::Mutex<Vec<ResolvedTextStreamOptions>>,
    fail_after_post: bool,
}
#[async_trait::async_trait]
impl ChatAdapter for Native {
    fn name(&self) -> &str {
        "slack"
    }
    fn user_name(&self) -> &str {
        "bot"
    }
    fn text_streamer(&self) -> Option<&dyn ChatTextStreamer> {
        Some(self)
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
}
#[async_trait::async_trait]
impl ChatTextStreamer for Native {
    async fn stream_text(
        &self,
        id: &str,
        mut input: ChatTextStream,
        options: ResolvedTextStreamOptions,
    ) -> ChatResult<RawMessage> {
        self.options.lock().push(options);
        if self.fail_after_post {
            self.inner
                .post_message(id, AdapterPostableMessage::markdown("attempted"))
                .await?;
            return Err(ChatAdapterError::NotImplemented {
                feature: "ambiguous native stop",
            });
        }
        let mut text = String::new();
        while let Some(part) = input.next().await {
            text.push_str(&part.map_err(ChatAdapterError::Other)?);
        }
        self.inner
            .post_message(id, AdapterPostableMessage::markdown(text))
            .await
    }
}
#[tokio::test]
async fn native_options_preserve_zero_and_thread_placeholder_precedence_without_ambient_lookup() {
    for placeholder in [
        None,
        Some(None),
        Some(Some(String::new())),
        Some(Some("Receiving".into())),
    ] {
        for interval in [None, Some(0), Some(250)] {
            let adapter = Arc::new(Native {
                inner: TestAdapter::new("slack"),
                options: Default::default(),
                fail_after_post: false,
            });
            let thread = bound(
                adapter.clone(),
                TextStreamOptions {
                    update_interval_ms: Some(1200),
                    fallback_placeholder: placeholder.clone(),
                },
            );
            thread
                .post_stream(
                    stream::iter([Ok("Reply".into())]),
                    TextStreamOptions {
                        update_interval_ms: interval,
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            assert_eq!(
                adapter.options.lock()[0],
                ResolvedTextStreamOptions {
                    update_interval_ms: interval.unwrap_or(1200),
                    fallback_placeholder: placeholder.clone()
                }
            );
            let explicit = thread.with_streaming_options(TextStreamOptions {
                update_interval_ms: Some(50),
                fallback_placeholder: Some(Some("Thread".into())),
            });
            explicit
                .post_stream(
                    stream::iter([Ok("Reply".into())]),
                    TextStreamOptions {
                        update_interval_ms: Some(0),
                        fallback_placeholder: Some(None),
                    },
                )
                .await
                .unwrap();
            assert_eq!(
                adapter.options.lock()[1],
                ResolvedTextStreamOptions {
                    update_interval_ms: 0,
                    fallback_placeholder: Some(Some("Thread".into()))
                }
            );
        }
    }
    let adapter = Arc::new(Native {
        inner: TestAdapter::new("slack"),
        options: Default::default(),
        fail_after_post: false,
    });
    let thread =
        Thread::from_serialized(adapter.clone(), &SerializedThread::new("slack", "C1", "T1"));
    let _unrelated = bound(
        Arc::new(TestAdapter::new("slack")),
        TextStreamOptions {
            update_interval_ms: Some(9999),
            fallback_placeholder: Some(None),
        },
    );
    thread
        .post_stream(
            stream::iter([Ok("Direct".into())]),
            TextStreamOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        adapter.options.lock()[0],
        ResolvedTextStreamOptions {
            update_interval_ms: 500,
            fallback_placeholder: None
        }
    );
}
#[tokio::test]
async fn fallback_placeholder_preserves_absent_null_empty_custom_and_empty_stream() {
    for placeholder in [
        None,
        Some(None),
        Some(Some(String::new())),
        Some(Some("Loading".into())),
    ] {
        let adapter = Arc::new(TestAdapter::new("slack"));
        let thread = bound(
            adapter.clone(),
            TextStreamOptions {
                fallback_placeholder: placeholder.clone(),
                ..Default::default()
            },
        );
        thread
            .post_stream(
                stream::iter([Ok("Hello".into())]),
                TextStreamOptions::default(),
            )
            .await
            .unwrap();
        let first = match &placeholder {
            None => "...",
            Some(None) => "Hello",
            Some(Some(text)) => text,
        };
        assert_eq!(
            adapter.posted()[0].message,
            AdapterPostableMessage::markdown(first)
        );
        assert_eq!(
            adapter.edited().len(),
            usize::from(placeholder != Some(None))
        );
    }
    let adapter = Arc::new(TestAdapter::new("slack"));
    let thread = bound(
        adapter.clone(),
        TextStreamOptions {
            fallback_placeholder: Some(None),
            ..Default::default()
        },
    );
    thread
        .post_stream(stream::empty(), TextStreamOptions::default())
        .await
        .unwrap();
    assert_eq!(
        adapter.posted()[0].message,
        AdapterPostableMessage::markdown(" ")
    );
}
#[tokio::test(start_paused = true)]
async fn fallback_uses_receiving_interval_and_explicit_override() {
    for override_ms in [None, Some(250), Some(0)] {
        let adapter = Arc::new(TestAdapter::new("slack"));
        let thread = bound(
            adapter.clone(),
            TextStreamOptions {
                update_interval_ms: Some(1000),
                ..Default::default()
            },
        );
        let (tx, rx) = futures::channel::mpsc::unbounded::<String>();
        let posting = tokio::spawn(async move {
            thread
                .post_stream(
                    rx.map(Ok),
                    TextStreamOptions {
                        update_interval_ms: override_ms,
                        ..Default::default()
                    },
                )
                .await
        });
        tx.unbounded_send("Hello".into()).unwrap();
        tokio::task::yield_now().await;
        let expected = override_ms.unwrap_or(1000);
        if expected > 0 {
            tokio::time::advance(std::time::Duration::from_millis(expected - 1)).await;
            assert!(adapter.edited().is_empty());
        }
        tokio::time::advance(std::time::Duration::from_millis(u64::from(expected > 0))).await;
        tokio::task::yield_now().await;
        assert_eq!(
            adapter.edited()[0].message,
            AdapterPostableMessage::markdown("Hello")
        );
        drop(tx);
        posting.await.unwrap().unwrap();
        assert_eq!(adapter.edited().len(), 1);
    }
}
#[tokio::test(start_paused = true)]
async fn cancellation_and_drop_stop_local_timers_without_fallback_or_later_effects() {
    for abort_task in [false, true] {
        let adapter = Arc::new(TestAdapter::new("slack"));
        let thread = bound(adapter.clone(), TextStreamOptions::default());
        let (tx, rx) = futures::channel::mpsc::unbounded::<String>();
        let cancel = CancellationToken::new();
        let token = cancel.clone();
        let posting = tokio::spawn(async move {
            thread
                .post_stream_with_cancellation(rx.map(Ok), TextStreamOptions::default(), token)
                .await
        });
        tx.unbounded_send("Pending".into()).unwrap();
        tokio::task::yield_now().await;
        assert_eq!(adapter.posted().len(), 1);
        if abort_task {
            posting.abort();
            assert!(posting.await.unwrap_err().is_cancelled());
        } else {
            cancel.cancel();
            assert!(posting.await.unwrap().is_err());
        }
        tokio::time::advance(std::time::Duration::from_secs(10)).await;
        assert!(adapter.edited().is_empty());
        assert_eq!(adapter.posted().len(), 1);
        assert!(tx.unbounded_send("Never".into()).is_err());
    }
}
#[tokio::test]
async fn failures_and_oversized_streams_never_retry_an_attempted_native_or_fallback_effect() {
    let adapter = Arc::new(Native {
        inner: TestAdapter::new("slack"),
        options: Default::default(),
        fail_after_post: true,
    });
    let thread = bound(adapter.clone(), TextStreamOptions::default());
    assert!(
        thread
            .post_stream(
                stream::iter([Ok("Reply".into())]),
                TextStreamOptions::default()
            )
            .await
            .is_err()
    );
    assert_eq!(adapter.inner.posted().len(), 1);
    for buffered in [false, true] {
        let adapter = Arc::new(TestAdapter::new("slack").with_streaming_edits(!buffered));
        let thread = bound(adapter.clone(), TextStreamOptions::default());
        assert!(
            thread
                .post_stream(
                    stream::iter([Ok("x".repeat(CHAT_STREAM_TEXT_MAX_BYTES + 1))]),
                    TextStreamOptions::default()
                )
                .await
                .is_err()
        );
        assert_eq!(adapter.posted().len(), usize::from(!buffered));
        assert!(adapter.edited().is_empty());
    }
    let adapter = Arc::new(TestAdapter::new("slack"));
    let thread = bound(adapter.clone(), TextStreamOptions::default());
    assert!(
        thread
            .post_stream(
                stream::iter([Ok("Partial".into()), Err("stream failed".into())]),
                TextStreamOptions::default()
            )
            .await
            .is_err()
    );
    assert_eq!(adapter.posted().len(), 1);
    assert!(adapter.edited().is_empty());
}

#[tokio::test(start_paused = true)]
async fn disabled_placeholder_waits_for_first_visible_chunk_then_starts_its_interval() {
    let adapter = Arc::new(TestAdapter::new("slack"));
    let thread = bound(
        adapter.clone(),
        TextStreamOptions {
            update_interval_ms: Some(1000),
            fallback_placeholder: Some(None),
        },
    );
    let (tx, rx) = futures::channel::mpsc::unbounded::<String>();
    let posting = tokio::spawn(async move {
        thread
            .post_stream(rx.map(Ok), TextStreamOptions::default())
            .await
    });
    tokio::time::advance(std::time::Duration::from_secs(3)).await;
    assert!(adapter.posted().is_empty());
    tx.unbounded_send("First".into()).unwrap();
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        adapter.posted()[0].message,
        AdapterPostableMessage::markdown("First")
    );
    tx.unbounded_send(" next".into()).unwrap();
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    tokio::time::advance(std::time::Duration::from_millis(999)).await;
    assert!(adapter.edited().is_empty());
    tokio::time::advance(std::time::Duration::from_millis(1)).await;
    tokio::task::yield_now().await;
    assert_eq!(
        adapter.edited()[0].message,
        AdapterPostableMessage::markdown("First next")
    );
    drop(tx);
    posting.await.unwrap().unwrap();
    assert_eq!(adapter.edited().len(), 1);
}

#[tokio::test]
async fn buffered_success_and_failed_edit_preserve_single_post_ordering() {
    let buffered = Arc::new(TestAdapter::new("slack").with_streaming_edits(false));
    bound(buffered.clone(), TextStreamOptions::default())
        .post_stream(
            stream::iter([Ok("A".into()), Ok("B".into())]),
            TextStreamOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(buffered.posted().len(), 1);
    assert_eq!(
        buffered.posted()[0].message,
        AdapterPostableMessage::markdown("AB")
    );
    assert!(buffered.edited().is_empty());
    let failing = Arc::new(TestAdapter::new("slack"));
    *failing.edit_error.lock() = Some("ambiguous edit");
    assert!(
        bound(failing.clone(), TextStreamOptions::default())
            .post_stream(
                stream::iter([Ok("Answer".into())]),
                TextStreamOptions::default()
            )
            .await
            .is_err()
    );
    assert_eq!(
        failing.posted().len(),
        1,
        "failed edit must not trigger another post"
    );
}

#[tokio::test]
async fn interleaved_receiving_bots_and_precancelled_native_stream_keep_their_owners() {
    let a = Arc::new(TestAdapter::new("slack"));
    let b = Arc::new(TestAdapter::new("slack"));
    let first = bound(
        a.clone(),
        TextStreamOptions {
            fallback_placeholder: Some(None),
            ..Default::default()
        },
    );
    let serialized = first.to_json();
    let (tx, rx) = futures::channel::mpsc::unbounded::<String>();
    let pending = tokio::spawn(async move {
        first
            .post_stream(rx.map(Ok), TextStreamOptions::default())
            .await
    });
    let second = bound(
        b.clone(),
        TextStreamOptions {
            fallback_placeholder: Some(Some("Other".into())),
            ..Default::default()
        },
    );
    second
        .post_stream(
            stream::iter([Ok("Second".into())]),
            TextStreamOptions::default(),
        )
        .await
        .unwrap();
    tx.unbounded_send("First".into()).unwrap();
    drop(tx);
    pending.await.unwrap().unwrap();
    assert_eq!(
        a.posted()[0].message,
        AdapterPostableMessage::markdown("First")
    );
    assert_eq!(
        b.posted()[0].message,
        AdapterPostableMessage::markdown("Other")
    );
    assert_eq!(
        b.edited()[0].message,
        AdapterPostableMessage::markdown("Second")
    );
    assert_eq!(second.to_json(), serialized);
    let native = Arc::new(Native {
        inner: TestAdapter::new("slack"),
        options: Default::default(),
        fail_after_post: true,
    });
    let token = CancellationToken::new();
    token.cancel();
    assert!(
        bound(native.clone(), TextStreamOptions::default())
            .post_stream_with_cancellation(
                stream::iter([Ok("Never".into())]),
                TextStreamOptions::default(),
                token
            )
            .await
            .is_err()
    );
    assert!(native.options.lock().is_empty());
    assert!(native.inner.posted().is_empty());
}

#[tokio::test]
async fn receiving_placeholder_overrides_caller_placeholder_as_in_the_frozen_source() {
    let adapter = Arc::new(Native {
        inner: TestAdapter::new("slack"),
        options: Default::default(),
        fail_after_post: false,
    });
    bound(
        adapter.clone(),
        TextStreamOptions {
            fallback_placeholder: Some(None),
            ..Default::default()
        },
    )
    .post_stream(
        stream::iter([Ok("Reply".into())]),
        TextStreamOptions {
            fallback_placeholder: Some(Some("Caller".into())),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(adapter.options.lock()[0].fallback_placeholder, Some(None));
}
