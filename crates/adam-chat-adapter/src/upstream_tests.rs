//! Behavioral regressions from vercel/chat#1035 and #918.
use std::{collections::BTreeMap, sync::Arc};

use parking_lot::Mutex;
use regex::Regex;

use crate::{
    Chat, ChatAdapter, ChatConfig, Concurrency, MemoryState, Message, TestAdapter, WebhookOptions,
};

fn runtime() -> (Chat, Arc<TestAdapter>) {
    let adapter = Arc::new(TestAdapter::new("test"));
    let adapters: BTreeMap<String, Arc<dyn ChatAdapter>> =
        [("test".into(), adapter.clone() as Arc<dyn ChatAdapter>)].into();
    (
        Chat::new(ChatConfig {
            user_name: "bot".into(),
            adapters,
            state: Arc::new(MemoryState::new()),
            concurrency: Concurrency::Sequential,
        }),
        adapter,
    )
}

#[tokio::test]
async fn unfiltered_handlers_receive_empty_messages_and_preserve_registration_order() {
    let (chat, adapter) = runtime();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let all_calls = calls.clone();
    chat.on_any_new_message(move |_, _| {
        all_calls.lock().push("all");
        async { Ok(()) }
    });
    let pattern_calls = calls.clone();
    chat.on_new_message(Regex::new("hello").unwrap(), move |_, _| {
        pattern_calls.lock().push("pattern");
        async { Ok(()) }
    });
    for text in ["", "hello\nworld"] {
        chat.process_message(
            adapter.clone(),
            "thread",
            Message {
                text: text.into(),
                is_mention: Some(false),
                ..Default::default()
            },
            &WebhookOptions::default(),
        )
        .await
        .unwrap();
    }
    assert_eq!(*calls.lock(), ["all", "all", "pattern"]);
}

#[tokio::test]
async fn unfiltered_handlers_do_not_override_mentions_or_subscriptions() {
    let (chat, adapter) = runtime();
    chat.on_any_new_message(|_, _| async {
        panic!("higher priority messages must not reach catch-all")
    });
    chat.on_new_mention(|_, _| async { Ok(()) });
    chat.on_subscribed_message(|_, _| async { Ok(()) });
    chat.process_message(
        adapter.clone(),
        "mention",
        Message {
            is_mention: Some(true),
            ..Default::default()
        },
        &WebhookOptions::default(),
    )
    .await
    .unwrap();
    chat.get_state().subscribe("subscribed").await.unwrap();
    chat.process_message(
        adapter,
        "subscribed",
        Message {
            is_mention: Some(false),
            ..Default::default()
        },
        &WebhookOptions::default(),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn thread_typing_forwards_the_current_inbound_message_id() {
    let (chat, adapter) = runtime();
    chat.on_any_new_message(|thread, _| async move { thread.start_typing(Some("Working")).await });
    chat.process_message(
        adapter.clone(),
        "thread",
        Message {
            id: "incoming-message".into(),
            is_mention: Some(false),
            ..Default::default()
        },
        &WebhookOptions::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        adapter.typing_requests()[0].1.message_id.as_deref(),
        Some("incoming-message")
    );
}

#[tokio::test]
async fn pattern_callbacks_await_in_order_even_with_concurrent_handler_configuration() {
    let adapter = Arc::new(TestAdapter::new("test"));
    let chat = Chat::new(ChatConfig {
        user_name: "bot".into(),
        adapters: [("test".into(), adapter.clone() as Arc<dyn ChatAdapter>)].into(),
        state: Arc::new(MemoryState::new()),
        concurrency: Concurrency::Concurrent,
    });
    let calls = Arc::new(Mutex::new(Vec::new()));
    let first = calls.clone();
    chat.on_any_new_message(move |_, _| {
        let first = first.clone();
        async move {
            first.lock().push("first-start");
            tokio::task::yield_now().await;
            first.lock().push("first-finish");
            Ok(())
        }
    });
    let second = calls.clone();
    chat.on_new_message(Regex::new("hello").unwrap(), move |_, _| {
        let second = second.clone();
        async move {
            second.lock().push("second");
            Ok(())
        }
    });
    chat.process_message(
        adapter,
        "thread",
        Message {
            text: "hello".into(),
            is_mention: Some(false),
            ..Default::default()
        },
        &Default::default(),
    )
    .await
    .unwrap();
    assert_eq!(*calls.lock(), ["first-start", "first-finish", "second"]);
}

#[tokio::test]
async fn failed_pattern_handlers_fence_later_callback_construction_and_effects() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let (chat, adapter) = runtime();
    chat.on_any_new_message(|_, _| async { Err("first handler failed".into()) });
    let calls = Arc::new(AtomicUsize::new(0));
    let later = calls.clone();
    chat.on_any_new_message(move |_, _| {
        later.fetch_add(1, Ordering::SeqCst); // Construction itself must follow prior completion.
        async { Ok(()) }
    });
    assert!(
        chat.process_message(
            adapter,
            "thread",
            Message {
                is_mention: Some(false),
                ..Default::default()
            },
            &Default::default()
        )
        .await
        .is_err()
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_shared_compiled_pattern_matches_every_consecutive_message() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let (chat, adapter) = runtime();
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    chat.on_new_message(Regex::new("(?i)help").unwrap(), move |_, _| {
        let observed = observed.clone();
        async move {
            observed.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    });
    for text in ["help", "Help", "HELP"] {
        chat.process_message(
            adapter.clone(),
            "thread",
            Message {
                text: text.into(),
                is_mention: Some(false),
                ..Default::default()
            },
            &Default::default(),
        )
        .await
        .unwrap();
    }
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn catch_all_skips_unhandled_mentions_and_dms_without_falling_through() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    for dm in [false, true] {
        let adapter = Arc::new(TestAdapter::new("test").with_dm(dm));
        let chat = Chat::new(ChatConfig {
            user_name: "bot".into(),
            adapters: [("test".into(), adapter.clone() as Arc<dyn ChatAdapter>)].into(),
            state: Arc::new(MemoryState::new()),
            concurrency: Concurrency::Sequential,
        });
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = calls.clone();
        chat.on_any_new_message(move |_, _| {
            let observed = observed.clone();
            async move {
                observed.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        });
        chat.process_message(
            adapter,
            "thread",
            Message {
                is_mention: Some(!dm),
                ..Default::default()
            },
            &Default::default(),
        )
        .await
        .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
}
