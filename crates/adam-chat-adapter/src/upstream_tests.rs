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
