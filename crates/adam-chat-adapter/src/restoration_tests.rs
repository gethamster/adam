//! Frozen Chat #967: receiving-owner binding, wire recovery and restored stream defaults.
use crate::*;
use futures::stream;
use std::sync::Arc;

fn owner(
    adapter: Arc<dyn ChatAdapter>,
    state: Arc<MemoryState>,
    options: TextStreamOptions,
) -> Chat {
    Chat::new_with_streaming_options(
        ChatConfig {
            user_name: "bot".into(),
            adapters: std::collections::BTreeMap::from([("slack".into(), adapter)]),
            state,
            concurrency: Concurrency::Sequential,
        },
        options,
    )
}
fn wire() -> SerializedThread {
    SerializedThread::new("slack", "slack:C1", "slack:C1:123")
}

#[tokio::test]
async fn restored_owner_keeps_adapter_state_settings_and_legacy_wire_after_other_bot_exists() {
    let a = Arc::new(TestAdapter::new("slack"));
    let b = Arc::new(TestAdapter::new("slack"));
    let state_a = Arc::new(MemoryState::new());
    let state_b = Arc::new(MemoryState::new());
    let original:SerializedThread=serde_json::from_value(serde_json::json!({
        "_type":"chat:Thread","adapterName":"slack","channelId":"slack:C1","id":"slack:C1:123","isDm":false
    })).unwrap();
    let bot = owner(
        a.clone(),
        state_a.clone(),
        TextStreamOptions {
            update_interval_ms: Some(1200),
            fallback_placeholder: Some(None),
        },
    );
    let restored = bot.restore_thread(&original).unwrap();
    let other = owner(
        b.clone(),
        state_b.clone(),
        TextStreamOptions {
            fallback_placeholder: Some(Some("Other".into())),
            ..Default::default()
        },
    );
    let rebound = other.restore_thread(&restored.to_json()).unwrap();
    drop(bot);
    drop(other);
    restored
        .set_state(serde_json::json!({"owner":"A"}))
        .await
        .unwrap();
    restored.subscribe_owned().await.unwrap();
    restored
        .post_stream(
            stream::iter([Ok("First".to_string())]),
            TextStreamOptions::default(),
        )
        .await
        .unwrap();
    rebound
        .post_stream(
            stream::iter([Ok("Second".to_string())]),
            TextStreamOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        restored.state().await.unwrap(),
        Some(serde_json::json!({"owner":"A"}))
    );
    assert!(state_a.is_subscribed(&original.id).await.unwrap());
    assert!(!state_b.is_subscribed(&original.id).await.unwrap());
    assert_eq!(
        a.posted()[0].message,
        AdapterPostableMessage::markdown("First")
    );
    assert_eq!(
        b.posted()[0].message,
        AdapterPostableMessage::markdown("Other")
    );
    assert_eq!(
        serde_json::to_value(restored.to_json()).unwrap(),
        serde_json::to_value(original).unwrap()
    );
}

#[tokio::test]
async fn exact_adapter_alias_is_owned_but_foreign_same_name_cannot_borrow_state() {
    let adapter: Arc<dyn ChatAdapter> = Arc::new(TestAdapter::new("slack"));
    let foreign: Arc<dyn ChatAdapter> = Arc::new(TestAdapter::new("slack"));
    let bot = Chat::new_with_streaming_options(
        ChatConfig {
            user_name: "bot".into(),
            adapters: std::collections::BTreeMap::from([("mySlack".into(), adapter.clone())]),
            state: Arc::new(MemoryState::new()),
            concurrency: Concurrency::Sequential,
        },
        TextStreamOptions::default(),
    );
    let thread = bot
        .restore_thread_with_adapter(adapter.clone(), &wire())
        .unwrap();
    thread
        .set_state(serde_json::json!({"owner":"A"}))
        .await
        .unwrap();
    assert!(
        bot.restore_thread_with_adapter(foreign.clone(), &wire())
            .is_err()
    );
    assert!(bot.restore_thread(&wire()).is_err());
    let standalone = Thread::from_serialized(foreign.clone(), &wire());
    assert!(standalone.state().await.is_err());
    let mut replaced = thread.clone();
    replaced.adapter = foreign;
    assert!(
        replaced
            .set_state(serde_json::json!({"owner":"foreign"}))
            .await
            .is_err()
    );
    assert_eq!(
        thread.state().await.unwrap(),
        Some(serde_json::json!({"owner":"A"}))
    );
}
