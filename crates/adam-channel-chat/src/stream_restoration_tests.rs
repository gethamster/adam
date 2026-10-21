//! Joined #967 qualification through the actual native context factory and event dispatcher.
use super::*;
use adam_chat_adapter::test_adapter::TestAdapter;
use adam_chat_adapter::{
    ChatResult, ChatTextStream, ChatTextStreamer, RawMessage, ResolvedTextStreamOptions,
    TextStreamOptions,
};
use futures::StreamExt;

struct Native {
    inner: TestAdapter,
    options: parking_lot::Mutex<Vec<ResolvedTextStreamOptions>>,
}
#[async_trait::async_trait]
impl ChatAdapter for Native {
    fn name(&self) -> &str {
        "test"
    }
    fn user_name(&self) -> &str {
        "bot"
    }
    fn text_streamer(&self) -> Option<&dyn ChatTextStreamer> {
        Some(self)
    }
    async fn handle_webhook(
        &self,
        _: ChannelRequest,
        _: AdapterWebhookOptions,
    ) -> ChatResult<ChannelResponse> {
        unreachable!()
    }
    fn parse_message(&self, raw: &JsonValue) -> ChatResult<adam_chat_adapter::Message> {
        self.inner.parse_message(raw)
    }
    async fn fetch_thread(&self, id: &str) -> ChatResult<adam_chat_adapter::ThreadInfo> {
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
        let mut text = String::new();
        while let Some(part) = input.next().await {
            text.push_str(&part.map_err(adam_chat_adapter::ChatAdapterError::Other)?);
        }
        self.inner
            .post_message(id, AdapterPostableMessage::markdown(text))
            .await
    }
}
fn container(id: &str) -> adam_context::SharedContext {
    use adam_context::keys::{AUTH_KEY, SESSION_ID_KEY, SESSION_KEY, Session as ContextSession};
    let mut container = adam_context::ContextContainer::new();
    container.set(&SESSION_ID_KEY, id.to_string());
    container.set(&AUTH_KEY, None);
    container.set(
        &SESSION_KEY,
        ContextSession {
            auth: adam_protocol::SessionAuth::default(),
            parent: None,
            session_id: id.into(),
            turn: adam_protocol::SessionTurn {
                id: "turn-1".into(),
                sequence: 1,
            },
        },
    );
    adam_context::share(container)
}
#[tokio::test]
async fn actual_restored_context_keeps_receiving_bridge_state_stream_options_and_session_identity()
{
    let mut adapters = Vec::new();
    let mut stores = Vec::new();
    let mut bridges = Vec::new();
    let observed = Arc::new(parking_lot::Mutex::new(Vec::<String>::new()));
    for (label, interval, placeholder) in [
        ("A", 1200, Some(None)),
        ("B", 250, Some(Some("Receiving B".into()))),
    ] {
        let adapter = Arc::new(Native {
            inner: TestAdapter::new("test"),
            options: Default::default(),
        });
        let store = Arc::new(adam_chat_adapter::MemoryState::new());
        let mut config = ChatSdkChannelConfig::new("bot", store.clone());
        config.adapters.insert("test".into(), adapter.clone());
        config.streaming_edit_interval_ms = Some(interval);
        config.fallback_streaming_placeholder = placeholder;
        config.events = Some(ChannelEvents::default().message_completed({
            let observed = observed.clone();
            move |event: MessageCompletedData,
                  channel: ChannelContext<ChatSdkChannelContext>,
                  ctx| {
                let observed = observed.clone();
                async move {
                    observed.lock().push(ctx.session().id.clone());
                    let thread = channel
                        .channel
                        .thread
                        .as_ref()
                        .ok_or("restored thread missing")?;
                    thread.set_state(serde_json::json!({"owner":label})).await?;
                    thread.subscribe_owned().await?;
                    thread
                        .post_stream(
                            futures::stream::iter([Ok(event.message.unwrap())]),
                            TextStreamOptions::default(),
                        )
                        .await?;
                    Ok(())
                }
            }
        }));
        adapters.push(adapter);
        stores.push(store);
        bridges.push(chat_channel(config));
    }
    let serialized = SerializedThread::new("test", "test:C1", "test:C1:123");
    for index in [0usize, 1, 0] {
        let state = serde_json::json!({"thread":serialized})
            .as_object()
            .unwrap()
            .clone();
        let adapter = bridges[index].channel.adapter.merge_state(&state);
        let context = adam_channel::build_adapter_context(
            &adapter,
            container(if index == 0 { "session-A" } else { "session-B" }),
        );
        let event = adam_protocol::StreamEventBody::MessageCompleted(MessageCompletedData {
            finish_reason: AssistantStepFinishReason::Stop,
            message: Some(if index == 0 { "First" } else { "Second" }.into()),
            sequence: 1,
            step_index: 0,
            turn_id: "turn-1".into(),
        });
        adam_context::scoped(
            context.ctx.clone(),
            adapter.behavior.on_event(&event, &context),
        )
        .await
        .unwrap();
        assert_eq!(
            context.state_snapshot()["thread"],
            serde_json::to_value(&serialized).unwrap()
        );
    }
    assert_eq!(*observed.lock(), ["session-A", "session-B", "session-A"]);
    assert_eq!(
        adapters[0].options.lock()[0],
        ResolvedTextStreamOptions {
            update_interval_ms: 1200,
            fallback_placeholder: Some(None)
        }
    );
    assert_eq!(
        adapters[1].options.lock()[0],
        ResolvedTextStreamOptions {
            update_interval_ms: 250,
            fallback_placeholder: Some(Some("Receiving B".into()))
        }
    );
    assert_eq!(adapters[0].inner.posted().len(), 2);
    assert_eq!(adapters[1].inner.posted().len(), 1);
    assert_eq!(
        stores[0].get("thread-state:test:C1:123").await.unwrap(),
        Some(serde_json::json!({"owner":"A"}))
    );
    assert_eq!(
        stores[1].get("thread-state:test:C1:123").await.unwrap(),
        Some(serde_json::json!({"owner":"B"}))
    );
}
