//! Counts real ChatAdapter effects through definition behavior and delivery callbacks.
//! Native normalized event dispatch is exercised by the actual Session integration fixture.
use super::*;
use adam_channel::adapter::ChannelAdapter;
use adam_channel::adapter_context::AdapterContext;
use adam_chat_adapter::test_adapter::TestAdapter;
use adam_chat_adapter::{ChatAdapterError, ChatResult, Message, RawMessage, ThreadInfo};
use adam_protocol::{DeliverPayload, StreamEventBody};
use parking_lot::Mutex;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

const PRIVATE: &str = "PRIVATE_FINAL_ANSWER";
#[derive(Clone, Copy)]
enum Failure {
    Unsupported,
    Transport,
}
struct Transport {
    inner: TestAdapter,
    failures: Mutex<VecDeque<Failure>>,
    edits: AtomicUsize,
    posts: Mutex<Vec<AdapterPostableMessage>>,
    fail_notice: AtomicBool,
}
impl Transport {
    fn new(failures: &[Failure]) -> Arc<Self> {
        Arc::new(Self {
            inner: TestAdapter::new("test"),
            failures: Mutex::new(failures.iter().copied().collect()),
            edits: AtomicUsize::new(0),
            posts: Mutex::default(),
            fail_notice: AtomicBool::new(false),
        })
    }
}
#[async_trait::async_trait]
impl ChatAdapter for Transport {
    fn name(&self) -> &str {
        "test"
    }
    fn user_name(&self) -> &str {
        "bot"
    }
    fn streams_with_edits(&self) -> bool {
        true
    }
    async fn handle_webhook(
        &self,
        _: ChannelRequest,
        _: AdapterWebhookOptions,
    ) -> ChatResult<ChannelResponse> {
        unreachable!("these cases exercise native dispatch, not a webhook substitute")
    }
    fn parse_message(&self, raw: &JsonValue) -> ChatResult<Message> {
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
        self.posts.lock().push(message.clone());
        if self.fail_notice.load(Ordering::SeqCst)
            && format!("{message:?}").contains("I finished, but")
        {
            return Err(ChatAdapterError::Other(
                format!("notice echoed {PRIVATE}").into(),
            ));
        }
        self.inner.post_message(id, message).await
    }
    async fn edit_message(
        &self,
        id: &str,
        anchor: &str,
        message: AdapterPostableMessage,
    ) -> ChatResult<RawMessage> {
        self.edits.fetch_add(1, Ordering::SeqCst);
        let failure = self.failures.lock().pop_front();
        match failure {
            Some(Failure::Unsupported) => Err(ChatAdapterError::NotImplemented {
                feature: "editMessage",
            }),
            Some(Failure::Transport) => Err(ChatAdapterError::Other(
                format!("provider echoed {PRIVATE}").into(),
            )),
            None => self.inner.edit_message(id, anchor, message).await,
        }
    }
}
fn context() -> adam_context::SharedContext {
    use adam_context::keys::{AUTH_KEY, SESSION_ID_KEY, SESSION_KEY, Session as ContextSession};
    let mut ctx = adam_context::ContextContainer::new();
    ctx.set(&AUTH_KEY, None);
    ctx.set(&SESSION_ID_KEY, "session".into());
    ctx.set(
        &SESSION_KEY,
        ContextSession {
            session_id: "session".into(),
            auth: Default::default(),
            parent: None,
            turn: adam_protocol::SessionTurn {
                id: "turn".into(),
                sequence: 0,
            },
        },
    );
    adam_context::share(ctx)
}
fn fixture(transport: Arc<Transport>) -> (ChannelAdapter, AdapterContext) {
    let mut config =
        ChatSdkChannelConfig::new("bot", Arc::new(adam_chat_adapter::MemoryState::new()));
    config.adapters.insert("test".into(), transport);
    let bridge = chat_channel(config);
    let patch = serde_json::json!({"thread": SerializedThread::new("test", "C1", "test:C1:1")});
    let adapter = bridge
        .channel
        .adapter
        .merge_state(patch.as_object().unwrap());
    let ctx = adam_channel::build_adapter_context(&adapter, context());
    (adapter, ctx)
}
fn restore(adapter: &ChannelAdapter, ctx: &AdapterContext) -> (ChannelAdapter, AdapterContext) {
    let raw = serde_json::from_slice(&serde_json::to_vec(&ctx.state_snapshot()).unwrap()).unwrap();
    let adapter = adapter.merge_state(&raw);
    let ctx = adam_channel::build_adapter_context(&adapter, context());
    (adapter, ctx)
}
async fn fire(
    adapter: &ChannelAdapter,
    ctx: &AdapterContext,
    event: StreamEventBody,
) -> Result<(), crate::BoxError> {
    adam_context::scoped(ctx.ctx.clone(), adapter.behavior.on_event(&event, ctx)).await
}
fn appended(text: &str) -> StreamEventBody {
    StreamEventBody::MessageAppended(MessageAppendedData {
        message_delta: text.into(),
        sequence: 0,
        step_index: 0,
        turn_id: "turn".into(),
    })
}
fn completed(text: &str, finish_reason: AssistantStepFinishReason) -> StreamEventBody {
    StreamEventBody::MessageCompleted(MessageCompletedData {
        finish_reason,
        message: Some(text.into()),
        sequence: 0,
        step_index: 0,
        turn_id: "turn".into(),
    })
}
#[derive(Clone)]
struct Logs(Arc<Mutex<Vec<String>>>);
struct Fields<'a>(&'a mut String);
impl tracing::field::Visit for Fields<'_> {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        use std::fmt::Write;
        write!(self.0, " {}={value:?}", field.name()).unwrap();
    }
}
impl tracing::Subscriber for Logs {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.target().starts_with("adam_channel")
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        let mut text = String::new();
        event.record(&mut Fields(&mut text));
        self.0.lock().push(text);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

#[tokio::test]
async fn json_restored_successful_posts_and_edits_are_not_repeated_at_completion() {
    for edit_first in [false, true] {
        let transport = Transport::new(&[]);
        let (adapter, ctx) = fixture(transport.clone());
        fire(&adapter, &ctx, appended("Hel")).await.unwrap();
        let final_text = if edit_first {
            fire(&adapter, &ctx, appended("lo")).await.unwrap();
            "Hello"
        } else {
            "Hel"
        };
        let edits = transport.edits.load(Ordering::SeqCst);
        let (adapter, ctx) = restore(&adapter, &ctx);
        assert_eq!(ctx.state_snapshot()["shownText"], final_text);
        fire(
            &adapter,
            &ctx,
            completed(final_text, AssistantStepFinishReason::Stop),
        )
        .await
        .unwrap();
        assert_eq!(transport.posts.lock().len(), 1);
        assert_eq!(transport.edits.load(Ordering::SeqCst), edits);
        assert!(!ctx.state_snapshot().contains_key("anchorMessageId"));
        assert!(!ctx.state_snapshot().contains_key("shownText"));
    }
}

#[tokio::test]
async fn failed_final_edits_report_once_without_reposting_or_logging_answer_contents() {
    for failure in [Failure::Unsupported, Failure::Transport] {
        let logs = Arc::new(Mutex::new(Vec::new()));
        let _witness = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
        let _capture = tracing::subscriber::set_default(Logs(logs.clone()));
        let transport = Transport::new(&[failure]);
        let (adapter, ctx) = fixture(transport.clone());
        fire(&adapter, &ctx, appended("partial")).await.unwrap();
        fire(
            &adapter,
            &ctx,
            completed(PRIVATE, AssistantStepFinishReason::Stop),
        )
        .await
        .unwrap();
        let id = ctx.state_snapshot()["undeliveredReplyErrorId"]
            .as_str()
            .unwrap()
            .to_owned();
        let posts = transport.posts.lock();
        assert_eq!(posts.len(), 2, "original anchor plus one error notice");
        assert!(format!("{:?}", posts[1]).contains(&id));
        assert!(!format!("{:?}", posts[1]).contains(PRIVATE));
        assert_eq!(transport.edits.load(Ordering::SeqCst), 1);
        assert!(!ctx.state_snapshot().contains_key("anchorMessageId"));
        assert_eq!(
            ctx.state_snapshot().get("editSupported"),
            if matches!(failure, Failure::Unsupported) {
                Some(&JsonValue::Bool(false))
            } else {
                None
            }
        );
        let logs = logs.lock().join("\n");
        assert!(logs.contains("final reply was not delivered to this chat"));
        assert!(logs.contains(&id));
        assert!(!logs.contains(PRIVATE));
    }
}

#[tokio::test]
async fn streamed_unsupported_edit_preserves_anchor_and_final_failure_keeps_pending_notice() {
    let logs = Arc::new(Mutex::new(Vec::new()));
    let _witness = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let _capture = tracing::subscriber::set_default(Logs(logs.clone()));
    let transport = Transport::new(&[Failure::Unsupported, Failure::Unsupported]);
    transport.fail_notice.store(true, Ordering::SeqCst);
    let (adapter, ctx) = fixture(transport.clone());
    fire(&adapter, &ctx, appended("partial")).await.unwrap();
    let anchor = ctx.state_snapshot()["anchorMessageId"].clone();
    fire(&adapter, &ctx, appended(" tail")).await.unwrap();
    assert_eq!(ctx.state_snapshot()["anchorMessageId"], anchor);
    assert_eq!(ctx.state_snapshot()["shownText"], "partial");
    assert_eq!(ctx.state_snapshot()["streamText"], "partial tail");
    let (adapter, ctx) = restore(&adapter, &ctx);
    fire(
        &adapter,
        &ctx,
        completed(PRIVATE, AssistantStepFinishReason::Stop),
    )
    .await
    .unwrap();
    assert_eq!(
        transport.edits.load(Ordering::SeqCst),
        2,
        "completion tries the existing anchor even after disable"
    );
    assert_eq!(
        transport.posts.lock().len(),
        2,
        "failed notice attempt only, never a second answer"
    );
    assert!(ctx.state_snapshot()["undeliveredReplyErrorId"].is_string());
    assert!(ctx.state_snapshot()["editSupported"] == false);
    let logs = logs.lock().join("\n");
    assert!(logs.contains("undelivered reply notice failed"));
    assert!(!logs.contains(PRIVATE));
}

#[tokio::test]
async fn native_delivery_restores_authorized_thread_before_consuming_only_one_message_note() {
    let transport = Transport::new(&[Failure::Transport]);
    let (adapter, ctx) = fixture(transport);
    fire(&adapter, &ctx, appended("partial")).await.unwrap();
    fire(
        &adapter,
        &ctx,
        completed(PRIVATE, AssistantStepFinishReason::Stop),
    )
    .await
    .unwrap();
    let (adapter, ctx) = restore(&adapter, &ctx);
    let id = ctx.state_snapshot()["undeliveredReplyErrorId"].clone();
    let foreign = serde_json::json!({"thread":SerializedThread::new("test", "FOREIGN", "test:FOREIGN:1"), "undeliveredReplyErrorId":"forged"});
    assert!(
        adapter
            .behavior
            .deliver(
                &DeliverPayload {
                    message: Some("foreign".into()),
                    state: Some(foreign.as_object().unwrap().clone()),
                    ..Default::default()
                },
                &ctx
            )
            .await
            .is_err()
    );
    assert_eq!(ctx.state_snapshot()["undeliveredReplyErrorId"], id);
    adapter
        .behavior
        .deliver(
            &DeliverPayload {
                input_responses: Some(vec![]),
                ..Default::default()
            },
            &ctx,
        )
        .await
        .unwrap();
    assert_eq!(ctx.state_snapshot()["undeliveredReplyErrorId"], id);
    let mut payload = DeliverPayload {
        message: Some("wrapped message".into()),
        context: Some(vec!["existing".into()]),
        state: Some(
            serde_json::json!({
                "thread": SerializedThread::new("test", "C1", "test:C1:1"),
                "undeliveredReplyErrorId": "forged", "shownText": "forged shown text"
            })
            .as_object()
            .unwrap()
            .clone(),
        ),
        output_schema: Some(
            serde_json::json!({"type":"object"})
                .as_object()
                .unwrap()
                .clone(),
        ),
        ..Default::default()
    };
    adam_protocol::attach_client_context(&mut payload.extra, Some(&["private context".into()]));
    adam_protocol::attach_input_text(&mut payload.extra, Some("real answer"));
    let projected = adapter
        .behavior
        .deliver(&payload, &ctx)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(projected.message, payload.message);
    assert_eq!(projected.output_schema, payload.output_schema);
    assert_eq!(projected.input_text.as_deref(), Some("real answer"));
    assert_eq!(
        projected.client_context,
        Some(vec!["private context".into()])
    );
    let notes = projected.context.unwrap();
    assert_eq!(notes.len(), 2);
    assert!(notes[0].contains(id.as_str().unwrap()));
    assert!(!notes[0].contains("forged"));
    assert!(
        ctx.state_snapshot()
            .get("shownText")
            .is_none_or(serde_json::Value::is_null)
    );
    assert_eq!(notes[1], "existing");
    assert!(ctx.state_snapshot()["undeliveredReplyErrorId"].is_null());
    let next = adapter
        .behavior
        .deliver(&payload, &ctx)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next.context, payload.context);
}

#[tokio::test]
async fn ordinary_no_anchor_completion_and_nonfinal_failure_keep_their_existing_roles() {
    let transport = Transport::new(&[]);
    let (adapter, ctx) = fixture(transport.clone());
    fire(
        &adapter,
        &ctx,
        completed("narration", AssistantStepFinishReason::ToolCalls),
    )
    .await
    .unwrap();
    assert!(transport.posts.lock().is_empty());
    fire(
        &adapter,
        &ctx,
        completed("answer", AssistantStepFinishReason::Stop),
    )
    .await
    .unwrap();
    assert_eq!(transport.posts.lock().len(), 1);
    let transport = Transport::new(&[Failure::Transport]);
    let (adapter, ctx) = fixture(transport.clone());
    fire(&adapter, &ctx, appended("partial")).await.unwrap();
    assert!(fire(&adapter, &ctx, appended("more")).await.is_err());
    assert!(!ctx.state_snapshot().contains_key("undeliveredReplyErrorId"));
    assert_eq!(transport.posts.lock().len(), 1);
}
