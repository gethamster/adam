use super::*;
use std::collections::{BTreeSet, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_channel::next_prompt::{PromptViewEntry, bind_prompt_view};
use adam_chat_adapter::adapter::{ChatAdapterError, ChatResult, RawMessage};
use adam_chat_adapter::message::Message;
use adam_chat_adapter::test_adapter::TestAdapter;
use adam_chat_adapter::thread::ThreadInfo;
use parking_lot::Mutex;
use serde_json::json;

#[derive(Clone, Copy)]
enum PostResult {
    Accepted,
    NotImplemented,
    LostAcknowledgement,
    MissingId,
}
struct Adapter {
    inner: TestAdapter,
    results: Mutex<VecDeque<PostResult>>,
    posts: AtomicUsize,
    edit_error: Mutex<Option<bool>>,
    edits: AtomicUsize,
}
impl Adapter {
    fn new(results: impl IntoIterator<Item = PostResult>) -> Arc<Self> {
        Arc::new(Self {
            inner: TestAdapter::new("test"),
            results: Mutex::new(results.into_iter().collect()),
            posts: AtomicUsize::new(0),
            edit_error: Mutex::new(None),
            edits: AtomicUsize::new(0),
        })
    }
}
#[async_trait::async_trait]
impl ChatAdapter for Adapter {
    fn name(&self) -> &str {
        "test"
    }
    fn user_name(&self) -> &str {
        "bot"
    }
    async fn handle_webhook(
        &self,
        request: ChannelRequest,
        options: AdapterWebhookOptions,
    ) -> ChatResult<ChannelResponse> {
        self.inner.handle_webhook(request, options).await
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
        self.posts.fetch_add(1, Ordering::SeqCst);
        let result = self
            .results
            .lock()
            .pop_front()
            .unwrap_or(PostResult::Accepted);
        if matches!(result, PostResult::NotImplemented) {
            return Err(ChatAdapterError::NotImplemented {
                feature: "postMessage",
            });
        }
        let mut posted = self.inner.post_message(id, message).await?;
        match result {
            PostResult::LostAcknowledgement => {
                Err(ChatAdapterError::Other("reply lost after commit".into()))
            }
            PostResult::MissingId => {
                posted.id.clear();
                Ok(posted)
            }
            _ => Ok(posted),
        }
    }
    async fn edit_message(
        &self,
        thread: &str,
        id: &str,
        message: AdapterPostableMessage,
    ) -> ChatResult<RawMessage> {
        self.edits.fetch_add(1, Ordering::SeqCst);
        match *self.edit_error.lock() {
            Some(true) => {
                return Err(ChatAdapterError::NotImplemented {
                    feature: "editMessage",
                });
            }
            Some(false) => return Err(ChatAdapterError::Other("edit outcome unknown".into())),
            None => {}
        }
        self.inner.edit_message(thread, id, message).await
    }
}
fn row(id: &str, owner: &str, sequence: u64) -> PromptViewEntry {
    PromptViewEntry {
        request: serde_json::from_value(json!({"kind":"question","requestId":id,"prompt":id,
            "options":[{"id":"yes","label":"Yes"}],
            "action":{"kind":"tool-call","callId":id,"toolName":"ask","input":{}}}))
        .unwrap(),
        owner_key: owner.into(),
        event: Some(PromptEventCoordinates {
            sequence,
            step_index: 0,
            turn_id: format!("turn_{sequence}"),
        }),
    }
}
fn channel(adapter: Arc<Adapter>) -> ChannelContext<ChatSdkChannelContext> {
    let thread =
        Thread::from_serialized(adapter, &SerializedThread::new("test", "channel", "thread"));
    let state = Arc::new(Mutex::new(serde_json::Map::new()));
    let ctx = adam_context::share(adam_context::ContextContainer::new());
    ChannelContext {
        channel: Arc::new(ChatSdkChannelContext {
            bot: Chat::new(ChatConfig {
                user_name: "bot".into(),
                adapters: BTreeMap::new(),
                state: Arc::new(adam_chat_adapter::memory_state::MemoryState::new()),
                concurrency: adam_chat_adapter::chat::Concurrency::Sequential,
            }),
            thread: Some(thread),
            state: state.clone(),
            streaming: false,
            streaming_edit_interval_ms: 0,
        }),
        state,
        session: adam_channel::build_session_handle(ctx.clone()),
        ctx,
    }
}
fn bind(channel: &ChannelContext<ChatSdkChannelContext>, rows: Vec<PromptViewEntry>) {
    bind_prompt_view(
        &mut channel.ctx.lock(),
        rows,
        BTreeSet::new(),
        BTreeMap::new(),
    )
    .unwrap();
}

fn session_context(
    channel: &ChannelContext<ChatSdkChannelContext>,
) -> Arc<dyn adam_definitions::SessionContext> {
    use adam_context::keys::{AUTH_KEY, SESSION_ID_KEY, SESSION_KEY, Session};
    let mut ctx = channel.ctx.lock();
    ctx.set(&SESSION_ID_KEY, "parent".into());
    ctx.set(&AUTH_KEY, None);
    ctx.set(
        &SESSION_KEY,
        Session {
            auth: Default::default(),
            parent: None,
            session_id: "parent".into(),
            turn: adam_protocol::SessionTurn {
                id: "turn_1".into(),
                sequence: 1,
            },
        },
    );
    Arc::new(adam_context::callback_context::build_callback_context_from(&*ctx).unwrap())
}
fn resolved_a() -> adam_protocol::InputResolvedData {
    serde_json::from_value(
        json!({"resolutions":[{"kind":"question","outcome":"answered","requestId":"a"}],
        "sequence":1,"stepIndex":0,"turnId":"turn_1"}),
    )
    .unwrap()
}

#[tokio::test]
async fn chat_posts_one_native_head_and_keeps_acknowledgements_through_state_roundtrip() {
    let adapter = Adapter::new([]);
    let channel = channel(adapter.clone());
    bind(
        &channel,
        vec![row("a", "owner-a", 1), row("b", "owner-b", 2)],
    );
    let events = default_events(DEFAULT_INPUT_ACTION_PREFIX.into(), false, 0);
    let requested = events.input_requested.as_ref().unwrap();
    let session = session_context(&channel);
    // The raw event array cannot override the native head: only B is in this event.
    requested(
        InputRequestedData {
            requests: vec![row("b", "owner-b", 2).request],
            sequence: 2,
            step_index: 0,
            turn_id: "turn_2".into(),
        },
        channel.clone(),
        session.clone(),
    )
    .await
    .unwrap();
    channel
        .channel
        .update_state(|state| state.pending_tool_call_message = Some("working".into()));
    refresh_prompts(&channel, DEFAULT_INPUT_ACTION_PREFIX)
        .await
        .unwrap();
    assert_eq!(adapter.posts.load(Ordering::SeqCst), 1);
    let first = serde_json::to_string(&adapter.inner.posted()[0].message).unwrap();
    assert!(!first.contains("owner"));
    assert!(first.contains("eve_input:a:yes"));
    assert!(!first.contains("eve_input:b:yes"));
    let card = channel.channel.state_snapshot().prompt_cards["owner-a"].clone();
    assert!(!card.message_id.is_empty());
    bind(&channel, vec![row("b", "owner-b", 2)]);
    (events.input_resolved.as_ref().unwrap())(resolved_a(), channel.clone(), session.clone())
        .await
        .unwrap();
    assert_eq!(adapter.posts.load(Ordering::SeqCst), 2);
    assert_eq!(
        adapter.inner.edited()[0].message,
        AdapterPostableMessage::markdown("a")
    );
    // Same ID under a new native owner has a separate acknowledged card.
    bind(&channel, vec![row("a", "replacement-a", 3)]);
    refresh_prompts(&channel, DEFAULT_INPUT_ACTION_PREFIX)
        .await
        .unwrap();
    let edits_before_replay = adapter.edits.load(Ordering::SeqCst);
    (events.input_resolved.as_ref().unwrap())(resolved_a(), channel.clone(), session)
        .await
        .unwrap();
    assert!(
        channel
            .channel
            .state_snapshot()
            .prompt_cards
            .contains_key("replacement-a")
    );
    assert_eq!(adapter.edits.load(Ordering::SeqCst), edits_before_replay);
}

#[tokio::test]
async fn chat_retries_only_definite_no_send_and_holds_committed_unknown_or_missing_acknowledgements()
 {
    for result in [
        PostResult::Accepted,
        PostResult::NotImplemented,
        PostResult::LostAcknowledgement,
        PostResult::MissingId,
    ] {
        let adapter = Adapter::new([result]);
        let channel = channel(adapter.clone());
        bind(&channel, vec![row("a", "owner-a", 1)]);
        let first = refresh_prompts(&channel, DEFAULT_INPUT_ACTION_PREFIX).await;
        assert_eq!(
            first.is_err(),
            matches!(
                result,
                PostResult::LostAcknowledgement | PostResult::MissingId
            )
        );
        refresh_prompts(&channel, DEFAULT_INPUT_ACTION_PREFIX)
            .await
            .unwrap();
        assert_eq!(
            adapter.posts.load(Ordering::SeqCst),
            if matches!(result, PostResult::NotImplemented) {
                2
            } else {
                1
            }
        );
        if matches!(
            result,
            PostResult::LostAcknowledgement | PostResult::MissingId
        ) {
            assert!(channel.channel.state_snapshot().prompt_cards.is_empty());
            let mut budget = row("budget", "budget-owner", 2);
            budget.request.kind = adam_protocol::InputRequestKind::SessionLimit;
            bind(&channel, vec![row("a", "owner-a", 1), budget]);
            refresh_prompts(&channel, DEFAULT_INPUT_ACTION_PREFIX)
                .await
                .unwrap();
            bind(&channel, vec![row("a", "owner-a", 1)]);
            refresh_prompts(&channel, DEFAULT_INPUT_ACTION_PREFIX)
                .await
                .unwrap();
            assert_eq!(adapter.posts.load(Ordering::SeqCst), 2);
        }
    }
}

#[tokio::test]
async fn chat_unknown_card_edits_keep_bookkeeping_and_unsupported_edits_disable_further_attempts() {
    for unsupported in [false, true] {
        let adapter = Adapter::new([]);
        let channel = channel(adapter.clone());
        bind(&channel, vec![row("a", "owner-a", 1)]);
        refresh_prompts(&channel, DEFAULT_INPUT_ACTION_PREFIX)
            .await
            .unwrap();
        *adapter.edit_error.lock() = Some(unsupported);
        let result = retire_prompt_cards(&channel.channel, |_, _| true).await;
        assert_eq!(result.is_err(), !unsupported);
        assert!(
            channel
                .channel
                .state_snapshot()
                .prompt_cards
                .contains_key("owner-a")
        );
        refresh_prompts(&channel, DEFAULT_INPUT_ACTION_PREFIX)
            .await
            .unwrap();
        assert_eq!(adapter.posts.load(Ordering::SeqCst), 1);
        if unsupported {
            retire_prompt_cards(&channel.channel, |_, _| true)
                .await
                .unwrap();
            assert_eq!(adapter.edits.load(Ordering::SeqCst), 1);
            assert_eq!(channel.channel.state_snapshot().edit_supported, Some(false));
        } else {
            *adapter.edit_error.lock() = None;
            retire_prompt_cards(&channel.channel, |_, _| true)
                .await
                .unwrap();
            assert!(channel.channel.state_snapshot().prompt_cards.is_empty());
        }
    }
}
