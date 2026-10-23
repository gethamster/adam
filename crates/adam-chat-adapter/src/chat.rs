//! The `Chat` runtime: adapter registry, event-handler registration, and inbound-message
//! dispatch (`chat`'s `Chat` class and `ChatConfig`).
//!
//! [`Chat::process_message`] is a direct port of the real `chat` package's
//! `dispatchToHandlersWithSignal` (`packages/chat/src/chat.ts`, cloned read-only from
//! `github.com/vercel/chat` to verify this port): an **exclusive priority cascade**, not an
//! independent fan-out. See that method's doc comment for the exact tier order.

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;

use futures::future::BoxFuture;
use parking_lot::Mutex;
use regex::Regex;

use adam_channel::http::{ChannelRequest, ChannelResponse};

use crate::BoxError;
use crate::adapter::{ActionEvent, ChatAdapter, ChatResult, WebhookOptions};
use crate::message::Message;
use crate::reaction::ReactionEvent;
use crate::state::StateAdapter;
use crate::thread::Thread;
mod reactions;

/// Whether inbound webhook handlers (and therefore dispatched message handlers) may overlap.
/// `chat`'s `ChatConfig.concurrency`.
/// Pattern/catch-all callbacks for one message always await in registration order.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Concurrency {
    #[default]
    Sequential,
    Concurrent,
}

/// Configuration for [`Chat::new`] (`chat`'s `ChatConfig`).
pub struct ChatConfig {
    pub user_name: String,
    pub adapters: BTreeMap<String, Arc<dyn ChatAdapter>>,
    pub state: Arc<dyn StateAdapter>,
    pub concurrency: Concurrency,
}

type MessageHandler =
    Arc<dyn Fn(Thread, Message) -> BoxFuture<'static, Result<(), BoxError>> + Send + Sync>;

enum MessageDispatch {
    Configured(Vec<BoxFuture<'static, Result<(), BoxError>>>),
    OrderedPatterns(Vec<MessageHandler>),
}
type ActionHandler =
    Arc<dyn Fn(ActionEvent) -> BoxFuture<'static, Result<(), BoxError>> + Send + Sync>;

type ReactionHandler =
    Arc<dyn Fn(ReactionEvent) -> BoxFuture<'static, Result<(), BoxError>> + Send + Sync>;

#[derive(Default)]
struct ChatHandlers {
    on_new_mention: Vec<MessageHandler>,
    on_subscribed_message: Vec<MessageHandler>,
    on_direct_message: Vec<MessageHandler>,
    on_new_message: Vec<(Option<Regex>, MessageHandler)>,
    on_action: Vec<ActionHandler>,
    on_reaction: Vec<(Option<Vec<String>>, ReactionHandler)>,
}

pub(crate) struct ChatInner {
    pub(crate) config: ChatConfig,
    pub(crate) streaming_options: crate::TextStreamOptions,
    handlers: Mutex<ChatHandlers>,
    initialized: Mutex<std::collections::HashSet<String>>,
}

/// The Chat SDK runtime: adapter registry, event-handler registration, and inbound dispatch
/// (`chat`'s `Chat<TAdapters>`). Cheaply cloneable; every clone shares the same registry and
/// registered handlers.
#[derive(Clone)]
pub struct Chat {
    pub(crate) inner: Arc<ChatInner>,
}

/// The handle passed to [`ChatAdapter::initialize`] (`chat`'s `ChatInstance`). Functionally the
/// same runtime object as [`Chat`] — eve types it narrower for adapter-facing API surface
/// control, which Rust's trait-object boundary already provides.
pub type ChatInstance = Chat;

#[derive(Clone)]
struct ReceivingAdapter {
    owner: std::sync::Weak<ChatInner>,
    name: String,
    adapter: Arc<dyn ChatAdapter>,
}
tokio::task_local! { static RECEIVING_ADAPTER: ReceivingAdapter; }

impl Chat {
    pub fn new(config: ChatConfig) -> Self {
        Self::new_with_streaming_options(config, crate::TextStreamOptions::default())
    }

    /// Creates an immutable owner configuration. These defaults are never serialized into threads.
    pub fn new_with_streaming_options(
        config: ChatConfig,
        streaming_options: crate::TextStreamOptions,
    ) -> Self {
        Self {
            inner: Arc::new(ChatInner {
                config,
                streaming_options,
                handlers: Mutex::new(ChatHandlers::default()),
                initialized: Mutex::new(std::collections::HashSet::new()),
            }),
        }
    }

    pub fn user_name(&self) -> &str {
        &self.inner.config.user_name
    }

    pub fn adapter_names(&self) -> Vec<String> {
        self.inner.config.adapters.keys().cloned().collect()
    }

    /// `bot.getAdapter(name)`.
    pub fn get_adapter(&self, name: &str) -> Arc<dyn ChatAdapter> {
        self.inner
            .config
            .adapters
            .get(name)
            .unwrap_or_else(|| panic!("Chat SDK adapter {name:?} is not registered."))
            .clone()
    }

    pub fn try_get_adapter(&self, name: &str) -> Option<Arc<dyn ChatAdapter>> {
        self.inner.config.adapters.get(name).cloned()
    }

    /// Resolve the exact receiving registration, never another instance with the same name.
    /// Direct adapter entry points are supported only when their registration is unambiguous.
    pub fn receiving_adapter(
        &self,
        candidate: &dyn ChatAdapter,
    ) -> Option<(String, Arc<dyn ChatAdapter>)> {
        if let Ok(binding) = RECEIVING_ADAPTER.try_with(Clone::clone) {
            return (binding
                .owner
                .upgrade()
                .is_some_and(|owner| Arc::ptr_eq(&owner, &self.inner))
                && std::ptr::addr_eq(Arc::as_ptr(&binding.adapter), candidate))
            .then_some((binding.name, binding.adapter));
        }
        let mut matches = self
            .inner
            .config
            .adapters
            .iter()
            .filter(|(_, adapter)| std::ptr::addr_eq(Arc::as_ptr(adapter), candidate));
        let (name, adapter) = matches.next()?;
        if matches.next().is_some() {
            return None;
        }
        Some((name.clone(), adapter.clone()))
    }

    fn thread_registration(&self, adapter: &Arc<dyn ChatAdapter>) -> String {
        if let Some((name, _)) = self.receiving_adapter(adapter.as_ref()) {
            return name;
        }
        if self
            .inner
            .config
            .adapters
            .get(adapter.name())
            .is_some_and(|registered| Arc::ptr_eq(registered, adapter))
        {
            return adapter.name().into();
        }
        // Explicit process_message calls retain their own registered adapter. An unrelated
        // task-local receiving scope can never supply a registration to that direct path.
        self.inner
            .config
            .adapters
            .iter()
            .find(|(_, registered)| Arc::ptr_eq(registered, adapter))
            .map(|(name, _)| name.clone())
            .unwrap_or_else(|| adapter.name().into())
    }

    /// `bot.getState()`.
    pub fn get_state(&self) -> Arc<dyn StateAdapter> {
        self.inner.config.state.clone()
    }

    pub fn on_new_mention<F, Fut>(&self, handler: F)
    where
        F: Fn(Thread, Message) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), BoxError>> + Send + 'static,
    {
        self.inner
            .handlers
            .lock()
            .on_new_mention
            .push(Arc::new(move |thread, message| {
                Box::pin(handler(thread, message))
            }));
    }

    pub fn on_subscribed_message<F, Fut>(&self, handler: F)
    where
        F: Fn(Thread, Message) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), BoxError>> + Send + 'static,
    {
        self.inner
            .handlers
            .lock()
            .on_subscribed_message
            .push(Arc::new(move |thread, message| {
                Box::pin(handler(thread, message))
            }));
    }

    pub fn on_direct_message<F, Fut>(&self, handler: F)
    where
        F: Fn(Thread, Message) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), BoxError>> + Send + 'static,
    {
        self.inner
            .handlers
            .lock()
            .on_direct_message
            .push(Arc::new(move |thread, message| {
                Box::pin(handler(thread, message))
            }));
    }

    pub fn on_new_message<F, Fut>(&self, pattern: Regex, handler: F)
    where
        F: Fn(Thread, Message) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), BoxError>> + Send + 'static,
    {
        self.inner.handlers.lock().on_new_message.push((
            Some(pattern),
            Arc::new(move |thread, message| Box::pin(handler(thread, message))),
        ));
    }

    /// Receives every message reaching new-message routing, including attachment-only messages
    /// with empty text (`vercel/chat#1035`). Runs alongside matching patterns in registration
    /// order; direct messages, subscriptions and mentions retain their higher priority.
    pub fn on_any_new_message<F, Fut>(&self, handler: F)
    where
        F: Fn(Thread, Message) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), BoxError>> + Send + 'static,
    {
        self.inner.handlers.lock().on_new_message.push((
            None,
            Arc::new(move |thread, message| Box::pin(handler(thread, message))),
        ));
    }

    pub fn on_action<F, Fut>(&self, handler: F)
    where
        F: Fn(ActionEvent) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), BoxError>> + Send + 'static,
    {
        self.inner
            .handlers
            .lock()
            .on_action
            .push(Arc::new(move |event| Box::pin(handler(event))));
    }

    fn build_thread(
        &self,
        adapter: &Arc<dyn ChatAdapter>,
        thread_id: &str,
        message: &Message,
    ) -> Thread {
        let serialized = crate::SerializedThread {
            type_marker: crate::SERIALIZED_THREAD_TYPE.into(),
            adapter_name: self.thread_registration(adapter),
            id: thread_id.into(),
            channel_id: adapter.channel_id_from_thread_id(thread_id),
            channel_visibility: adapter.get_channel_visibility(Some(thread_id)),
            is_dm: adapter.is_dm(Some(thread_id)),
            current_message: Some(message.clone()),
        };
        self.restore_thread_with_adapter(adapter.clone(), &serialized)
            .unwrap_or_else(|_| Thread::from_serialized(adapter.clone(), &serialized))
    }

    /// `chat.processMessage(adapter, threadId, message, options)` →
    /// `dispatchToHandlersWithSignal`: an exclusive priority cascade, verified against the real
    /// `chat` package's `chat.ts` (`packages/chat/src/chat.ts`, cloned read-only for this port).
    ///
    /// In order, the **first** matching tier fires and the rest are skipped:
    /// 1. `on_direct_message`, if the thread is a DM and at least one handler is registered.
    /// 2. `on_subscribed_message`, if the thread is subscribed (a DM with no direct-message
    ///    handlers is force-marked `is_mention = true` first, exactly as the real SDK does, but
    ///    still falls through to this tier when subscribed).
    /// 3. `on_new_mention`, if the message is a mention (adapter-reported, force-marked DM
    ///    fallback, or text-heuristic `detect_mention`).
    /// 4. `on_new_message` pattern handlers — every matching pattern fires (not exclusive within
    ///    this tier), awaiting in registration order, unlike tiers 1-3 which are each exclusive.
    pub async fn process_message(
        &self,
        adapter: Arc<dyn ChatAdapter>,
        thread_id: &str,
        mut message: Message,
        _options: &WebhookOptions,
    ) -> Result<(), BoxError> {
        if message.author.is_me {
            return Ok(());
        }
        let has_mention = self.set_mention_flags(&adapter, &mut message);
        let is_subscribed = self.inner.config.state.is_subscribed(thread_id).await?;
        let is_dm = adapter.is_dm(Some(thread_id));
        let thread = self.build_thread(&adapter, thread_id, &message);

        // Snapshot registrations under the synchronous lock; invoke ordered pattern callbacks
        // only after the previous callback completes, without holding a guard across awaits.
        let dispatch = {
            let handlers = self.inner.handlers.lock();
            if is_dm && !handlers.on_direct_message.is_empty() {
                MessageDispatch::Configured(
                    handlers
                        .on_direct_message
                        .iter()
                        .map(|handler| handler(thread.clone(), message.clone()))
                        .collect(),
                )
            } else {
                // DMs without direct-message handlers retain their legacy mention fallback.
                if is_dm {
                    message.is_mention = Some(true);
                }
                if is_subscribed {
                    MessageDispatch::Configured(
                        handlers
                            .on_subscribed_message
                            .iter()
                            .map(|handler| handler(thread.clone(), message.clone()))
                            .collect(),
                    )
                } else if message.is_mention == Some(true)
                    || (has_mention && !handlers.on_new_mention.is_empty())
                {
                    MessageDispatch::Configured(
                        handlers
                            .on_new_mention
                            .iter()
                            .map(|handler| handler(thread.clone(), message.clone()))
                            .collect(),
                    )
                } else {
                    MessageDispatch::OrderedPatterns(
                        handlers
                            .on_new_message
                            .iter()
                            .filter(|(pattern, _)| {
                                pattern.as_ref().is_none_or(|p| p.is_match(&message.text))
                            })
                            .map(|(_, handler)| handler.clone())
                            .collect(),
                    )
                }
            }
        };
        match dispatch {
            MessageDispatch::Configured(tasks) => {
                run_tasks(self.inner.config.concurrency, tasks).await
            }
            MessageDispatch::OrderedPatterns(handlers) => {
                for handler in handlers {
                    handler(thread.clone(), message.clone()).await?;
                }
                Ok(())
            }
        }
    }

    /// `setMentionFlags`: resolves `message.is_mention`, applying the text heuristic only when
    /// the adapter left it unset. Returns whether the message mentions the bot by any signal
    /// (matches eve's `hasMention` return value, used by the mention tier's fallback condition).
    fn set_mention_flags(&self, adapter: &Arc<dyn ChatAdapter>, message: &mut Message) -> bool {
        let resolved = message
            .is_mention
            .unwrap_or_else(|| detect_mention(adapter.as_ref(), &message.text));
        message.is_mention = Some(resolved);
        resolved
    }

    /// `chat.processAction(event, options)`.
    pub async fn process_action(
        &self,
        event: ActionEvent,
        _options: &WebhookOptions,
    ) -> Result<(), BoxError> {
        let tasks: Vec<BoxFuture<'static, Result<(), BoxError>>> = self
            .inner
            .handlers
            .lock()
            .on_action
            .iter()
            .map(|handler| handler(event.clone()))
            .collect();
        run_tasks(self.inner.config.concurrency, tasks).await
    }

    /// `bot.webhooks[adapterName](request, options)`.
    pub async fn webhook(
        &self,
        adapter_name: &str,
        request: ChannelRequest,
        options: WebhookOptions,
    ) -> ChatResult<ChannelResponse> {
        let adapter = self.get_adapter(adapter_name);
        // eve's `new Chat(config)` cannot await `adapter.initialize(this)` from inside a
        // synchronous constructor, so initialization happens lazily instead — idempotently, on
        // the adapter's first webhook dispatch, which is the only place an adapter needs the
        // `ChatInstance` handle before it can call back into `processMessage`/`processAction`.
        let binding = ReceivingAdapter {
            owner: Arc::downgrade(&self.inner),
            name: adapter_name.into(),
            adapter: adapter.clone(),
        };
        RECEIVING_ADAPTER
            .scope(binding, async {
                self.ensure_initialized(adapter_name, &adapter).await?;
                adapter.handle_webhook(request, options).await
            })
            .await
    }

    async fn ensure_initialized(
        &self,
        adapter_name: &str,
        adapter: &Arc<dyn ChatAdapter>,
    ) -> ChatResult<()> {
        {
            if self.inner.initialized.lock().contains(adapter_name) {
                return Ok(());
            }
        }
        adapter.initialize(self.clone()).await?;
        self.inner
            .initialized
            .lock()
            .insert(adapter_name.to_string());
        Ok(())
    }
}

async fn run_tasks(
    concurrency: Concurrency,
    tasks: Vec<BoxFuture<'static, Result<(), BoxError>>>,
) -> Result<(), BoxError> {
    match concurrency {
        Concurrency::Sequential => {
            for task in tasks {
                task.await?;
            }
            Ok(())
        }
        Concurrency::Concurrent => {
            futures::future::try_join_all(tasks).await?;
            Ok(())
        }
    }
}

/// `detectMention`: text-based `@mention` fallback used only when an adapter reports no
/// definitive `Message::is_mention` (verified against the real `chat` package's
/// `Chat.detectMention` in `chat.ts`). Primary check is `@<user_name>`; when the adapter also
/// reports a `bot_user_id`, `@<id>` and Discord's `<@id>` / `<@!id>` forms are checked too. Every
/// check requires a non-word character (or start/end of string) on the relevant side so
/// `@bot-dev` does not match a bot named `bot`.
fn detect_mention(adapter: &dyn ChatAdapter, text: &str) -> bool {
    if has_at_mention(text, adapter.user_name()) {
        return true;
    }
    let Some(bot_user_id) = adapter.bot_user_id() else {
        return false;
    };
    if has_at_mention(text, bot_user_id) {
        return true;
    }
    let lower = text.to_lowercase();
    let id_lower = bot_user_id.to_lowercase();
    lower.contains(&format!("<@{id_lower}>")) || lower.contains(&format!("<@!{id_lower}>"))
}

/// Case-insensitive search for `@name` in `text` where the character before `@` (if any) is not
/// a word character, and the character after `name` (if any) is neither a word character nor a
/// hyphen. `regex`'s RE2-derived engine has no lookaround, so this is a manual scan rather than
/// a direct port of the real SDK's `(?<!\w)@name(?![\w-])` pattern — same match set for the
/// ASCII bot names/ids every adapter in this port uses.
fn has_at_mention(text: &str, name: &str) -> bool {
    if name.is_empty() {
        return false;
    }
    let text_lower = text.to_lowercase();
    let needle = format!("@{}", name.to_lowercase());
    let mut search_from = 0usize;
    while let Some(offset) = text_lower[search_from..].find(&needle) {
        let start = search_from + offset;
        let before_ok = text_lower[..start]
            .chars()
            .next_back()
            .is_none_or(|c| !is_word_char(c));
        let after = start + needle.len();
        let after_ok = text_lower[after..]
            .chars()
            .next()
            .is_none_or(|c| !is_word_char(c) && c != '-');
        if before_ok && after_ok {
            return true;
        }
        search_from = start + 1;
    }
    false
}

fn is_word_char(c: char) -> bool {
    c.is_alphanumeric() || c == '_'
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_adapter::TestAdapter;
    use parking_lot::Mutex as StdMutex;
    use std::collections::BTreeMap;

    fn build_chat() -> (Chat, Arc<TestAdapter>) {
        let adapter = Arc::new(TestAdapter::new("test"));
        let mut adapters: BTreeMap<String, Arc<dyn ChatAdapter>> = BTreeMap::new();
        adapters.insert("test".to_string(), adapter.clone());
        let chat = Chat::new(ChatConfig {
            user_name: "bot".to_string(),
            adapters,
            state: Arc::new(crate::memory_state::MemoryState::new()),
            concurrency: Concurrency::Sequential,
        });
        (chat, adapter)
    }

    fn message(text: &str, is_mention: bool) -> Message {
        Message {
            id: "m1".into(),
            thread_id: "t1".into(),
            text: text.into(),
            is_mention: Some(is_mention),
            ..Default::default()
        }
    }

    /// A message with no adapter-reported mention signal, letting `detect_mention`'s text
    /// heuristic resolve `is_mention` the way a real provider payload usually does.
    fn message_auto(text: &str) -> Message {
        Message {
            id: "m1".into(),
            thread_id: "t1".into(),
            text: text.into(),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn dispatches_a_mention_to_on_new_mention_only() {
        let (chat, adapter) = build_chat();
        let mentions = Arc::new(StdMutex::new(0));
        let subscribed = Arc::new(StdMutex::new(0));
        let m = mentions.clone();
        chat.on_new_mention(move |_thread, _message| {
            *m.lock() += 1;
            async { Ok(()) }
        });
        let s = subscribed.clone();
        chat.on_subscribed_message(move |_thread, _message| {
            *s.lock() += 1;
            async { Ok(()) }
        });

        chat.process_message(
            adapter.clone(),
            "t1",
            message("@bot hi", true),
            &WebhookOptions::default(),
        )
        .await
        .unwrap();

        assert_eq!(*mentions.lock(), 1);
        assert_eq!(*subscribed.lock(), 0);
    }

    #[tokio::test]
    async fn dispatches_a_non_mention_to_on_subscribed_message_once_subscribed() {
        let (chat, adapter) = build_chat();
        chat.get_state().subscribe("t1").await.unwrap();
        let subscribed = Arc::new(StdMutex::new(0));
        let s = subscribed.clone();
        chat.on_subscribed_message(move |_thread, _message| {
            *s.lock() += 1;
            async { Ok(()) }
        });

        chat.process_message(
            adapter.clone(),
            "t1",
            message("follow up", false),
            &WebhookOptions::default(),
        )
        .await
        .unwrap();

        assert_eq!(*subscribed.lock(), 1);
    }

    #[tokio::test]
    async fn on_new_message_fires_for_any_matching_text_regardless_of_subscription() {
        let (chat, adapter) = build_chat();
        let count = Arc::new(StdMutex::new(0));
        let c = count.clone();
        chat.on_new_message(Regex::new(r"[\s\S]*").unwrap(), move |_thread, _message| {
            *c.lock() += 1;
            async { Ok(()) }
        });

        chat.process_message(
            adapter.clone(),
            "group-1",
            message("hello group", false),
            &WebhookOptions::default(),
        )
        .await
        .unwrap();

        assert_eq!(*count.lock(), 1);
    }

    #[tokio::test]
    async fn webhook_lazily_initializes_the_adapter_before_dispatching() {
        use crate::adapter::WebhookOptions;
        use adam_channel::http::ChannelRequest;

        let (chat, _adapter) = build_chat();
        let request = ChannelRequest::new(
            http::Method::POST,
            url::Url::parse("https://example.com/eve/v1/test").unwrap(),
        )
        .with_json_body(&serde_json::json!({ "text": "@bot hi" }));
        let response = chat
            .webhook("test", request, WebhookOptions::default())
            .await
            .unwrap();
        assert_eq!(response.status, http::StatusCode::OK);
    }

    #[tokio::test]
    async fn concurrent_handlers_all_run() {
        let adapter = Arc::new(TestAdapter::new("test"));
        let mut adapters: BTreeMap<String, Arc<dyn ChatAdapter>> = BTreeMap::new();
        adapters.insert("test".to_string(), adapter.clone());
        let chat = Chat::new(ChatConfig {
            user_name: "bot".to_string(),
            adapters,
            state: Arc::new(crate::memory_state::MemoryState::new()),
            concurrency: Concurrency::Concurrent,
        });
        let count = Arc::new(StdMutex::new(0));
        let pattern = Regex::new(".*").unwrap();
        for _ in 0..3 {
            let c = count.clone();
            chat.on_new_message(pattern.clone(), move |_thread, _message| {
                *c.lock() += 1;
                async { Ok(()) }
            });
        }
        chat.process_message(
            adapter,
            "t1",
            message("hi", false),
            &WebhookOptions::default(),
        )
        .await
        .unwrap();
        assert_eq!(*count.lock(), 3);
    }

    // The following are ports of `chat.test.ts`'s dispatch-cascade tests
    // (`packages/chat/src/chat.test.ts`, cloned read-only from `github.com/vercel/chat` to
    // verify this port), adapted to `TestAdapter`/`Chat::process_message`.

    #[tokio::test]
    async fn should_not_call_on_new_mention_for_mentions_in_subscribed_threads() {
        let (chat, adapter) = build_chat();
        let mentions = Arc::new(StdMutex::new(0));
        let subscribed = Arc::new(StdMutex::new(0));
        let m = mentions.clone();
        chat.on_new_mention(move |_thread, _message| {
            *m.lock() += 1;
            async { Ok(()) }
        });
        let s = subscribed.clone();
        chat.on_subscribed_message(move |_thread, _message| {
            *s.lock() += 1;
            async { Ok(()) }
        });

        chat.get_state().subscribe("t1").await.unwrap();

        chat.process_message(
            adapter,
            "t1",
            message_auto("Hey @bot are you there?"),
            &WebhookOptions::default(),
        )
        .await
        .unwrap();

        assert_eq!(*subscribed.lock(), 1);
        assert_eq!(*mentions.lock(), 0);
    }

    #[tokio::test]
    async fn should_call_on_new_mention_only_for_mentions_in_unsubscribed_threads() {
        let (chat, adapter) = build_chat();
        let mentions = Arc::new(StdMutex::new(0));
        let subscribed = Arc::new(StdMutex::new(0));
        let m = mentions.clone();
        chat.on_new_mention(move |_thread, _message| {
            *m.lock() += 1;
            async { Ok(()) }
        });
        let s = subscribed.clone();
        chat.on_subscribed_message(move |_thread, _message| {
            *s.lock() += 1;
            async { Ok(()) }
        });

        chat.process_message(
            adapter,
            "t1",
            message_auto("Hey @bot help me"),
            &WebhookOptions::default(),
        )
        .await
        .unwrap();

        assert_eq!(*mentions.lock(), 1);
        assert_eq!(*subscribed.lock(), 0);
    }

    #[tokio::test]
    async fn should_route_dms_to_direct_message_handler_and_not_on_new_mention() {
        let adapter = Arc::new(TestAdapter::new("test").with_dm(true));
        let mut adapters: BTreeMap<String, Arc<dyn ChatAdapter>> = BTreeMap::new();
        adapters.insert("test".to_string(), adapter.clone());
        let chat = Chat::new(ChatConfig {
            user_name: "bot".to_string(),
            adapters,
            state: Arc::new(crate::memory_state::MemoryState::new()),
            concurrency: Concurrency::Sequential,
        });
        let dms = Arc::new(StdMutex::new(0));
        let mentions = Arc::new(StdMutex::new(0));
        let d = dms.clone();
        chat.on_direct_message(move |_thread, _message| {
            *d.lock() += 1;
            async { Ok(()) }
        });
        let m = mentions.clone();
        chat.on_new_mention(move |_thread, _message| {
            *m.lock() += 1;
            async { Ok(()) }
        });

        chat.process_message(
            adapter,
            "t1",
            message_auto("Hello bot"),
            &WebhookOptions::default(),
        )
        .await
        .unwrap();

        assert_eq!(*dms.lock(), 1);
        assert_eq!(*mentions.lock(), 0);
    }

    #[tokio::test]
    async fn should_fall_through_to_on_new_mention_when_no_dm_handlers_registered() {
        let adapter = Arc::new(TestAdapter::new("test").with_dm(true));
        let mut adapters: BTreeMap<String, Arc<dyn ChatAdapter>> = BTreeMap::new();
        adapters.insert("test".to_string(), adapter.clone());
        let chat = Chat::new(ChatConfig {
            user_name: "bot".to_string(),
            adapters,
            state: Arc::new(crate::memory_state::MemoryState::new()),
            concurrency: Concurrency::Sequential,
        });
        let mentions = Arc::new(StdMutex::new(0));
        let m = mentions.clone();
        chat.on_new_mention(move |_thread, _message| {
            *m.lock() += 1;
            async { Ok(()) }
        });

        chat.process_message(
            adapter,
            "t1",
            message_auto("Hello bot"),
            &WebhookOptions::default(),
        )
        .await
        .unwrap();

        assert_eq!(*mentions.lock(), 1);
    }

    #[tokio::test]
    async fn should_route_subscribed_dm_threads_to_on_direct_message_not_on_subscribed_message() {
        let adapter = Arc::new(TestAdapter::new("test").with_dm(true));
        let mut adapters: BTreeMap<String, Arc<dyn ChatAdapter>> = BTreeMap::new();
        adapters.insert("test".to_string(), adapter.clone());
        let chat = Chat::new(ChatConfig {
            user_name: "bot".to_string(),
            adapters,
            state: Arc::new(crate::memory_state::MemoryState::new()),
            concurrency: Concurrency::Sequential,
        });
        let dms = Arc::new(StdMutex::new(0));
        let subscribed = Arc::new(StdMutex::new(0));
        let d = dms.clone();
        chat.on_direct_message(move |_thread, _message| {
            *d.lock() += 1;
            async { Ok(()) }
        });
        let s = subscribed.clone();
        chat.on_subscribed_message(move |_thread, _message| {
            *s.lock() += 1;
            async { Ok(()) }
        });

        chat.get_state().subscribe("t1").await.unwrap();

        chat.process_message(
            adapter,
            "t1",
            message_auto("Follow up DM"),
            &WebhookOptions::default(),
        )
        .await
        .unwrap();

        assert_eq!(*dms.lock(), 1);
        assert_eq!(*subscribed.lock(), 0);
    }

    #[tokio::test]
    async fn should_not_route_non_dm_mentions_to_direct_message_handler() {
        let (chat, adapter) = build_chat();
        let dms = Arc::new(StdMutex::new(0));
        let mentions = Arc::new(StdMutex::new(0));
        let d = dms.clone();
        chat.on_direct_message(move |_thread, _message| {
            *d.lock() += 1;
            async { Ok(()) }
        });
        let m = mentions.clone();
        chat.on_new_mention(move |_thread, _message| {
            *m.lock() += 1;
            async { Ok(()) }
        });

        chat.process_message(
            adapter,
            "t1",
            message_auto("Hey @bot help"),
            &WebhookOptions::default(),
        )
        .await
        .unwrap();

        assert_eq!(*mentions.lock(), 1);
        assert_eq!(*dms.lock(), 0);
    }

    #[tokio::test]
    async fn should_not_trigger_on_new_mention_when_a_bot_with_a_hyphen_suffixed_name_is_mentioned()
    {
        // @bot-dev should not trigger a bot named "bot".
        let (chat, adapter) = build_chat();
        let mentions = Arc::new(StdMutex::new(0));
        let m = mentions.clone();
        chat.on_new_mention(move |_thread, _message| {
            *m.lock() += 1;
            async { Ok(()) }
        });

        chat.process_message(
            adapter,
            "t1",
            message_auto("Hey @bot-dev help me"),
            &WebhookOptions::default(),
        )
        .await
        .unwrap();

        assert_eq!(*mentions.lock(), 0);
    }

    #[tokio::test]
    async fn should_not_trigger_on_new_mention_when_a_hyphen_suffixed_user_id_is_mentioned() {
        // Bot with ID UBOT123 should not react to @UBOT123-canary.
        let adapter = Arc::new(TestAdapter::new("test").with_bot_user_id("UBOT123"));
        let mut adapters: BTreeMap<String, Arc<dyn ChatAdapter>> = BTreeMap::new();
        adapters.insert("test".to_string(), adapter.clone());
        let chat = Chat::new(ChatConfig {
            user_name: "bot".to_string(),
            adapters,
            state: Arc::new(crate::memory_state::MemoryState::new()),
            concurrency: Concurrency::Sequential,
        });
        let mentions = Arc::new(StdMutex::new(0));
        let m = mentions.clone();
        chat.on_new_mention(move |_thread, _message| {
            *m.lock() += 1;
            async { Ok(()) }
        });

        chat.process_message(
            adapter,
            "t1",
            message_auto("deploy @UBOT123-canary now"),
            &WebhookOptions::default(),
        )
        .await
        .unwrap();

        assert_eq!(*mentions.lock(), 0);
    }

    #[tokio::test]
    async fn mention_handler_receives_a_message_with_is_mention_set_true() {
        let (chat, adapter) = build_chat();
        let received = Arc::new(StdMutex::new(None));
        let r = received.clone();
        chat.on_new_mention(move |_thread, message| {
            *r.lock() = Some(message.is_mention);
            async { Ok(()) }
        });

        chat.process_message(
            adapter,
            "t1",
            message_auto("Hey @bot help me"),
            &WebhookOptions::default(),
        )
        .await
        .unwrap();

        assert_eq!(*received.lock(), Some(Some(true)));
    }

    #[tokio::test]
    async fn pattern_handler_receives_a_message_with_is_mention_set_false_when_not_addressed() {
        let (chat, adapter) = build_chat();
        let received = Arc::new(StdMutex::new(None));
        let r = received.clone();
        chat.on_new_message(Regex::new("help").unwrap(), move |_thread, message| {
            *r.lock() = Some(message.is_mention);
            async { Ok(()) }
        });

        chat.process_message(
            adapter,
            "t1",
            message_auto("I need help"),
            &WebhookOptions::default(),
        )
        .await
        .unwrap();

        assert_eq!(*received.lock(), Some(Some(false)));
    }

    #[test]
    fn detect_mention_ignores_at_signs_inside_emails_and_urls() {
        let adapter = TestAdapter::new("test");
        for text in [
            "jane@bot.com",         // email whose domain starts with the bot name
            "foo.bar@bot.com",      // dotted email local part
            "foo-bar@bot.com",      // hyphenated email local part
            "https://user@bot.com", // URL userinfo
        ] {
            assert!(
                !detect_mention(&adapter, text),
                "expected {text:?} to not be a mention"
            );
        }
    }

    #[test]
    fn detect_mention_still_finds_at_mentions_with_common_surrounding_punctuation() {
        let adapter = TestAdapter::new("test");
        for text in [
            "@bot help",   // at the start
            "hey @bot",    // after a space
            "(@bot)",      // wrapped in parentheses
            "cc:@bot",     // after a colon
            "wait...@bot", // after an ellipsis
        ] {
            assert!(
                detect_mention(&adapter, text),
                "expected {text:?} to be a mention"
            );
        }
    }
}
