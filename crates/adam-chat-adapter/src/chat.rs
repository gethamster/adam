//! The `Chat` runtime: adapter registry, event-handler registration, and inbound-message
//! dispatch (`chat`'s `Chat` class and `ChatConfig`).
//!
//! `chat`'s real dispatch algorithm is not available to this port (eve vendors `chat`'s type
//! declarations from `node_modules` at build time rather than checking in source — see the
//! module doc on `crate::adapter`), so [`Chat::process_message`] reconstructs it from the
//! evidence in `chatSdkChannel.ts`/`.test.ts` and the Linq/Photon channels: `on_new_mention`
//! fires for an explicitly-addressed message, `on_subscribed_message` fires for a later message
//! on an already-subscribed thread, `on_direct_message` fires whenever the thread is a DM, and
//! `on_new_message(pattern, handler)` fires for every message whose text matches `pattern`
//! regardless of subscription state (the Linq/Photon channels register it as a catch-all for
//! non-DM group routing). These are independent, not mutually exclusive: a single inbound
//! message can satisfy more than one.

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
use crate::state::StateAdapter;
use crate::thread::Thread;

/// Whether inbound webhook handlers (and therefore dispatched message handlers) may overlap.
/// `chat`'s `ChatConfig.concurrency`.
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
type ActionHandler =
    Arc<dyn Fn(ActionEvent) -> BoxFuture<'static, Result<(), BoxError>> + Send + Sync>;

#[derive(Default)]
struct ChatHandlers {
    on_new_mention: Vec<MessageHandler>,
    on_subscribed_message: Vec<MessageHandler>,
    on_direct_message: Vec<MessageHandler>,
    on_new_message: Vec<(Regex, MessageHandler)>,
    on_action: Vec<ActionHandler>,
}

struct ChatInner {
    config: ChatConfig,
    handlers: Mutex<ChatHandlers>,
    initialized: Mutex<std::collections::HashSet<String>>,
}

/// The Chat SDK runtime: adapter registry, event-handler registration, and inbound dispatch
/// (`chat`'s `Chat<TAdapters>`). Cheaply cloneable; every clone shares the same registry and
/// registered handlers.
#[derive(Clone)]
pub struct Chat {
    inner: Arc<ChatInner>,
}

/// The handle passed to [`ChatAdapter::initialize`] (`chat`'s `ChatInstance`). Functionally the
/// same runtime object as [`Chat`] — eve types it narrower for adapter-facing API surface
/// control, which Rust's trait-object boundary already provides.
pub type ChatInstance = Chat;

impl Chat {
    pub fn new(config: ChatConfig) -> Self {
        Self {
            inner: Arc::new(ChatInner {
                config,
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
            pattern,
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
        Thread {
            adapter: adapter.clone(),
            id: thread_id.to_string(),
            channel_id: adapter.channel_id_from_thread_id(thread_id),
            channel_visibility: adapter.get_channel_visibility(Some(thread_id)),
            is_dm: adapter.is_dm(Some(thread_id)),
            current_message: Some(message.clone()),
        }
    }

    /// `chat.processMessage(adapter, threadId, message, options)`: fans the inbound message out
    /// to every handler whose predicate matches (see the module doc for the dispatch policy).
    pub async fn process_message(
        &self,
        adapter: Arc<dyn ChatAdapter>,
        thread_id: &str,
        message: Message,
        _options: &WebhookOptions,
    ) -> Result<(), BoxError> {
        let thread = self.build_thread(&adapter, thread_id, &message);
        let is_subscribed = self.inner.config.state.is_subscribed(thread_id).await?;

        let mut tasks: Vec<BoxFuture<'static, Result<(), BoxError>>> = Vec::new();
        {
            let handlers = self.inner.handlers.lock();
            if thread.is_dm {
                for handler in &handlers.on_direct_message {
                    tasks.push(handler(thread.clone(), message.clone()));
                }
            }
            for (pattern, handler) in &handlers.on_new_message {
                if pattern.is_match(&message.text) {
                    tasks.push(handler(thread.clone(), message.clone()));
                }
            }
            if message.is_mention {
                for handler in &handlers.on_new_mention {
                    tasks.push(handler(thread.clone(), message.clone()));
                }
            } else if is_subscribed {
                for handler in &handlers.on_subscribed_message {
                    tasks.push(handler(thread.clone(), message.clone()));
                }
            }
        }
        run_tasks(self.inner.config.concurrency, tasks).await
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
        self.ensure_initialized(adapter_name, &adapter).await?;
        adapter.handle_webhook(request, options).await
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
            is_mention,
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
}
