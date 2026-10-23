//! Native Notion comment Chat integration. Cached ancestry never authorizes mutations.
mod adapter;
mod client;
mod history;
mod identity;
mod messages;
mod ownership;
mod streaming;
mod types;
mod webhook;

pub use adam_chat_adapter::{
    AdapterPostableMessage, Chat, ChatAdapter, ChatConfig, Concurrency, FetchMessagesOptions,
    MemoryState, ScopedChatTools, TextStreamOptions,
};
pub use adapter::NotionAdapter;
pub use history::{NotionHistoryDirection, NotionHistoryOptions};
pub use types::{NotionAdapterConfig, NotionError, NotionThreadId, normalize_uuid};
