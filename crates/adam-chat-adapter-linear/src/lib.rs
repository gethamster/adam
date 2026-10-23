//! Linear comment/session Chat integration. Issue claims never authorize comment operations.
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
pub use adapter::LinearAdapter;
pub use history::{LinearHistoryDirection, LinearHistoryOptions};
pub use types::{LinearAdapterConfig, LinearError, LinearThreadId};
