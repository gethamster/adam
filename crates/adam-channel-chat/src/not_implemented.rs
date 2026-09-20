//! Re-exports `adam-chat-adapter`'s `is_not_implemented` under this crate too, mirroring eve's
//! `public/channels/chat-sdk/index.ts` re-export so channel authors only need one import.

pub use adam_chat_adapter::{ChatAdapterError, is_not_implemented};
