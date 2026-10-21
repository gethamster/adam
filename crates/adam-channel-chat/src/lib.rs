//! `adam-channel-chat`: the generic Chat SDK channel on top of `adam-chat-adapter`
//! (`public/channels/chat-sdk/*`).
//!
//! [`chat_channel`] builds a `define_channel` instance that mounts one webhook route per
//! registered [`adam_chat_adapter::ChatAdapter`], streams assistant output back by posting and
//! editing a message, renders human-in-the-loop prompts as cards with buttons, and posts
//! connection-authorization prompts and their outcomes. Any default event handler can be
//! overridden per channel.

pub mod audience;
pub mod authorization;
pub mod channel;
mod message_restoration;
pub mod message_to_user_content;
pub mod not_implemented;
pub mod reply_context;

pub use audience::*;
pub use authorization::*;
pub use channel::*;
pub use message_to_user_content::*;
pub use not_implemented::*;
pub use reply_context::*;

pub type BoxError = adam_channel::BoxError;
