//! `adam-chat-adapter`: the `ChatAdapter` trait replacing the TypeScript `chat` /
//! `@chat-adapter/*` npm family (`packages/eve/scripts/vendor-compiled/chat.mjs` and
//! `@chat-adapter/*`), derived from how `public/channels/chat-sdk/chatSdkChannel.ts` and its
//! tests use that surface: message post/edit/delete, threads, typing, cards, reactions, file
//! attachments, thread/channel lookup, webhook handling, and per-provider event normalization.
//!
//! eve vendors the real package's TypeScript declarations at build time rather than checking
//! them in, so this port reconstructs the surface from usage: every field and method eve's
//! `chat-sdk` channel and the Linq/Photon channels touch is preserved; anything eve never
//! touches (fetch pagination cursors, slash-command parsing, …) is modeled loosely or left as a
//! documented default. See `crates/adam-chat-adapter/README` intent in this module doc for the
//! full reasoning; the module-level docs on each file note eve's usage sites.
//!
//! [`chat::Chat`] is the runtime eve's `chatSdkChannel` builds on: adapters are registered by
//! name, inbound webhooks route to the matching adapter, and the adapter's parsed [`Message`]
//! fans out to whichever handlers eve registered (`on_new_mention`, `on_subscribed_message`,
//! `on_new_message` pattern routes, `on_direct_message`, `on_action`).

pub mod adapter;
pub mod chat;
pub mod memory_state;
pub mod message;
pub mod message_handle;
pub mod postable;
pub mod reaction;
mod restoration;
pub mod scoped_tools;
pub mod state;
pub mod streaming;
pub mod test_adapter;
pub mod thread;
pub mod user;

pub use adapter::*;
pub use chat::*;
pub use memory_state::*;
pub use message::*;
pub use message_handle::*;
pub use postable::*;
pub use reaction::*;
pub use scoped_tools::*;
pub use state::*;
pub use streaming::*;
pub use test_adapter::*;
pub use thread::*;
pub use user::*;

#[cfg(test)]
mod upstream_tests;

/// Error type used across the chat adapter surface.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

#[cfg(test)]
mod restoration_tests;

#[cfg(test)]
mod streaming_tests;

#[cfg(test)]
mod message_handle_tests;

#[cfg(test)]
mod scoped_tools_tests;
