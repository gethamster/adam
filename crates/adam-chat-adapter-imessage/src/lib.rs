//! `adam-chat-adapter-imessage`: a [`ChatAdapter`](adam_chat_adapter::ChatAdapter) for
//! Photon-powered iMessage (`@photon-ai/chat-adapter-imessage`, as used by
//! `public/channels/photon/photonIMessageChannel.ts`).
//!
//! Same situation as `adam-chat-adapter-linq` (see that crate's module docs): eve vendors
//! `@photon-ai/chat-adapter-imessage`'s TypeScript declarations from `node_modules` at build
//! time, and the Photon REST API is not publicly documented, so [`client`] is a best-effort,
//! clearly-isolated REST client; the adapter/channel contract (`iMessageCredentialProvider`,
//! webhook secret/verifier, `markRead`, inbound parsing) matches eve's observable usage exactly.

pub mod adapter;
pub mod client;
mod provider;
pub mod verify;

pub use adapter::*;
pub use client::*;
pub use verify::*;

pub type BoxError = Box<dyn std::error::Error + Send + Sync>;
#[cfg(test)]
mod wire_tests;
