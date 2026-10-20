//! `adam-chat-adapter-linq`: a [`ChatAdapter`](adam_chat_adapter::ChatAdapter) for Linq-powered
//! iMessage and SMS (`@linqapp/chat-sdk-adapter`, as used by `public/channels/linq/linqChannel.ts`).
//!
//! eve vendors `@linqapp/chat-sdk-adapter`'s TypeScript declarations from `node_modules` at build
//! time rather than checking them into the repo (see `adam-chat-adapter`'s module docs for the
//! same situation with `chat` itself), and the Linq REST API is not publicly documented, so the
//! exact wire shape of `createLinqAdapter`'s outbound HTTP calls is reconstructed rather than
//! copied: this crate implements the *observable* contract eve's channel code depends on
//! (`LinqAdapterConfig{ credentials, webhookVerifier, baseURL }`, `LinqCredentials{ apiKey,
//! signingSecret }`, a `markRead(threadId, messageId)` method beyond the base `Adapter`
//! interface, webhook signature verification, and inbound message parsing) against a
//! best-effort REST client, so the crate compiles, verifies webhooks correctly, and is fully
//! testable against a mock server (`wiremock`). If the real API differs in field names or
//! endpoints, only [`client`] needs to change — the adapter/channel contract above it is stable.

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
