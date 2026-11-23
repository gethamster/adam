//! `adam-definitions`: the authored definition surface of adam, as plain Rust data plus a small
//! set of object-safe behavior traits.
//!
//! Every slot module in an agent crate (`agent/agent.rs`, `agent/tools/*.rs`, ...) expands to one
//! `pub fn __adam_default() -> Export`. The build script links those functions into a
//! [`link::LinkedManifest`]; the compiler calls them to freeze static facts into the compiled
//! manifest; the runtime calls them again to obtain behavior.
//!
//! This crate never depends on an async runtime, so the compiler, the build script and the CLI can
//! all use it. Async behavior is expressed with `BoxFuture`s from `futures-core`.

#![allow(clippy::type_complexity, clippy::large_enum_variant)]

pub mod agent;
mod agent_approval;
pub mod agent_session_model;
pub mod approval;
pub mod approval_evaluation;
pub mod approved_call;
pub mod authorization;
pub mod channel;
pub mod connection;
pub mod context;
pub mod delivery;
pub mod durable_callbacks;
pub mod dynamic;
mod dynamic_memo;
pub mod export;
pub mod extension;
pub mod extension_scope;
pub mod extension_scoped_export;
pub mod hook;
pub mod instructions;
pub mod instrumentation;
pub mod link;
pub mod memory;
pub mod sandbox;
pub mod sandbox_filesystem;
pub mod schedule;
pub mod schedule_collection;
pub mod schedule_provider;
pub mod skill;
pub mod source_ref;
pub mod subagent;
pub mod tool;
pub mod tool_result;

pub use agent::*;
pub use approval::*;
pub use authorization::*;
pub use channel::*;
pub use connection::*;
pub use context::*;
pub use delivery::{Delivery, DeliveryBackend, DeliveryReadOptions};
pub use durable_callbacks::*;
pub use dynamic::*;
pub use export::*;
pub use extension::*;
pub use hook::*;
pub use instructions::*;
pub use instrumentation::*;
pub use link::*;
pub use memory::*;
pub use sandbox::*;
pub use schedule::*;
pub use schedule_collection::*;
pub use schedule_provider::*;
pub use skill::*;
pub use source_ref::*;
pub use subagent::*;
pub use tool::*;
pub use tool_result::*;

/// Boxed future used throughout the definition traits.
pub type BoxFuture<'a, T> = futures_core::future::BoxFuture<'a, T>;
/// Boxed stream used for streaming tool output and sandbox I/O.
pub type BoxStream<'a, T> = futures_core::stream::BoxStream<'a, T>;

/// Error type carried by authored callbacks: anything that implements `std::error::Error`.
pub type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

/// Stable string identity stamped on a definition (`stampDefinitionKey`).
///
/// Used to correlate tool results back to their authored definition (`toolResultFrom`) without
/// object identity.
#[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(transparent)]
pub struct DefinitionKey(pub String);

impl DefinitionKey {
    pub fn tool(description: &str) -> Self {
        Self(format!("tool:{description}"))
    }
    pub fn connection(identity: &str) -> Self {
        Self(format!("connection:{identity}"))
    }
    pub fn dynamic(prefix: &str) -> Self {
        Self(prefix.to_string())
    }
}
