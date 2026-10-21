//! Native Linq messaging adapter. Provider contracts are sourced from the integrity-verified
//! @linqapp/chat-sdk-adapter 0.5.1 and @linqapp/sdk 0.47.1 pinned by Eve.
//! Legacy flat-forwarder payloads remain an explicit compatibility path.

pub mod adapter;
pub mod client;
mod format;
mod provider;
mod reactions;
pub mod verify;

pub use adapter::*;
pub use client::*;
pub use verify::*;

pub type BoxError = Box<dyn std::error::Error + Send + Sync>;
#[cfg(test)]
mod client_tests;
#[cfg(test)]
mod reaction_tests;
#[cfg(test)]
mod wire_tests;
