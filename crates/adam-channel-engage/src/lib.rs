//! Engage's shared conversations and work leases connected to Adam's durable sessions.
//!
//! The channel pulls authenticated Board watcher matches; wake requests carry no trusted
//! event data. Engage owns shared task state, while Adam owns agent execution and continuation.

mod channel;
mod client;
mod installation;
mod ledger;
pub mod tools;

pub use channel::{EngageChannelConfig, EngageThread, PrincipalResolver, engage_channel};
pub use client::{BoardClient, EngageError, TaskClaim, TokenSource};
pub use installation::EngageInstallation;
pub use ledger::DeliveryLedger;
