//! `adam-instrumentation`: eve's `instrumentation/*` and `public/instrumentation/*` tiers.
//!
//! [`lifecycle`] is the wire vocabulary (the `InstrumentationEvent` union), [`dispatch`] is the
//! bounded failure-isolated bus that publishes it to registered providers, and [`provider`] is the
//! authored `define_instrumentation`/`disable_instrumentation` surface an `agent/instrumentation/`
//! file uses. Every other module mirrors one eve file under `instrumentation/` or
//! `public/instrumentation/` one-to-one, named identically so the port is reviewable side by side.
//!
//! This crate never depends on `adam-runtime`, `adam-host`, or `adam-session`: the event bus, the
//! dispatcher, and native-event shaping are pure logic over [`adam_context`]'s ambient scope.

// The dispatcher's per-handler bound (`dispatch::DEFAULT_HANDLER_TIMEOUT_MS`) is inherently
// wall-clock: eve's own `setTimeout`-based race has no deterministic equivalent, and a provider
// handler is untrusted, non-replayed I/O, not a workflow step. See `crates/adam-harness/src/lib.rs`
// for the same justification.
#![allow(clippy::disallowed_methods)]

pub mod channel_delivery;
pub mod content;
pub mod content_policy;
pub mod dispatch;
pub mod lifecycle;
pub mod memory;
pub mod memory_bridge;
pub mod native_events;
pub mod parent_lineage;
pub mod principal_summary;
pub mod provider;
pub mod state;
pub mod telemetry_budget;
pub mod trace_policy;

pub use channel_delivery::*;
pub use content::*;
pub use content_policy::*;
pub use dispatch::*;
pub use lifecycle::*;
pub use memory::*;
pub use memory_bridge::*;
pub use native_events::*;
pub use parent_lineage::*;
pub use principal_summary::*;
pub use provider::*;
pub use state::*;
pub use telemetry_budget::*;
pub use trace_policy::*;
#[cfg(test)]
mod channel_delivery_eve_ports;
#[cfg(test)]
mod content_eve_ports;
#[cfg(test)]
mod lifecycle_eve_ports;
#[cfg(test)]
mod lineage_principal_eve_ports;
#[cfg(test)]
mod state_eve_ports;
