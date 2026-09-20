//! `adam-workflow`: adam's durable workflow engine.
//!
//! The engine replaces eve's `@workflow/*` World with a Rust-native, replay-based engine that
//! keeps the same durable model: every run owns an append-only, slot-addressed event log
//! (`run_*`, `step_*`, `hook_*`, `wait_*`, `attr_set`), materialized run/step/hook/wait
//! entities, and named per-run byte streams with absolute chunk indices.
//!
//! A workflow body is an ordinary `async fn` over a [`WorkflowCtx`]. Every effect it performs
//! goes through the context (steps, hooks, sleeps, attributes, streams) and is journaled. The
//! executor delivers journal events to the body one at a time in log order, polling the body to
//! quiescence between deliveries, so a body replayed from its log observes exactly the sequence
//! it observed live. Steps run at least once and are memoized by correlation id.
//!
//! Stores implement [`WorldStore`]; [`MemoryStore`] serves tests and development, and
//! [`SqliteStore`] is the durable single-binary default.

// The engine is the layer that implements timers and error journaling: the workspace lint that
// forbids wall-clock sleeps exists to keep them out of workflow bodies, not out of the engine.
#![allow(clippy::disallowed_methods)]
// `WorkflowError` carries the structured error verbatim; boxing it would only obscure the API.
#![allow(clippy::result_large_err)]

pub mod clock;
pub mod ctx;
pub mod engine;
pub mod error;
pub mod executor;
pub mod ids;
pub mod materialize;
pub mod memory_store;
pub mod model;
pub mod registry;
pub mod sqlite_store;
pub mod store;
pub mod streams;
pub mod testing;
pub mod worker;

pub use clock::*;
pub use ctx::*;
pub use engine::*;
pub use error::*;
pub use executor::{ExecutionOutcome, execute_run};
pub use ids::*;
pub use memory_store::MemoryStore;
pub use model::*;
pub use registry::*;
pub use sqlite_store::SqliteStore;
pub use store::*;
pub use streams::*;
pub use worker::*;
