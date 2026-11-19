//! `adam-instrumentation-runtime`: the process instrumentation runtime.
//!
//! `adam-instrumentation` and `adam-tracing` deliberately sit below the harness/runtime/session
//! tier, so the eve files that compose them with a live session could not be ported there. This
//! crate is exactly those files:
//!
//! | eve file | module |
//! |---|---|
//! | `instrumentation/runtime.ts` | [`runtime`] |
//! | `instrumentation/runtime-global.ts` | [`runtime_global`] |
//! | `instrumentation/session-context.ts` | [`session_context`] |
//! | `instrumentation/session-init.ts` | [`session_init`] |
//! | `instrumentation/runtime-context.ts` | [`runtime_context`] |
//! | `instrumentation/prepare-trace-context.ts` | [`prepare_trace_context`] |
//! | `instrumentation/native-events.ts` (runtime half) | [`native_events`] |
//! | `instrumentation/background-task-runtime.ts` | [`background_task_runtime`] |
//! | `tracing/agent-trace-context-store.ts` | [`agent_trace_context_store`] |
//! | `tracing/agent-invocation-terminal.ts` | [`agent_invocation_terminal`] |
//! | `tracing/agent-invocation-coordinator.ts` | [`agent_invocation_coordinator`] |
//! | `tracing/agent-otel-provider.ts` | [`agent_otel_provider`] |
//! | `tracing/install-instrumentation-runtime.ts` | [`install_instrumentation_runtime()`] |
//! | `tracing/local-instrumentation-runtime.ts` | [`local_instrumentation_runtime`] |
//!
//! [`harness_instrumentation`] and [`session_sink`] are the two adapters eve does not need: eve's
//! harness reads `InstrumentationStepScope` structurally, while adam's harness and session take
//! `adam_harness::HarnessInstrumentation` and `adam_session::SessionEventSinkExtensions` trait
//! objects. [`installer`] is what `crates/adam/src/serve.rs` installs at boot.

// Span timestamps, the instrumentation runtime's own clock reads and the local trace store's
// retention clock are inherently wall-clock; none of this runs inside a replayed workflow body.
// See `crates/adam-harness/src/lib.rs` for the same justification.
#![allow(clippy::disallowed_methods)]

pub mod agent_invocation_coordinator;
pub mod agent_invocation_terminal;
pub mod agent_otel_provider;
pub mod agent_trace_context_store;
pub mod background_task_runtime;
pub mod dev_environment;
pub mod harness_instrumentation;
pub mod install_instrumentation_runtime;
pub mod installer;
pub mod local_instrumentation_runtime;
pub mod native_events;
pub mod prepare_trace_context;
pub mod runtime;
pub mod runtime_context;
pub mod runtime_global;
pub mod session_context;
pub mod session_init;
pub mod session_sink;
mod standalone_tool;

pub use agent_invocation_coordinator::*;
pub use agent_invocation_terminal::*;
pub use agent_otel_provider::*;
pub use agent_trace_context_store::*;
pub use background_task_runtime::*;
pub use dev_environment::*;
pub use harness_instrumentation::*;
pub use install_instrumentation_runtime::*;
pub use installer::*;
pub use local_instrumentation_runtime::*;
pub use native_events::*;
pub use prepare_trace_context::*;
pub use runtime::*;
pub use runtime_context::*;
pub use runtime_global::*;
pub use session_context::*;
pub use session_init::*;
pub use session_sink::*;
#[cfg(test)]
mod runtime_context_eve_ports;
