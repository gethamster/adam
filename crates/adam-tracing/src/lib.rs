//! `adam-tracing`: eve's `tracing/*` tier -- OpenTelemetry integration built on
//! [`adam_instrumentation`]'s event bus.
//!
//! This crate owns everything that touches the real OTel SDK: `otel()`/`otel_integration()`
//! definitions, the content-filtering and agent-trace span processors, the local `.adam/traces`
//! store with retention and a reader, exporter presets (OTLP/Datadog/Braintrust), span-contract
//! helpers, and trace-context propagation. It depends on `adam-instrumentation` (never the other
//! way: see that crate's module docs for why the dependency runs in this direction) and must not
//! depend on `adam-runtime`, `adam-host`, or `adam-session`.
//!
//! Module names mirror eve's `tracing/*.ts` files one-to-one.

// OTel span timestamps, the local trace store's retention clock, and the dispatcher's handler
// timeout are all inherently wall-clock: there is no workflow-body replay concern here, since this
// crate never runs inside a durable workflow step. See `crates/adam-harness/src/lib.rs` for the
// same justification.
#![allow(clippy::disallowed_methods)]

pub mod agent_action_instrumentation;
pub mod agent_approval_instrumentation;
pub mod agent_channel_delivery_instrumentation;
pub mod agent_memory_instrumentation;
pub mod agent_otel_attributes;
pub mod agent_otel_content;
pub mod agent_otel_runtime_context;
pub mod agent_otel_session_context;
pub mod agent_otel_usage;
pub mod agent_span_contract;
pub mod agent_span_error;
pub mod agent_span_id_generator;
pub mod agent_span_naming;
pub mod agent_tool_instrumentation;
pub mod agent_trace_context;
pub mod agent_trace_context_codec;
pub mod agent_trace_span_processor;
pub mod agent_trace_state;
pub mod bounded_error;
pub mod channel_audience_context;
pub mod content_attributes;
pub mod content_span_processor;
pub mod conversation_context;
pub mod error_content_context;
pub mod exporters;
pub mod local_trace_reader;
pub mod local_trace_retention;
pub mod local_trace_span_processor;
pub mod local_traces;
pub mod logging;
pub mod otel_declaration;
pub mod otel_registration;
pub mod public_otel;
pub mod sampled_trace;
pub mod span_context;
pub mod span_export_policy;
pub mod suppress_tracing;

pub use agent_action_instrumentation::*;
pub use agent_approval_instrumentation::*;
pub use agent_channel_delivery_instrumentation::*;
pub use agent_memory_instrumentation::*;
pub use agent_otel_attributes::*;
pub use agent_otel_content::*;
pub use agent_otel_runtime_context::*;
pub use agent_otel_session_context::*;
pub use agent_otel_usage::*;
pub use agent_span_contract::*;
pub use agent_span_error::*;
pub use agent_span_id_generator::*;
pub use agent_span_naming::*;
pub use agent_tool_instrumentation::*;
pub use agent_trace_context::*;
pub use agent_trace_context_codec::*;
pub use agent_trace_span_processor::*;
pub use agent_trace_state::*;
pub use bounded_error::*;
pub use channel_audience_context::*;
pub use content_attributes::*;
pub use content_span_processor::*;
pub use conversation_context::*;
pub use error_content_context::*;
pub use exporters::*;
pub use local_trace_reader::*;
pub use local_trace_retention::*;
pub use local_trace_span_processor::*;
pub use local_traces::*;
pub use otel_declaration::*;
pub use otel_registration::*;
pub use public_otel::*;
pub use sampled_trace::*;
pub use span_context::*;
pub use span_export_policy::*;
pub use suppress_tracing::*;
