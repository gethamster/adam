//! Framework tools whose execution is a durable workflow (`execution/tools/*`).
//!
//! The tool *definitions* (description, schema, body) live in `adam-tools`; what lives here is
//! the durable side: the run workflow that owns one authored workflow-tool call, its owner
//! protocol, and the small workflows behind `sleep` and `agent_router`.

pub mod agent_router_workflow;
pub mod dynamic_workflow;
pub mod registry;
pub mod sleep_workflow;
pub mod workflow;

pub(crate) mod channel_to;
