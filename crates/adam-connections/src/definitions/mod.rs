//! The authored connection surface (`public/definitions/connections/*`).

pub mod dynamic;
pub mod mcp;
pub mod openapi;
pub mod protocol;
pub mod tool_call;

#[cfg(test)]
mod definition_eve_tests;

pub use dynamic::define_dynamic_connections;
pub use mcp::define_mcp_client_connection;
pub use openapi::define_openapi_connection;
pub use protocol::{read_connection_protocol, read_stamped_connection_protocol};

pub use adam_definitions::connection::define_interactive_authorization;
