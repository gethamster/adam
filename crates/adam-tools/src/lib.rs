//! `adam-tools`: the framework-provided tools (`public/tools/*`, `tools/provided/*`,
//! `tools/framework/*`, `execution/sandbox/*`, `execution/tools/*`, `execution/web-fetch/*`) and
//! the framework source registry the compiler composes at the `framework-default` layer.
//!
//! Tool descriptions and JSON schemas reproduce eve's zod output key for key so compiled
//! manifests stay byte-comparable. The schemas were transcribed by hand from eve's zod
//! definitions following zod 4's `toJSONSchema` emission order (described leaves lead with
//! `description`); `TODO(golden)` marks them for verification against a recorded eve manifest.
//!
//! This crate performs I/O (sandbox commands, HTTP) and reads process configuration; it never
//! runs inside a durable workflow body.
#![allow(clippy::disallowed_methods)]

pub mod connection_input;
pub mod connection_rank;
pub mod connection_result;
pub mod connection_signature;
pub mod connections;
pub mod file_state;
pub mod framework;
pub mod html;
pub mod network_address;
pub mod require_sandbox;
pub mod ripgrep_probe;
pub mod schema;
pub mod shell_quote;
pub mod skill_paths;
pub mod skills;
pub mod tool_label;
pub mod tools;
pub mod truncate_output;
pub mod web_fetch;
pub mod workspace_path;

pub use connections::*;
pub use file_state::*;
pub use framework::*;
pub use require_sandbox::*;
pub use schema::*;
pub use shell_quote::shell_quote;
pub use skill_paths::*;
pub use skills::*;
pub use tool_label::tool_label;
pub use tools::*;
pub use truncate_output::*;

use adam_definitions::tool::ToolError;
use adam_protocol::JsonValue;

/// Deserializes validated tool input, reporting schema drift as an invalid-input error.
pub fn parse_input<T: serde::de::DeserializeOwned>(input: JsonValue) -> Result<T, ToolError> {
    serde_json::from_value(input).map_err(|error| ToolError::InvalidInput(error.to_string()))
}

/// Serializes a tool result.
pub fn to_output<T: serde::Serialize>(value: &T) -> Result<JsonValue, ToolError> {
    serde_json::to_value(value).map_err(ToolError::other)
}

/// True when the process runs under `adam dev` (`isEveDevEnvironment`).
pub fn is_dev_environment() -> bool {
    std::env::var("ADAM_DEV_SERVER").is_ok_and(|value| !value.is_empty())
        || std::env::var("EVE_DEV_SERVER").is_ok_and(|value| !value.is_empty())
}
