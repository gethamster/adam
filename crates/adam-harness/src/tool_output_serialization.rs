//! `harness/tool-output-serialization.ts`.

use std::fmt;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ToolOutputSerializationBoundary {
    ActionResult,
    Execute,
    ToModelOutput,
}

/// A tool produced a value that cannot cross a JSON boundary.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolOutputSerializationError {
    pub boundary: ToolOutputSerializationBoundary,
    pub tool_call_id: Option<String>,
    pub tool_name: String,
    pub cause: Option<String>,
}

impl ToolOutputSerializationError {
    pub fn new(
        boundary: ToolOutputSerializationBoundary,
        tool_call_id: Option<&str>,
        tool_name: &str,
        cause: Option<String>,
    ) -> Self {
        Self {
            boundary,
            tool_call_id: tool_call_id.map(str::to_string),
            tool_name: tool_name.to_string(),
            cause,
        }
    }
}

impl fmt::Display for ToolOutputSerializationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let subject = match &self.tool_call_id {
            None => format!("Tool \"{}\"", self.tool_name),
            Some(call_id) => format!("Tool \"{}\" call \"{call_id}\"", self.tool_name),
        };
        let action = match self.boundary {
            ToolOutputSerializationBoundary::Execute => "returned a non-JSON-serializable result",
            ToolOutputSerializationBoundary::ToModelOutput => {
                "returned a non-JSON-serializable model output"
            }
            ToolOutputSerializationBoundary::ActionResult => {
                "produced a non-JSON-serializable action result"
            }
        };
        let detail = match &self.cause {
            Some(cause) if !cause.is_empty() => format!(" {cause}"),
            _ => String::new(),
        };
        write!(f, "{subject} {action}.{detail}")
    }
}

impl std::error::Error for ToolOutputSerializationError {}

/// Runs `f`, wrapping any failure as a serialization error at `boundary`.
pub fn with_tool_output_serialization_error<T>(
    boundary: ToolOutputSerializationBoundary,
    tool_call_id: Option<&str>,
    tool_name: &str,
    f: impl FnOnce() -> Result<T, String>,
) -> Result<T, ToolOutputSerializationError> {
    f().map_err(|cause| {
        ToolOutputSerializationError::new(boundary, tool_call_id, tool_name, Some(cause))
    })
}
