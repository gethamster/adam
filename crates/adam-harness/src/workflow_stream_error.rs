//! `harness/workflow-stream-error.ts`.

use adam_protocol::{JsonObject, JsonValue};
use regex::Regex;
use std::sync::LazyLock;

use crate::error::HarnessError;

/// `Stream (write|close) failed: HTTP <status> (<context>)`.
static WORKFLOW_STREAM_WRITE_ERROR_PATTERN: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^Stream (write|close) failed: HTTP (\d+)(?: \(([^)]*)\))?").unwrap()
});

/// Parses a durable event-stream write failure into structured diagnostics, or `None` when
/// `error` is not such a failure. Walks the cause chain.
pub fn extract_workflow_stream_write_error_details(error: &HarnessError) -> Option<JsonObject> {
    error
        .links()
        .iter()
        .find_map(|link| parse_stream_error_message(&link.message))
}

pub fn is_workflow_stream_write_error(error: &HarnessError) -> bool {
    extract_workflow_stream_write_error_details(error).is_some()
}

fn parse_stream_error_message(message: &str) -> Option<JsonObject> {
    let captures = WORKFLOW_STREAM_WRITE_ERROR_PATTERN.captures(message)?;
    let mut details = JsonObject::new();
    details.insert(
        "operation".into(),
        JsonValue::String(captures.get(1).map(|m| m.as_str()).unwrap_or("").into()),
    );
    if let Some(status) = captures.get(2).and_then(|m| m.as_str().parse::<u64>().ok()) {
        details.insert("statusCode".into(), JsonValue::from(status));
    }
    for segment in captures
        .get(3)
        .map(|m| m.as_str())
        .unwrap_or("")
        .split("; ")
    {
        if let Some(url) = segment.strip_prefix("PUT ") {
            details.insert("url".into(), JsonValue::String(url.into()));
        } else if let Some(id) = segment.strip_prefix("x-vercel-id=") {
            details.insert("vercelId".into(), JsonValue::String(id.into()));
        } else if let Some(code) = segment.strip_prefix("x-vercel-error=") {
            details.insert("vercelError".into(), JsonValue::String(code.into()));
        }
    }
    Some(details)
}
