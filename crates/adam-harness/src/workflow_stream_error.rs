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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    use crate::error::ErrorShape;

    fn error(message: &str) -> HarnessError {
        HarnessError::message(message)
    }

    fn details(message: &str) -> Option<JsonValue> {
        extract_workflow_stream_write_error_details(&error(message)).map(JsonValue::Object)
    }

    #[test]
    fn parses_status_url_and_vercel_headers_from_the_timeout_signature() {
        assert_eq!(
            details(concat!(
                "Stream write failed: HTTP 504 (PUT https://vercel-workflow.com/api/v2/runs/wrun_x/stream/strm_x_user; ",
                "x-vercel-id=iad1:iad1::jgpkw-1780499981373-7a2add4f423f; ",
                "x-vercel-error=FUNCTION_INVOCATION_TIMEOUT): An error occurred with your deployment",
            )),
            Some(json!({
                "operation": "write",
                "statusCode": 504,
                "url": "https://vercel-workflow.com/api/v2/runs/wrun_x/stream/strm_x_user",
                "vercelId": "iad1:iad1::jgpkw-1780499981373-7a2add4f423f",
                "vercelError": "FUNCTION_INVOCATION_TIMEOUT",
            }))
        );
    }

    #[test]
    fn parses_the_stream_close_variant() {
        assert_eq!(
            details("Stream close failed: HTTP 500 (PUT https://vercel-workflow.com/x): boom"),
            Some(json!({
                "operation": "close",
                "statusCode": 500,
                "url": "https://vercel-workflow.com/x",
            }))
        );
    }

    #[test]
    fn parses_through_a_wrapped_cause_chain() {
        let wrapper = HarnessError::Shape(ErrorShape {
            message: "emit failed".into(),
            cause: Some(Box::new(error(
                "Stream write failed: HTTP 502 (PUT https://vercel-workflow.com/y): bad",
            ))),
            ..Default::default()
        });
        assert_eq!(
            extract_workflow_stream_write_error_details(&wrapper)
                .and_then(|details| details.get("statusCode").cloned()),
            Some(JsonValue::from(502))
        );
    }

    #[test]
    fn returns_operation_only_when_no_request_context_is_present() {
        assert_eq!(
            details("Stream write failed: HTTP 503"),
            Some(json!({"operation": "write", "statusCode": 503}))
        );
    }

    #[test]
    fn returns_none_for_genuine_model_call_errors() {
        assert_eq!(details("model overloaded"), None);
        assert_eq!(
            extract_workflow_stream_write_error_details(&HarnessError::Shape(ErrorShape {
                message: "AI Gateway rejected the model request".into(),
                status_code: Some(504),
                ..Default::default()
            })),
            None
        );
    }

    #[test]
    fn returns_none_for_stream_read_and_fetch_failures() {
        assert_eq!(details("Failed to fetch stream: 504"), None);
    }

    #[test]
    fn is_true_for_a_workflow_stream_write_failure() {
        assert!(is_workflow_stream_write_error(&error(
            "Stream write failed: HTTP 504 (PUT https://x): t"
        )));
    }

    #[test]
    fn is_false_for_a_model_call_error() {
        assert!(!is_workflow_stream_write_error(&error("model overloaded")));
    }
}
