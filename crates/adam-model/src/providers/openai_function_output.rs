//! Responses function output schemas are registered even for history-loaded tools.
use adam_protocol::{JsonObject, JsonValue, ToolResultOutput};
use serde_json::json;

use crate::ToolSpec;

pub(super) fn schema(tool: &ToolSpec) -> Option<&JsonValue> {
    if !matches!(tool, ToolSpec::Function { .. }) {
        return None;
    }
    tool.provider_options()?
        .get("openai")?
        .get("outputSchema")
        .filter(|value| !value.is_null())
}

pub(super) fn output(
    output: &ToolResultOutput,
    name: &str,
    tools: &[ToolSpec],
    options: Option<&JsonObject>,
) -> JsonValue {
    // Scan the complete executable registry, before eager omission. Hosted tools
    // do not register function output schemas merely by sharing the same name.
    let has_schema = tools
        .iter()
        .any(|tool| tool.name() == name && schema(tool).is_some());
    let text = match output {
        ToolResultOutput::Text { value } if has_schema => {
            serde_json::to_string(value).expect("JSON string")
        }
        ToolResultOutput::ExecutionDenied { reason } => {
            let reason = reason.as_deref().unwrap_or("Tool call execution denied.");
            if has_schema {
                serde_json::to_string(reason).expect("JSON string")
            } else {
                reason.into()
            }
        }
        other => super::convert::openai_tool_result_text(other),
    };
    let cache = (!matches!(output, ToolResultOutput::Content { .. }))
        .then(|| super::convert::provider_option(options, "openai", "promptCacheBreakpoint"))
        .flatten()
        .filter(|value| !value.is_null());
    match cache {
        Some(cache) => json!([{"type":"input_text","text":text,"prompt_cache_breakpoint":cache}]),
        None => json!(text),
    }
}
