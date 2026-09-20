//! Validation of authored `to_model_output` results (`harness/tool-model-output.ts`).

use adam_protocol::{JsonValue, ToolResultContentPart, ToolResultOutput};

use crate::tool_output_serialization::{
    ToolOutputSerializationBoundary, ToolOutputSerializationError,
    with_tool_output_serialization_error,
};

/// Content-part file payloads above this decoded size warn.
const CONTENT_FILE_WARN_BYTES: usize = 3 * 1024 * 1024;
/// File-data tags the AI SDK accepts but eve does not support yet.
const UNSUPPORTED_FILE_DATA_TAGS: [&str; 3] = ["url", "reference", "text"];

/// Validates a tool output as JSON at a serialization boundary, normalizing `undefined` to
/// `null`. JSON values always serialize, so only the boundary bookkeeping remains.
pub fn normalize_tool_json_output(
    _boundary: ToolOutputSerializationBoundary,
    output: Option<JsonValue>,
    _tool_call_id: Option<&str>,
    _tool_name: &str,
) -> JsonValue {
    output.unwrap_or(JsonValue::Null)
}

/// Single funnel for authored `toModelOutput` results: validates the eve-owned
/// `ToolModelOutput` union and returns it in the history shape.
pub fn normalize_tool_model_output(
    output: &JsonValue,
    tool_call_id: Option<&str>,
    tool_name: &str,
) -> Result<ToolResultOutput, ToolOutputSerializationError> {
    with_tool_output_serialization_error(
        ToolOutputSerializationBoundary::ToModelOutput,
        tool_call_id,
        tool_name,
        || {
            assert_supported_file_part_data(output)?;
            let object = output
                .as_object()
                .ok_or_else(|| "Expected an object with a \"type\" discriminator.".to_string())?;
            let kind = object
                .get("type")
                .and_then(JsonValue::as_str)
                .ok_or_else(|| "Expected a \"type\" discriminator.".to_string())?;
            match kind {
                "text" => {
                    let value = object
                        .get("value")
                        .and_then(JsonValue::as_str)
                        .ok_or_else(|| "Expected \"value\" to be a string.".to_string())?;
                    Ok(ToolResultOutput::Text {
                        value: value.to_string(),
                    })
                }
                "json" => Ok(ToolResultOutput::Json {
                    value: object.get("value").cloned().unwrap_or(JsonValue::Null),
                }),
                "content" => {
                    let parts = object
                        .get("value")
                        .and_then(JsonValue::as_array)
                        .ok_or_else(|| "Expected \"value\" to be an array.".to_string())?;
                    if parts.is_empty() {
                        return Err("Expected \"value\" to contain at least one part.".into());
                    }
                    let mut normalized = Vec::with_capacity(parts.len());
                    for part in parts {
                        normalized.push(normalize_content_part(part, tool_name)?);
                    }
                    Ok(ToolResultOutput::Content { value: normalized })
                }
                other => Err(format!("Unexpected tool model output type \"{other}\".")),
            }
        },
    )
}

fn normalize_content_part(
    part: &JsonValue,
    tool_name: &str,
) -> Result<ToolResultContentPart, String> {
    let object = part
        .as_object()
        .ok_or_else(|| "Expected every content part to be an object.".to_string())?;
    match object.get("type").and_then(JsonValue::as_str) {
        Some("text") => {
            let text = object
                .get("text")
                .and_then(JsonValue::as_str)
                .ok_or_else(|| "Expected text part \"text\" to be a string.".to_string())?;
            Ok(ToolResultContentPart::Text {
                text: text.to_string(),
            })
        }
        Some("file") => {
            let data = object
                .get("data")
                .and_then(JsonValue::as_object)
                .ok_or_else(|| "Expected file part \"data\" to be an object.".to_string())?;
            if data.get("type").and_then(JsonValue::as_str) != Some("data") {
                return Err("Expected file part data type \"data\".".into());
            }
            let base64 = data
                .get("data")
                .and_then(JsonValue::as_str)
                .ok_or_else(|| "Expected file part data to be a base64 string.".to_string())?;
            let media_type = object
                .get("mediaType")
                .and_then(JsonValue::as_str)
                .filter(|value| !value.is_empty())
                .ok_or_else(|| {
                    "Expected file part \"mediaType\" to be a non-empty string.".to_string()
                })?;
            let filename = object
                .get("filename")
                .and_then(JsonValue::as_str)
                .map(str::to_string);
            warn_oversized_file_payload(base64, media_type, tool_name);
            Ok(ToolResultContentPart::FileData {
                data: base64.to_string(),
                media_type: media_type.to_string(),
                filename,
            })
        }
        other => Err(format!("Unexpected content part type {other:?}.")),
    }
}

fn assert_supported_file_part_data(output: &JsonValue) -> Result<(), String> {
    let Some(object) = output.as_object() else {
        return Ok(());
    };
    if object.get("type").and_then(JsonValue::as_str) != Some("content") {
        return Ok(());
    }
    let Some(parts) = object.get("value").and_then(JsonValue::as_array) else {
        return Ok(());
    };
    for part in parts {
        let Some(file_part) = part.as_object() else {
            continue;
        };
        if file_part.get("type").and_then(JsonValue::as_str) != Some("file") {
            continue;
        }
        let data = file_part.get("data");
        let tagged_payload = data
            .and_then(JsonValue::as_object)
            .and_then(|d| d.get("data"));
        if is_binary_payload(data) || is_binary_payload(tagged_payload) {
            return Err("Expected file content part data to be a base64 string, received raw bytes. Base64-encode binary payloads before returning them from toModelOutput.".into());
        }
        if let Some(tag) = data
            .and_then(JsonValue::as_object)
            .and_then(|d| d.get("type"))
            .and_then(JsonValue::as_str)
            && UNSUPPORTED_FILE_DATA_TAGS.contains(&tag)
        {
            return Err(format!(
                "File content part data tag \"{tag}\" is not supported yet; only {{ type: \"data\" }} with a base64 string is accepted."
            ));
        }
    }
    Ok(())
}

/// Raw byte arrays reach JSON as arrays of numbers.
fn is_binary_payload(value: Option<&JsonValue>) -> bool {
    value
        .and_then(JsonValue::as_array)
        .is_some_and(|items| !items.is_empty() && items.iter().all(JsonValue::is_u64))
}

fn warn_oversized_file_payload(base64: &str, media_type: &str, tool_name: &str) {
    let estimated_bytes = base64.len() * 3 / 4;
    if estimated_bytes <= CONTENT_FILE_WARN_BYTES {
        return;
    }
    tracing::warn!(
        estimated_bytes,
        media_type,
        tool_name,
        warn_bytes = CONTENT_FILE_WARN_BYTES,
        "content-part file payload exceeds the inline size guideline — it is persisted in history and re-sent on every subsequent model call"
    );
}
