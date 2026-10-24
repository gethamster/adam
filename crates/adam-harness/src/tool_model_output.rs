//! Validation of authored `to_model_output` results (`harness/tool-model-output.ts`).

use adam_protocol::{JsonValue, ToolResultContentPart, ToolResultOutput};

use crate::tool_output_serialization::{
    ToolOutputSerializationBoundary, ToolOutputSerializationError,
    with_tool_output_serialization_error,
};

/// Content-part file payloads above this decoded size warn.
const CONTENT_FILE_WARN_BYTES: usize = 3 * 1024 * 1024;
/// File-data tags the AI SDK accepts but eve does not support yet.
const UNSUPPORTED_FILE_DATA_TAGS: [&str; 1] = ["text"];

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
        .ok_or("Expected every content part to be an object.")?;
    let provider_options = match object.get("providerOptions") {
        None | Some(JsonValue::Null) => None,
        Some(JsonValue::Object(value)) => Some(value.clone()),
        Some(_) => return Err("Expected content part providerOptions to be an object.".into()),
    };
    match object.get("type").and_then(JsonValue::as_str) {
        Some("text") => Ok(ToolResultContentPart::Text {
            text: object
                .get("text")
                .and_then(JsonValue::as_str)
                .ok_or("Expected text part \"text\" to be a string.")?
                .to_owned(),
            provider_options,
        }),
        Some("file") => normalize_file_part(object, provider_options, tool_name),
        other => Err(format!("Unexpected content part type {other:?}.")),
    }
}

fn normalize_file_part(
    object: &adam_protocol::JsonObject,
    provider_options: Option<adam_protocol::JsonObject>,
    tool_name: &str,
) -> Result<ToolResultContentPart, String> {
    let data = object
        .get("data")
        .and_then(JsonValue::as_object)
        .ok_or("Expected file part \"data\" to be an object.")?;
    let media_type = object
        .get("mediaType")
        .and_then(JsonValue::as_str)
        .filter(|mime| !mime.is_empty())
        .ok_or("Expected file part mediaType to be a non-empty string.")?
        .to_owned();
    let filename = object
        .get("filename")
        .and_then(JsonValue::as_str)
        .map(str::to_owned);
    if data.get("type").and_then(JsonValue::as_str) == Some("data") {
        let base64 = data
            .get("data")
            .and_then(JsonValue::as_str)
            .ok_or("Expected file part data to be a base64 string.")?;
        warn_oversized_file_payload(base64, &media_type, tool_name);
        return Ok(ToolResultContentPart::FileData {
            data: base64.to_owned(),
            media_type,
            filename,
            provider_options,
        });
    }
    Ok(ToolResultContentPart::File {
        data: adam_protocol::FileData::Tagged(normalize_file_source(data)?),
        media_type,
        filename,
        provider_options,
    })
}

fn normalize_file_source(
    data: &adam_protocol::JsonObject,
) -> Result<adam_protocol::TaggedFileData, String> {
    match data.get("type").and_then(JsonValue::as_str) {
        Some("reference") => {
            let reference = data
                .get("reference")
                .ok_or("Expected provider reference.")?;
            let valid = reference.as_str().is_some_and(|id| !id.is_empty())
                || reference.as_object().is_some_and(|map| {
                    !map.is_empty()
                        && map.iter().all(|(provider, id)| {
                            !provider.is_empty() && id.as_str().is_some_and(|id| !id.is_empty())
                        })
                });
            if !valid {
                return Err("Expected a non-empty provider reference string or map of provider reference strings.".into());
            }
            Ok(adam_protocol::TaggedFileData::Reference {
                reference: reference.clone(),
            })
        }
        Some("url") => {
            let url = data
                .get("url")
                .and_then(JsonValue::as_str)
                .filter(|value| url::Url::parse(value).is_ok())
                .ok_or("Expected file part URL to be a valid URL string.")?;
            Ok(adam_protocol::TaggedFileData::Url {
                url: url.to_owned(),
            })
        }
        _ => Err("Expected file part data type data, url, or reference.".into()),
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
                "File content part data tag \"{tag}\" is not supported yet; use data, url, or reference sources."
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn normalize(output: JsonValue) -> Result<ToolResultOutput, ToolOutputSerializationError> {
        normalize_tool_model_output(&output, Some("call_1"), "screenshot")
    }

    #[test]
    fn provider_references_survive_normalization_and_durable_serialization() {
        for reference in [
            json!("file-123"),
            json!({"anthropic":"file-123","google":"files/456"}),
        ] {
            let output = json!({"type":"content","value":[{"type":"file","data":{"type":"reference","reference":reference},"mediaType":"application/pdf","filename":"report.pdf"}]});
            let authored = adam_definitions::tool::ToolModelOutput::content(vec![
                adam_definitions::tool::ToolModelOutputPart::reference_file(
                    reference,
                    "application/pdf",
                    Some("report.pdf".into()),
                ),
            ]);
            assert_eq!(serde_json::to_value(authored).unwrap(), output);
            let normalized = normalize(output.clone()).unwrap();
            assert_eq!(serde_json::to_value(&normalized).unwrap(), output);
            assert_eq!(
                serde_json::from_value::<ToolResultOutput>(output).unwrap(),
                normalized
            );
        }
    }

    #[test]
    fn invalid_references_fail_without_including_the_payload() {
        for reference in [
            json!(""),
            json!({}),
            json!({"anthropic":42}),
            json!({"anthropic":""}),
            json!(["private-id"]),
        ] {
            let error = normalize(json!({"type":"content","value":[{"type":"file","data":{"type":"reference","reference":reference},"mediaType":"application/pdf"}]})).unwrap_err();
            assert!(!error.to_string().contains("private-id"));
        }
    }

    const PIXEL: &str = "iVBORw0KGgoAAAANSUhEUgAAAEAAAABACAIAAAAlC+aJAAAAS0lEQVR42u3PQQkAAAgAsetfWiP4FgYrsKZeS0BAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEDgsqnc8OJg6Ln3AAAAAElFTkSuQmCC";

    mod normalize_tool_json_output {
        use super::*;

        #[test]
        fn normalizes_an_absent_output_to_null() {
            assert_eq!(
                normalize_tool_json_output(
                    ToolOutputSerializationBoundary::Execute,
                    None,
                    None,
                    "echo"
                ),
                JsonValue::Null
            );
        }

        /// Ports eve's "rejects non-JSON-serializable execute output at the tool boundary"
        /// (harness/tools.test.ts).
        #[test]
        fn names_the_boundary_and_the_call_in_a_serialization_error() {
            // The Rust harness takes an already-parsed `JsonValue`, so the only way a value
            // reaches the boundary un-serializable is via the error type itself.
            let error = ToolOutputSerializationError::new(
                ToolOutputSerializationBoundary::Execute,
                Some("call_timestamp"),
                "timestamp",
                Some("Expected a JSON-serializable value.".into()),
            );
            assert_eq!(
                error.to_string(),
                "Tool \"timestamp\" call \"call_timestamp\" returned a non-JSON-serializable \
                 result. Expected a JSON-serializable value."
            );
        }

        /// Ports eve's "rejects non-JSON-serializable toModelOutput JSON values"
        /// (harness/tools.test.ts).
        #[test]
        fn names_the_boundary_and_the_call_in_a_serialization_error_for_to_model_output() {
            // Same boundary-identity guarantee as the execute-output case above, but for the
            // `ToModelOutput` boundary, whose error wording says "model output" instead of
            // "result".
            let error = ToolOutputSerializationError::new(
                ToolOutputSerializationBoundary::ToModelOutput,
                Some("call_timestamp"),
                "timestamp",
                Some("Expected a JSON-serializable value.".into()),
            );
            assert_eq!(
                error.to_string(),
                "Tool \"timestamp\" call \"call_timestamp\" returned a non-JSON-serializable \
                 model output. Expected a JSON-serializable value."
            );
        }
    }

    mod normalize_tool_model_output {
        use super::*;

        #[test]
        fn normalizes_a_content_output_of_text_and_file_parts_into_the_history_shape() {
            assert_eq!(
                normalize(json!({
                    "type": "content",
                    "value": [
                        { "type": "text", "text": "Screenshot:" },
                        {
                            "type": "file",
                            "data": { "type": "data", "data": PIXEL },
                            "mediaType": "image/png",
                            "filename": "pixel.png",
                        },
                    ],
                })),
                Ok(ToolResultOutput::Content {
                    value: vec![
                        ToolResultContentPart::Text {
                            text: "Screenshot:".into(),
                            provider_options: None
                        },
                        ToolResultContentPart::FileData {
                            data: PIXEL.into(),
                            media_type: "image/png".into(),
                            filename: Some("pixel.png".into()),
                            provider_options: None
                        },
                    ]
                })
            );
        }

        #[test]
        fn accepts_outputs_built_with_the_tool_output_builders() {
            assert_eq!(
                normalize(json!({ "type": "text", "value": "visible" })),
                Ok(ToolResultOutput::Text {
                    value: "visible".into()
                })
            );
            assert_eq!(
                normalize(json!({ "type": "json", "value": { "summary": "ok" } })),
                Ok(ToolResultOutput::Json {
                    value: json!({ "summary": "ok" })
                })
            );
            assert_eq!(
                normalize(json!({
                    "type": "content",
                    "value": [
                        { "type": "text", "text": "Screenshot:" },
                        {
                            "type": "file",
                            "data": { "type": "data", "data": "aGVsbG8=" },
                            "mediaType": "image/png",
                        },
                    ],
                })),
                Ok(ToolResultOutput::Content {
                    value: vec![
                        ToolResultContentPart::Text {
                            text: "Screenshot:".into(),
                            provider_options: None
                        },
                        ToolResultContentPart::FileData {
                            data: "aGVsbG8=".into(),
                            media_type: "image/png".into(),
                            filename: None,
                            provider_options: None
                        },
                    ]
                })
            );
        }

        #[test]
        fn rejects_content_file_parts_with_unsupported_data() {
            let cases: Vec<(&str, JsonValue, &str)> = vec![
                (
                    "raw byte-array payload",
                    json!({ "type": "data", "data": [1, 2, 3] }),
                    "base64 string, received raw bytes",
                ),
                (
                    "raw untagged bytes",
                    json!([1, 2, 3]),
                    "base64 string, received raw bytes",
                ),
                (
                    "invalid URL file-data tag",
                    json!({ "type": "url", "url": "not a URL" }),
                    "Expected file part URL to be a valid URL string",
                ),
                (
                    "malformed reference file-data tag",
                    json!({ "type": "reference", "reference": 42 }),
                    "Expected a non-empty provider reference",
                ),
                (
                    "text file-data tag",
                    json!({ "type": "text", "text": "inline" }),
                    "\"text\" is not supported yet",
                ),
                (
                    "untagged string data",
                    json!("aGVsbG8="),
                    "Expected file part \"data\" to be an object.",
                ),
            ];
            for (label, data, expected) in cases {
                let error = normalize(json!({
                    "type": "content",
                    "value": [{ "type": "file", "data": data, "mediaType": "image/png" }],
                }))
                .expect_err("a rejection");
                assert!(error.to_string().contains(expected), "{label}: {}", error);
            }
        }

        #[test]
        fn rejects_empty_content_part_arrays_with_the_to_model_output_error_identity() {
            let error =
                normalize(json!({ "type": "content", "value": [] })).expect_err("a rejection");
            assert_eq!(
                error.to_string(),
                "Tool \"screenshot\" call \"call_1\" returned a non-JSON-serializable model \
                 output. Expected \"value\" to contain at least one part."
            );
        }

        #[test]
        fn rejects_unknown_content_part_types() {
            let error = normalize(json!({
                "type": "content",
                "value": [{ "type": "media", "data": "aGVsbG8=", "mediaType": "image/png" }],
            }))
            .expect_err("a rejection");
            assert!(
                error.to_string().contains("Unexpected content part type"),
                "{error}"
            );
        }

        #[test]
        fn rejects_unknown_output_types() {
            let error = normalize(json!({ "type": "markdown", "value": "# nope" }))
                .expect_err("a rejection");
            assert!(
                error
                    .to_string()
                    .contains("Unexpected tool model output type \"markdown\"."),
                "{error}"
            );
        }
    }
}
