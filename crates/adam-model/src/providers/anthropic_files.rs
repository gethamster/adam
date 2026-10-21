//! Anthropic tool-result file references (#23335).
use super::convert::{FileSource, file_source};
use crate::{ModelError, ModelResult};
use adam_protocol::{FileData, JsonValue, TaggedFileData};
use serde_json::json;

pub(super) fn tool_file(data: &FileData, mime: &str) -> ModelResult<JsonValue> {
    if mime.is_empty() {
        return Err(ModelError::config(
            "Anthropic tool-result files require a media type.",
        ));
    }
    let source = match data {
        FileData::Tagged(TaggedFileData::Reference { reference }) => {
            let id = reference
                .as_str()
                .or_else(|| reference.get("anthropic").and_then(JsonValue::as_str))
                .filter(|id| !id.is_empty())
                .ok_or_else(|| {
                    ModelError::config(
                        "Anthropic file reference requires a non-empty Anthropic file ID.",
                    )
                })?;
            json!({"type":"file","file_id":id})
        }
        FileData::Tagged(TaggedFileData::Data { data }) => return tool_file(data, mime),
        other => match file_source(other) {
            Some(FileSource::Url(url)) => json!({"type":"url","url":url}),
            Some(FileSource::Base64(data)) => {
                json!({"type":"base64","media_type":mime,"data":data})
            }
            None => {
                return Err(ModelError::config(
                    "Unsupported Anthropic tool-result file source.",
                ));
            }
        },
    };
    Ok(json!({"type":if mime.starts_with("image/") {"image"} else {"document"},"source":source}))
}

pub(super) fn needs_beta(body: &serde_json::Map<String, JsonValue>) -> bool {
    body.get("messages")
        .and_then(JsonValue::as_array)
        .into_iter()
        .flatten()
        .flat_map(|message| message["content"].as_array().into_iter().flatten())
        .filter(|block| block["type"] == "tool_result")
        .flat_map(|block| block["content"].as_array().into_iter().flatten())
        .any(|block| block["source"]["type"] == "file")
}
