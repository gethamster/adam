//! Eve #4023 programmatic connection_execute result contract.
//! Its converted data contract is distinct from the raw legacy discovered-tool envelope.
use adam_definitions::{
    connection::{ConnectionProtocol, ConnectionToolMetadata},
    tool::{ToolModelOutput, ToolModelOutputPart},
};
use adam_protocol::JsonValue;

fn is_content_block(value: &JsonValue) -> bool {
    matches!(
        value.get("type").and_then(JsonValue::as_str),
        Some("text" | "image" | "audio" | "resource" | "resource_link")
    )
}

pub fn to_connection_tool_result(
    protocol: ConnectionProtocol,
    tool: &ConnectionToolMetadata,
    raw: &JsonValue,
) -> Result<JsonValue, String> {
    if protocol == ConnectionProtocol::OpenApi || !raw.is_object() {
        return Ok(raw.clone());
    }
    let blocks: Vec<_> = raw
        .get("content")
        .and_then(JsonValue::as_array)
        .into_iter()
        .flatten()
        .filter(|block| is_content_block(block))
        .cloned()
        .collect();
    let text = blocks
        .iter()
        .filter(|block| block["type"] == "text")
        .filter_map(|block| block.get("text").and_then(JsonValue::as_str))
        .collect::<Vec<_>>()
        .join("\n");
    if raw.get("isError").and_then(JsonValue::as_bool) == Some(true) {
        return Err(if !text.is_empty() {
            text
        } else {
            raw.get("structuredContent")
                .map(JsonValue::to_string)
                .unwrap_or_else(|| "The tool reported an error.".into())
        });
    }
    if blocks.iter().any(|block| block["type"] != "text") {
        return Ok(JsonValue::Array(blocks));
    }
    if let Some(structured) = raw.get("structuredContent") {
        return Ok(structured.clone());
    }
    if tool.output_schema.is_none()
        && matches!(text.trim_start().as_bytes().first(), Some(b'{' | b'['))
        && let Ok(parsed) = serde_json::from_str(&text)
    {
        return Ok(parsed);
    }
    Ok(JsonValue::String(text))
}

pub fn connection_tool_model_output(output: &JsonValue) -> ToolModelOutput {
    if let Some(blocks) = output.as_array().filter(|blocks| {
        !blocks.is_empty()
            && blocks.iter().all(is_content_block)
            && blocks.iter().any(|block| block["type"] != "text")
    }) {
        let parts: Vec<_> = blocks.iter().flat_map(model_parts).collect();
        return if parts.is_empty() {
            ToolModelOutput::text("")
        } else {
            ToolModelOutput::content(parts)
        };
    }
    if let Some(text) = output.as_str() {
        return ToolModelOutput::text(text);
    }
    ToolModelOutput::json(output.clone())
}

fn model_parts(block: &JsonValue) -> Vec<ToolModelOutputPart> {
    match block["type"].as_str() {
        Some("text") => block["text"]
            .as_str()
            .map(ToolModelOutputPart::text)
            .into_iter()
            .collect(),
        Some("image" | "audio") => file_part(block, None),
        Some("resource") => resource_parts(&block["resource"]),
        Some("resource_link") => {
            let name = block["name"].as_str().unwrap_or("resource");
            let uri = block["uri"].as_str().unwrap_or("");
            vec![ToolModelOutputPart::text(
                format!("Resource link: {name} {uri}").trim(),
            )]
        }
        _ => vec![],
    }
}

fn file_part(block: &JsonValue, filename: Option<String>) -> Vec<ToolModelOutputPart> {
    let Some(data) = block["data"].as_str() else {
        return vec![];
    };
    let Some(mime) = block["mimeType"].as_str().filter(|mime| !mime.is_empty()) else {
        return vec![];
    };
    vec![ToolModelOutputPart::file(data, mime, filename)]
}

fn resource_parts(resource: &JsonValue) -> Vec<ToolModelOutputPart> {
    let uri = resource["uri"].as_str();
    if let Some(blob) = resource["blob"].as_str() {
        return vec![ToolModelOutputPart::file(
            blob,
            resource["mimeType"]
                .as_str()
                .filter(|mime| !mime.is_empty())
                .unwrap_or("application/octet-stream"),
            uri.map(str::to_owned),
        )];
    }
    resource["text"]
        .as_str()
        .map(|text| {
            ToolModelOutputPart::text(
                uri.map_or_else(|| text.to_owned(), |uri| format!("{uri}\n{text}")),
            )
        })
        .into_iter()
        .collect()
}

#[cfg(test)]
#[path = "connection_result_tests.rs"]
mod tests;
