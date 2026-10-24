//! GenerateContent history, including vercel/ai#21267/#21279/#21402/#21459/#22209.
use crate::{ModelError, ModelRequest, ModelResult};
use adam_protocol::{
    AssistantContentPart, AssistantMessageContent, FileData, JsonObject, JsonValue, ModelMessage,
    TaggedFileData, ToolContentPart, ToolResultContentPart, ToolResultOutput, UserContentPart,
    UserMessageContent,
};
use base64::Engine;
use serde_json::json;

pub(super) fn metadata(options: Option<&JsonObject>, vertex: bool) -> Option<&JsonObject> {
    let options = options?;
    let names = if vertex {
        ["googleVertex", "vertex", "google"]
    } else {
        ["google", "googleVertex", "vertex"]
    };
    names
        .iter()
        .find_map(|name| options.get(*name).and_then(JsonValue::as_object))
}

pub(super) fn convert(
    request: &ModelRequest,
    vertex: bool,
    modern: bool,
    warnings: &mut Vec<String>,
) -> ModelResult<(Vec<JsonValue>, Vec<JsonValue>)> {
    let mut system = request
        .system
        .iter()
        .map(|s| json!({"text":s.content}))
        .collect::<Vec<_>>();
    let mut contents = Vec::new();
    for message in &request.messages {
        match message {
            ModelMessage::System { content, .. } => {
                if !contents.is_empty() {
                    return Err(ModelError::config(
                        "Google system messages must precede conversation messages.",
                    ));
                }
                system.push(json!({"text":content}));
            }
            ModelMessage::User { content, .. } => {
                let parts = match content {
                    UserMessageContent::Text(text) => vec![json!({"text":text})],
                    UserMessageContent::Parts(parts) => parts
                        .iter()
                        .map(|part| match part {
                            UserContentPart::Text { text, .. } => Ok(json!({"text":text})),
                            UserContentPart::Image {
                                image, media_type, ..
                            } => file(image, media_type.as_deref().unwrap_or("image/png"), vertex),
                            UserContentPart::File {
                                data, media_type, ..
                            } => file(data, media_type, vertex),
                        })
                        .collect::<ModelResult<Vec<_>>>()?,
                };
                contents.push(json!({"role":"user","parts":parts}));
            }
            ModelMessage::Assistant { content, .. } => {
                let mut parts = Vec::new();
                match content {
                    AssistantMessageContent::Text(text) => parts.push(json!({"text":text})),
                    AssistantMessageContent::Parts(content) => {
                        let mut signed = false;
                        for part in content {
                            let options = match part {
                                AssistantContentPart::Text {
                                    provider_options, ..
                                }
                                | AssistantContentPart::Reasoning {
                                    provider_options, ..
                                }
                                | AssistantContentPart::ToolCall {
                                    provider_options, ..
                                }
                                | AssistantContentPart::ToolResult {
                                    provider_options, ..
                                }
                                | AssistantContentPart::File {
                                    provider_options, ..
                                } => metadata(provider_options.as_ref(), vertex),
                                AssistantContentPart::Custom { .. }
                                | AssistantContentPart::ToolApprovalRequest { .. } => None,
                            };
                            let signature = options
                                .and_then(|m| m.get("thoughtSignature"))
                                .and_then(JsonValue::as_str);
                            let mut value = match part {
                                AssistantContentPart::Text { text, .. }
                                | AssistantContentPart::Reasoning { text, .. } => {
                                    if text.is_empty() && signature.is_none() {
                                        continue;
                                    }
                                    let mut value = json!({"text":text});
                                    if matches!(part, AssistantContentPart::Reasoning { .. }) {
                                        value["thought"] = json!(true);
                                    }
                                    value
                                }
                                AssistantContentPart::File {
                                    data, media_type, ..
                                } => {
                                    let mut value = file(data, media_type, vertex)?;
                                    if value.get("fileData").is_some()
                                        && !matches!(
                                            data,
                                            FileData::Tagged(TaggedFileData::Reference { .. })
                                        )
                                    {
                                        return Err(ModelError::config(
                                            "Google assistant file URLs are not supported.",
                                        ));
                                    }
                                    if options
                                        .and_then(|m| m.get("thought"))
                                        .and_then(JsonValue::as_bool)
                                        == Some(true)
                                    {
                                        value["thought"] = json!(true);
                                    }
                                    value
                                }
                                AssistantContentPart::ToolCall {
                                    tool_call_id,
                                    tool_name,
                                    input,
                                    provider_executed,
                                    ..
                                } => {
                                    if *provider_executed == Some(true)
                                        && tool_name == "code_execution"
                                    {
                                        let code = code_part(input, false)?;
                                        let mut value = json!({"executableCode":code});
                                        if let Some(signature) = signature {
                                            value["thoughtSignature"] = json!(signature);
                                        }
                                        parts.push(value);
                                        continue;
                                    }
                                    let server = options.filter(|m| {
                                        m.get("serverToolType").is_some()
                                            && m.get("serverToolCallId").is_some()
                                    });
                                    let mut value = if let Some(kind) =
                                        server.and_then(|m| m.get("serverToolType"))
                                    {
                                        json!({"toolCall":{"toolType":kind,"id":options.and_then(|m|m.get("serverToolCallId")).unwrap_or(&json!(tool_call_id)),"args":input}})
                                    } else {
                                        let mut call = json!({"name":tool_name,"args":input});
                                        if !vertex {
                                            call["id"] = json!(tool_call_id);
                                        }
                                        json!({"functionCall":call})
                                    };
                                    if let Some(signature) = signature {
                                        value["thoughtSignature"] = json!(signature);
                                        if server.is_none() {
                                            signed = true;
                                        }
                                    } else if modern && (server.is_some() || !signed) {
                                        value["thoughtSignature"] =
                                            json!("skip_thought_signature_validator");
                                        warnings.push(format!("Missing Google thought signature for {tool_name}; using the documented replay sentinel."));
                                    }
                                    parts.push(value);
                                    continue;
                                }
                                AssistantContentPart::ToolResult {
                                    tool_call_id,
                                    tool_name,
                                    output,
                                    ..
                                } => {
                                    if tool_name == "code_execution"
                                        && let ToolResultOutput::Json { value } = output
                                    {
                                        let code = code_part(value, true)?;
                                        let mut value = json!({"codeExecutionResult":code});
                                        if let Some(signature) = signature {
                                            value["thoughtSignature"] = json!(signature);
                                        }
                                        parts.push(value);
                                        continue;
                                    }
                                    let from_call = content.iter().find_map(|p| match p {
                                        AssistantContentPart::ToolCall {
                                            tool_call_id: id,
                                            provider_options,
                                            ..
                                        } if id == tool_call_id => {
                                            metadata(provider_options.as_ref(), vertex)
                                        }
                                        _ => None,
                                    });
                                    let server = options.or(from_call);
                                    if let Some(kind) = server.and_then(|m| m.get("serverToolType"))
                                    {
                                        let result = match output {
                                            ToolResultOutput::Json { value }
                                            | ToolResultOutput::ErrorJson { value } => {
                                                value.clone()
                                            }
                                            other => json!(super::convert::tool_result_text(other)),
                                        };
                                        json!({"toolResponse":{"toolType":kind,"id":tool_call_id,"response":result}})
                                    } else {
                                        parts.extend(result(
                                            tool_call_id,
                                            tool_name,
                                            output,
                                            vertex,
                                            modern,
                                        )?);
                                        continue;
                                    }
                                }
                                AssistantContentPart::Custom { .. }
                                | AssistantContentPart::ToolApprovalRequest { .. } => continue,
                            };
                            if let Some(signature) = signature {
                                value["thoughtSignature"] = json!(signature);
                            }
                            parts.push(value);
                        }
                    }
                }
                if !parts.is_empty() {
                    contents.push(json!({"role":"model","parts":parts}));
                }
            }
            ModelMessage::Tool { content, .. } => {
                let parts = content
                    .iter()
                    .filter_map(|part| match part {
                        ToolContentPart::ToolResult {
                            tool_call_id,
                            tool_name,
                            output,
                            ..
                        } => Some(result(tool_call_id, tool_name, output, vertex, modern)),
                        _ => None,
                    })
                    .collect::<ModelResult<Vec<_>>>()?
                    .into_iter()
                    .flatten()
                    .collect::<Vec<_>>();
                if !parts.is_empty() {
                    contents.push(json!({"role":"user","parts":parts}));
                }
            }
        }
    }
    Ok((contents, system))
}

fn code_part(input: &JsonValue, result: bool) -> ModelResult<JsonValue> {
    let parsed;
    let value = if let Some(text) = input.as_str() {
        parsed = serde_json::from_str::<JsonValue>(text)
            .map_err(|_| ModelError::config("Malformed Google code execution JSON input."))?;
        &parsed
    } else {
        input
    };
    let keys = if result {
        ["outcome", "output"]
    } else {
        ["language", "code"]
    };
    if keys.iter().all(|key| value[*key].is_string()) {
        Ok(JsonValue::Object(
            keys.into_iter()
                .map(|key| (key.into(), value[key].clone()))
                .collect(),
        ))
    } else {
        Err(ModelError::config(
            "Google code execution requires string language/code or outcome/output fields.",
        ))
    }
}

fn file(data: &FileData, mime: &str, vertex: bool) -> ModelResult<JsonValue> {
    let encode = |bytes: &[u8]| json!({"inlineData":{"mimeType":mime,"data":base64::engine::general_purpose::STANDARD.encode(bytes)}});
    match data {
        FileData::Bytes(bytes) => Ok(encode(bytes)),
        FileData::Tagged(TaggedFileData::Text { text }) => Ok(encode(text.as_bytes())),
        FileData::Tagged(TaggedFileData::Data { data }) => file(data, mime, vertex),
        FileData::Tagged(TaggedFileData::Reference { reference }) => {
            if vertex {
                return Err(ModelError::config(
                    "Vertex does not support Google provider file references.",
                ));
            }
            let reference = reference
                .as_str()
                .or_else(|| reference.get("google").and_then(JsonValue::as_str))
                .filter(|reference| !reference.is_empty())
                .ok_or_else(|| {
                    ModelError::config("Google file reference must name a Google file URI.")
                })?;
            Ok(json!({"fileData":{"mimeType":mime,"fileUri":reference}}))
        }
        FileData::Tagged(TaggedFileData::Url { url }) => url_or_data(url, mime),
        FileData::Url(url) => url_or_data(url.as_str(), mime),
        FileData::Text(value) => url_or_data(value, mime),
    }
}

fn url_or_data(value: &str, mime: &str) -> ModelResult<JsonValue> {
    if value.starts_with("gs://") || value.starts_with("https://") || value.starts_with("http://") {
        return Ok(json!({"fileData":{"mimeType":mime,"fileUri":value}}));
    }
    let data = if value.starts_with("data:") {
        let (header, data) = value
            .split_once(',')
            .ok_or_else(|| ModelError::config("Malformed Google data URL."))?;
        if !header.ends_with(";base64") {
            return Err(ModelError::config(
                "Google data URLs must use base64 encoding.",
            ));
        }
        data
    } else {
        value
    };
    base64::engine::general_purpose::STANDARD
        .decode(data)
        .map_err(|_| ModelError::config("Google inline file data must be base64."))?;
    Ok(json!({"inlineData":{"mimeType":mime,"data":data}}))
}

fn result(
    id: &str,
    name: &str,
    output: &ToolResultOutput,
    vertex: bool,
    modern: bool,
) -> ModelResult<Vec<JsonValue>> {
    if !modern && let ToolResultOutput::Content { value } = output {
        let mut parts = Vec::new();
        for part in value {
            match part {
                ToolResultContentPart::File { .. } => {
                    return Err(ModelError::config(
                        "Legacy Google tool results do not support tagged files.",
                    ));
                }
                ToolResultContentPart::Text { text, .. } => {
                    parts.extend(result(
                        id,
                        name,
                        &ToolResultOutput::Text {
                            value: text.clone(),
                        },
                        vertex,
                        modern,
                    )?);
                }
                ToolResultContentPart::Media {
                    data, media_type, ..
                }
                | ToolResultContentPart::FileData {
                    data, media_type, ..
                } if !data.starts_with("gs://")
                    && !data.starts_with("https://")
                    && !data.starts_with("http://") =>
                {
                    parts.push(url_or_data(data, media_type)?);
                    parts.push(json!({"text":format!("Tool executed successfully and returned this {} as a response",if media_type.starts_with("image/") {"image"} else {"file"})}));
                }
                other => {
                    parts.push(json!({"text":serde_json::to_string(other).unwrap_or_default()}))
                }
            }
        }
        return Ok(parts);
    }
    let mut response = json!({"name":name});
    if !vertex {
        response["id"] = json!(id);
    }
    if let ToolResultOutput::Content { value } = output {
        let mut text = Vec::new();
        let mut files = Vec::new();
        for part in value {
            match part {
                ToolResultContentPart::Text { text: value, .. } => text.push(value.clone()),
                ToolResultContentPart::File {
                    data, media_type, ..
                } => files.push(file(data, media_type, vertex)?),
                ToolResultContentPart::Media {
                    data, media_type, ..
                }
                | ToolResultContentPart::FileData {
                    data, media_type, ..
                } => {
                    let gcs = data.starts_with("gs://")
                        && vertex
                        && modern
                        && [
                            "image/png",
                            "image/jpeg",
                            "image/webp",
                            "application/pdf",
                            "text/plain",
                        ]
                        .contains(&media_type.as_str());
                    if data.starts_with("gs://") && !gcs
                        || data.starts_with("https://")
                        || data.starts_with("http://")
                    {
                        text.push(serde_json::to_string(part).unwrap_or_default());
                    } else {
                        files.push(url_or_data(data, media_type)?);
                    }
                }
            }
        }
        response["response"] = json!({"name":name,"content":if text.is_empty(){"Tool executed successfully.".into()}else{text.join("\n")}});
        if !files.is_empty() {
            response["parts"] = json!(files);
        }
    } else {
        let value = match output {
            ToolResultOutput::Text { value } | ToolResultOutput::ErrorText { value } => {
                json!(value)
            }
            ToolResultOutput::Json { value } | ToolResultOutput::ErrorJson { value } => {
                if has_ref(value) {
                    json!(value.to_string())
                } else {
                    value.clone()
                }
            }
            ToolResultOutput::ExecutionDenied { reason } => {
                json!(reason.as_deref().unwrap_or("Tool call execution denied."))
            }
            ToolResultOutput::Content { .. } => unreachable!(),
        };
        let key = if super::convert::tool_result_is_error(output) {
            "error"
        } else {
            "content"
        };
        response["response"] = json!({"name":name,key:value});
    }
    Ok(vec![json!({"functionResponse":response})])
}

fn has_ref(value: &JsonValue) -> bool {
    match value {
        JsonValue::Object(map) => map.contains_key("$ref") || map.values().any(has_ref),
        JsonValue::Array(values) => values.iter().any(has_ref),
        _ => false,
    }
}
