//! AI #21177: image-aware DeepSeek tool results (not the user-message fileData mode).
use super::chat_tool_content::{Part, Source, serialized, view};
use super::tool_content_media::{full_type, unsupported};
use crate::ModelResult;
use adam_protocol::{JsonObject, JsonValue, ToolResultContentPart};
use serde_json::json;

fn is_image(part: &Part<'_>) -> bool {
    match part {
        Part::File { source, media, .. } => is_image_source(source, media),
        _ => false,
    }
}
fn is_image_source(source: &Source<'_>, media: &str) -> bool {
    media.split('/').next() == Some("image") && !matches!(source, Source::Unsupported)
}

pub(super) fn output(
    parts: &[ToolResultContentPart],
    namespace: &str,
    warnings: &mut Vec<String>,
) -> ModelResult<JsonValue> {
    if !parts.iter().any(|part| is_image(&view(part))) {
        return serialized(parts);
    }
    let mut content = Vec::new();
    for part in parts {
        let part = view(part);
        match part {
            Part::Text(text, _) => content.push(json!({"type":"text","text":text})),
            Part::File {
                source,
                media,
                options,
                ..
            } if is_image_source(&source, media) => {
                content.push(image(source, media, options, namespace)?);
            }
            _ => warnings.push("Unsupported DeepSeek tool result content part type: file".into()),
        }
    }
    Ok(JsonValue::Array(content))
}

fn options<'a>(options: Option<&'a JsonObject>, namespace: &str) -> ModelResult<Option<&'a str>> {
    let Some(value) = options
        .and_then(|o| o.get(namespace))
        .filter(|v| !v.is_null())
    else {
        return Ok(None);
    };
    let value = value
        .as_object()
        .ok_or_else(|| unsupported("DeepSeek file options must be an object"))?;
    if value.get("fileData").is_some_and(|v| v != &json!(true)) {
        return Err(unsupported("DeepSeek fileData must be true when supplied"));
    }
    match value.get("imageDetail") {
        None => Ok(None),
        Some(value) => value
            .as_str()
            .filter(|v| matches!(*v, "low" | "high" | "original" | "auto"))
            .map(Some)
            .ok_or_else(|| unsupported("DeepSeek imageDetail")),
    }
}

fn image(
    source: Source<'_>,
    media: &str,
    provider_options: Option<&JsonObject>,
    namespace: &str,
) -> ModelResult<JsonValue> {
    if let Source::Reference(reference) = source {
        let id = reference
            .as_str()
            .or_else(|| reference.get("deepseek").and_then(JsonValue::as_str))
            .filter(|id| !id.is_empty())
            .ok_or_else(|| unsupported("missing DeepSeek provider reference"))?;
        return Ok(json!({"type":"file","file_id":id}));
    }
    let detail = options(provider_options, namespace)?;
    let inline = match &source {
        Source::Inline(data) => Some(data.as_ref()),
        _ => None,
    };
    let full = full_type(media, inline)?;
    if !matches!(
        full.as_ref(),
        "image/gif" | "image/jpeg" | "image/jpg" | "image/png" | "image/webp"
    ) {
        return Err(unsupported(
            "DeepSeek supports JPEG, PNG, GIF, and WebP image inputs",
        ));
    }
    let url = match source {
        Source::Url(url) => {
            let parsed =
                url::Url::parse(&url).map_err(|_| unsupported("invalid DeepSeek image URL"))?;
            let url = parsed.to_string();
            if url.encode_utf16().count() > 8192 {
                return Err(unsupported("DeepSeek image URL exceeds 8192 characters"));
            }
            url
        }
        Source::Inline(data) => format!(
            "data:{};base64,{data}",
            if full == "image/jpg" {
                "image/jpeg"
            } else {
                &full
            }
        ),
        _ => return Err(unsupported("DeepSeek image source")),
    };
    let mut value = json!({"type":"image_url","image_url":{"url":url}});
    if let Some(detail) = detail {
        value["image_url"]["detail"] = json!(detail);
    }
    Ok(value)
}
