//! Provider-side projection preserves durable native content tags while adapting legacy aliases.
use super::tool_content_media::{self as media, unsupported};
use crate::ModelResult;
use adam_protocol::{
    FileData, JsonObject, JsonValue, TaggedFileData, ToolResultContentPart, ToolResultOutput,
    UserContentPart,
};
use base64::Engine;
use serde_json::json;
use std::borrow::Cow;

#[derive(Clone, Copy)]
pub(super) enum Mode {
    Native,
    Compatible(bool),
    DeepSeek,
}

pub(super) enum Source<'a> {
    Inline(Cow<'a, str>),
    Url(Cow<'a, str>),
    Reference(&'a JsonValue),
    Unsupported,
}
pub(super) enum Part<'a> {
    Text(&'a str, Option<&'a JsonObject>),
    File {
        source: Source<'a>,
        media: &'a str,
        filename: Option<&'a str>,
        options: Option<&'a JsonObject>,
    },
}

pub(super) fn source(data: &FileData) -> Source<'_> {
    match data {
        FileData::Bytes(bytes) => Source::Inline(
            base64::engine::general_purpose::STANDARD
                .encode(bytes)
                .into(),
        ),
        FileData::Url(url) => Source::Url(url.as_str().into()),
        FileData::Text(text) => {
            if text.starts_with("http://") || text.starts_with("https://") {
                Source::Url(text.as_str().into())
            } else {
                Source::Inline(
                    text.split_once(";base64,")
                        .filter(|_| text.starts_with("data:"))
                        .map_or(text.as_str(), |(_, data)| data)
                        .into(),
                )
            }
        }
        FileData::Tagged(TaggedFileData::Data { data }) => match data.as_ref() {
            FileData::Text(text) => Source::Inline(text.as_str().into()),
            FileData::Bytes(bytes) => Source::Inline(
                base64::engine::general_purpose::STANDARD
                    .encode(bytes)
                    .into(),
            ),
            _ => Source::Unsupported,
        },
        FileData::Tagged(TaggedFileData::Url { url }) => Source::Url(url.as_str().into()),
        FileData::Tagged(TaggedFileData::Reference { reference }) => Source::Reference(reference),
        FileData::Tagged(TaggedFileData::Text { .. }) => Source::Unsupported,
    }
}

pub(super) fn view(part: &ToolResultContentPart) -> Part<'_> {
    match part {
        ToolResultContentPart::Text {
            text,
            provider_options,
        } => Part::Text(text, provider_options.as_ref()),
        ToolResultContentPart::File {
            data,
            media_type,
            filename,
            provider_options,
        } => Part::File {
            source: source(data),
            media: media_type,
            filename: filename.as_deref(),
            options: provider_options.as_ref(),
        },
        ToolResultContentPart::Media {
            data,
            media_type,
            provider_options,
        } => Part::File {
            source: Source::Inline(data.as_str().into()),
            media: media_type,
            filename: None,
            options: provider_options.as_ref(),
        },
        ToolResultContentPart::FileData {
            data,
            media_type,
            filename,
            provider_options,
        } => Part::File {
            source: Source::Inline(data.as_str().into()),
            media: media_type,
            filename: filename.as_deref(),
            options: provider_options.as_ref(),
        },
    }
}

pub(super) fn serialized(parts: &[ToolResultContentPart]) -> ModelResult<JsonValue> {
    let parts: Vec<_> = parts
        .iter()
        .map(|part| {
            let mut value = serde_json::to_value(part).expect("content is JSON serializable");
            if matches!(
                part,
                ToolResultContentPart::Media { .. } | ToolResultContentPart::FileData { .. }
            ) {
                value["type"] = json!("file");
                value["data"] = json!({"type":"data", "data":value["data"]});
            }
            value
        })
        .collect();
    Ok(JsonValue::String(JsonValue::Array(parts).to_string()))
}

pub(super) fn output(
    mode: Mode,
    output: &ToolResultOutput,
    namespace: &str,
    provider: &str,
    warnings: &mut Vec<String>,
) -> ModelResult<JsonValue> {
    let ToolResultOutput::Content { value } = output else {
        return Ok(json!(super::convert::openai_tool_result_text(output)));
    };
    match mode {
        Mode::Native => Ok(json!(super::convert::openai_tool_result_text(output))),
        Mode::Compatible(false) => serialized(value),
        Mode::Compatible(true) => value
            .iter()
            .map(|part| compatible(view(part), provider))
            .collect::<ModelResult<Vec<_>>>()
            .map(JsonValue::Array),
        Mode::DeepSeek => super::deepseek_tool_content::output(value, namespace, warnings),
    }
}

pub(super) fn metadata(mut value: JsonValue, options: Option<&JsonObject>) -> JsonValue {
    if let Some(extra) = options
        .and_then(|o| o.get("openaiCompatible"))
        .and_then(JsonValue::as_object)
    {
        value
            .as_object_mut()
            .expect("projected object")
            .extend(extra.clone());
    }
    value
}

pub(super) fn compatible(part: Part<'_>, provider: &str) -> ModelResult<JsonValue> {
    let (value, options) = match part {
        Part::Text(text, options) => (json!({"type":"text","text":text}), options),
        Part::File {
            source,
            media,
            filename,
            options,
        } => (compatible_file(source, media, filename, provider)?, options),
    };
    Ok(metadata(value, options))
}

fn compatible_file(
    source: Source<'_>,
    media: &str,
    filename: Option<&str>,
    provider: &str,
) -> ModelResult<JsonValue> {
    let (data, is_url) = match source {
        Source::Inline(data) => (data, false),
        Source::Url(url) => (url, true),
        Source::Reference(reference) => {
            // Direct strings and nonempty IDs retain native history admission.
            let id = reference
                .as_str()
                .or_else(|| reference.get(provider).and_then(JsonValue::as_str))
                .filter(|id| !id.is_empty())
                .ok_or_else(|| unsupported("missing compatible provider reference"))?;
            return Ok(json!({"type":"file","file":{"file_id":id}}));
        }
        Source::Unsupported => return Err(unsupported("text or nested file parts")),
    };
    if is_url && url::Url::parse(&data).is_err() {
        return Err(unsupported("invalid file URL"));
    }
    match media.split('/').next().unwrap_or_default() {
        top @ ("image" | "video") => {
            let url = if is_url {
                data.into_owned()
            } else {
                format!(
                    "data:{};base64,{data}",
                    media::full_type(media, Some(&data))?
                )
            };
            let kind = format!("{top}_url");
            Ok(json!({"type":kind,kind:{"url":url}}))
        }
        "audio" if !is_url => {
            let full = media::full_type(media, Some(&data))?;
            let format = match full.as_ref() {
                "audio/wav" => "wav",
                "audio/mp3" | "audio/mpeg" => "mp3",
                _ => return Err(unsupported("audio media type")),
            };
            Ok(json!({"type":"input_audio","input_audio":{"data":data,"format":format}}))
        }
        "application" if !is_url => {
            if media::full_type(media, Some(&data))? != "application/pdf" {
                return Err(unsupported("file media type"));
            }
            Ok(
                json!({"type":"file","file":{"filename":filename.unwrap_or("document.pdf"),"file_data":format!("data:application/pdf;base64,{data}")}}),
            )
        }
        "text" => Ok(
            json!({"type":"text","text":if is_url { data.into_owned() } else { media::text(&data)? }}),
        ),
        _ => Err(unsupported("file media type or URL source")),
    }
}

pub(super) fn user(part: &UserContentPart, provider: &str) -> ModelResult<JsonValue> {
    let part = match part {
        UserContentPart::Text {
            text,
            provider_options,
        } => Part::Text(text, provider_options.as_ref()),
        UserContentPart::File {
            data,
            media_type,
            filename,
            provider_options,
        } => Part::File {
            source: source(data),
            media: media_type,
            filename: filename.as_deref(),
            options: provider_options.as_ref(),
        },
        UserContentPart::Image {
            image,
            media_type,
            provider_options,
        } => Part::File {
            source: source(image),
            media: media_type.as_deref().unwrap_or("image/png"),
            filename: None,
            options: provider_options.as_ref(),
        },
    };
    compatible(part, provider)
}
