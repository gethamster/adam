//! Shared helpers for projecting the model-facing history into provider request bodies.

use adam_definitions::agent::Reasoning;
use adam_protocol::{
    FileData, JsonObject, JsonValue, TaggedFileData, ToolResultContentPart, ToolResultOutput,
    UserContentPart,
};

use crate::types::FinishReason;

pub(crate) fn stream_warnings(
    stream: crate::ModelStream,
    mut warnings: Vec<String>,
) -> crate::ModelStream {
    use futures::StreamExt;
    Box::pin(stream.map(move |part| match part {
        Ok(crate::ModelStreamPart::StreamStart { warnings: original }) => {
            let combined = original
                .into_iter()
                .chain(std::mem::take(&mut warnings))
                .collect();
            Ok(crate::ModelStreamPart::StreamStart { warnings: combined })
        }
        other => other,
    }))
}

/// Text projection of a tool result for providers that only accept strings.
pub fn tool_result_text(output: &ToolResultOutput) -> String {
    match output {
        ToolResultOutput::Text { value } | ToolResultOutput::ErrorText { value } => value.clone(),
        ToolResultOutput::Json { value } | ToolResultOutput::ErrorJson { value } => {
            serde_json::to_string(value).unwrap_or_default()
        }
        ToolResultOutput::ExecutionDenied { reason } => reason
            .clone()
            .unwrap_or_else(|| "Tool execution denied".to_string()),
        ToolResultOutput::Content { value } => value
            .iter()
            .map(|part| match part {
                ToolResultContentPart::Text { text, .. } => text.clone(),
                ToolResultContentPart::Media { media_type, .. }
                | ToolResultContentPart::FileData { media_type, .. }
                | ToolResultContentPart::File { media_type, .. } => {
                    format!("[{media_type} attachment]")
                }
            })
            .collect::<Vec<_>>()
            .join("\n"),
    }
}

/// OpenAI has no `is_error` field on function results. Preserve errors in the result body
/// instead of presenting failures as successful text (vercel/ai#22209).
pub fn openai_tool_result_text(output: &ToolResultOutput) -> String {
    match output {
        ToolResultOutput::ErrorText { value } => serde_json::json!({ "error": value }).to_string(),
        ToolResultOutput::ErrorJson { value } => serde_json::json!({ "error": value }).to_string(),
        other => tool_result_text(other),
    }
}

/// Whether a tool result denotes a failure.
pub fn tool_result_is_error(output: &ToolResultOutput) -> bool {
    matches!(
        output,
        ToolResultOutput::ErrorText { .. }
            | ToolResultOutput::ErrorJson { .. }
            | ToolResultOutput::ExecutionDenied { .. }
    )
}

/// Where a file part's bytes come from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FileSource {
    Url(String),
    Base64(String),
}

/// Resolves the wire file data into a URL or base64 payload; `None` for internal references
/// that the runtime must materialize before the model call.
pub fn file_source(data: &FileData) -> Option<FileSource> {
    use base64::Engine;
    match data {
        FileData::Bytes(bytes) => Some(FileSource::Base64(
            base64::engine::general_purpose::STANDARD.encode(bytes),
        )),
        FileData::Url(url) => Some(FileSource::Url(url.to_string())),
        FileData::Text(text) => Some(text_file_source(text)),
        FileData::Tagged(TaggedFileData::Data { data }) => file_source(data),
        FileData::Tagged(TaggedFileData::Url { url }) => Some(FileSource::Url(url.clone())),
        FileData::Tagged(TaggedFileData::Text { text }) => Some(text_file_source(text)),
        FileData::Tagged(TaggedFileData::Reference { .. }) => None,
    }
}

fn text_file_source(text: &str) -> FileSource {
    if text.starts_with("http://") || text.starts_with("https://") {
        return FileSource::Url(text.to_string());
    }
    if let Some(rest) = text.strip_prefix("data:")
        && let Some((_, payload)) = rest.split_once(',')
    {
        return FileSource::Base64(payload.to_string());
    }
    FileSource::Base64(text.to_string())
}

/// Data URL or remote URL for a file part.
pub fn file_data_url(data: &FileData, media_type: &str) -> Option<String> {
    Some(match file_source(data)? {
        FileSource::Url(url) => url,
        FileSource::Base64(base64) => format!("data:{media_type};base64,{base64}"),
    })
}

/// Text of a user content part, if any.
pub fn user_part_text(part: &UserContentPart) -> Option<&str> {
    match part {
        UserContentPart::Text { text, .. } => Some(text),
        _ => None,
    }
}

/// Parses tool-call argument text, reporting invalid JSON instead of failing the stream.
pub fn parse_tool_input(raw: &str) -> (JsonValue, Option<String>) {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return (JsonValue::Object(JsonObject::new()), None);
    }
    match serde_json::from_str::<JsonValue>(trimmed) {
        Ok(value) => (value, None),
        Err(error) => (JsonValue::Null, Some(error.to_string())),
    }
}

/// Reads a nested provider-option value: `options[namespace][key]`.
pub fn provider_option<'a>(
    options: Option<&'a JsonObject>,
    namespace: &str,
    key: &str,
) -> Option<&'a JsonValue> {
    options?.get(namespace)?.as_object()?.get(key)
}

/// The OpenAI `reasoning.effort` value for a reasoning level; `None` for provider default.
pub fn openai_reasoning_effort(reasoning: Option<Reasoning>) -> Option<&'static str> {
    match reasoning? {
        Reasoning::ProviderDefault => None,
        Reasoning::None => Some("none"),
        Reasoning::Minimal => Some("minimal"),
        Reasoning::Low => Some("low"),
        Reasoning::Medium => Some("medium"),
        Reasoning::High => Some("high"),
        Reasoning::Xhigh => Some("xhigh"),
        Reasoning::Max => Some("max"),
    }
}

/// Anthropic extended-thinking budget for a reasoning level; `None` disables thinking.
pub fn anthropic_thinking_budget(reasoning: Option<Reasoning>) -> Option<u64> {
    match reasoning? {
        Reasoning::ProviderDefault | Reasoning::None => None,
        Reasoning::Minimal => Some(1_024),
        Reasoning::Low => Some(4_096),
        Reasoning::Medium => Some(16_384),
        Reasoning::High => Some(32_768),
        Reasoning::Xhigh => Some(65_536),
        // Maximum effort on a budget-based provider reserves 95% of the default 64K
        // reasoning window. The provider applies its model-specific output ceiling.
        Reasoning::Max => Some(60_800),
    }
}

/// Maps an OpenAI finish reason.
pub fn openai_finish_reason(value: Option<&str>) -> FinishReason {
    match value {
        Some("stop") => FinishReason::Stop,
        Some("length") => FinishReason::Length,
        Some("content_filter") => FinishReason::ContentFilter,
        Some("tool_calls") | Some("function_call") => FinishReason::ToolCalls,
        Some(_) => FinishReason::Other,
        None => FinishReason::Unknown,
    }
}

/// Maps an Anthropic stop reason.
pub fn anthropic_finish_reason(value: Option<&str>) -> FinishReason {
    match value {
        Some("end_turn") | Some("stop_sequence") | Some("pause_turn") => FinishReason::Stop,
        Some("max_tokens") => FinishReason::Length,
        Some("tool_use") => FinishReason::ToolCalls,
        Some("refusal") => FinishReason::ContentFilter,
        Some(_) => FinishReason::Other,
        None => FinishReason::Unknown,
    }
}

/// Fail closed where tagged tool-file projection has not been implemented.
pub(super) fn reject_tagged_tool_files(
    messages: &[adam_protocol::ModelMessage],
) -> crate::ModelResult<()> {
    use adam_protocol::{
        AssistantContentPart, AssistantMessageContent, ModelMessage, ToolContentPart,
    };
    let has_file = |output: &ToolResultOutput| matches!(output, ToolResultOutput::Content {value} if value.iter().any(|part| matches!(part, ToolResultContentPart::File {..})));
    for message in messages {
        let unsupported = match message {
            ModelMessage::Tool {content,..} => content.iter().any(|part| matches!(part, ToolContentPart::ToolResult {output,..} if has_file(output))),
            ModelMessage::Assistant {content:AssistantMessageContent::Parts(parts),..} => parts.iter().any(|part| matches!(part, AssistantContentPart::ToolResult {output,..} if has_file(output))),
            _ => false,
        };
        if unsupported {
            return Err(crate::ModelError::config(
                "This adapter does not support tagged tool-result files.",
            ));
        }
    }
    Ok(())
}
