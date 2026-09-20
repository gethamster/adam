//! Compaction prompt rendering (`harness/compaction-prompt.ts`).

use adam_protocol::{
    AssistantContentPart, AssistantMessageContent, JsonValue, ModelMessage, ToolContentPart,
    ToolResultContentPart, ToolResultOutput, UserContentPart, UserMessageContent, js_length,
};

use crate::token_estimate::estimate_tokens;

pub const COMPACTION_CHECKPOINT_MARKER: &str = "Summary of our conversation so far:";
/// Synthetic resumption prompt used when no real user message can be replayed.
pub const COMPACTION_RESUMPTION_MESSAGE: &str = "Continue.";
/// Label line of the framework-injected todo preservation message.
pub const TODO_COMPACTION_PRESERVATION_LABEL: &str =
    "[Your task list was preserved across context compaction]";

pub const COMPACTION_SYSTEM_PROMPT: &str = "You are performing a CONTEXT CHECKPOINT COMPACTION. Create a handoff summary for another LLM that will resume the task.\n\nInclude:\n\n- Current progress and key decisions made\n- Important context, constraints, or user preferences\n- What remains to be done, with clear next steps\n- Any critical data, examples, or references needed to continue\n\nBe concise, structured, and focused on helping the next LLM seamlessly continue the work. Write in the same language as the conversation. Do not continue the conversation, answer its questions, or invent facts. Only output the handoff summary.";

const COMPACTION_CHECKPOINT_PROMPT: &str = "Update the previous checkpoint with the newer information in the conversation. If there is no previous checkpoint, create one from the conversation.\n\nMake completed work explicit so the next model does not repeat it. Keep completed work separate from current and remaining work, and do not describe completed work as pending unless later messages show it must be redone. Preserve exact file paths, function names, commands, error messages, identifiers, and measured values when they are needed to continue.\n\nLarge tool outputs are the main thing to compress: reduce each to the findings the next model needs — what was searched or read, what it established, and the exact identifiers involved — rather than reproducing the output. The next model cannot see the originals, so nothing it would need to act on may be lost.";

const DEGRADED_TEXT_LIMIT: usize = 2_000;
pub const TRANSCRIPT_PAYLOAD_LIMIT: usize = 2_000;
const COMPACT_PAYLOAD_LIMIT: usize = 280;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompactionPrompt {
    pub prompt: String,
    pub system: String,
}

/// Static prompt text added around checkpoint and conversation content.
pub fn compaction_prompt_envelope() -> CompactionPrompt {
    CompactionPrompt {
        prompt: format_compaction_prompt("", ""),
        system: COMPACTION_SYSTEM_PROMPT.to_string(),
    }
}

struct TranscriptEntry {
    content: String,
    role: &'static str,
}

/// Builds the compaction model input from checkpoint state and older messages. When the rendered
/// prompt exceeds `transcript_budget_tokens`, conversational text is capped oldest-first until
/// the prompt fits; the previous checkpoint is never truncated.
pub fn create_compaction_prompt(
    messages: &[ModelMessage],
    previous_checkpoint: Option<&str>,
    transcript_budget_tokens: Option<f64>,
) -> CompactionPrompt {
    let mut entries: Vec<TranscriptEntry> = messages
        .iter()
        .map(|message| TranscriptEntry {
            content: render_compaction_message_content(message, None),
            role: message.role(),
        })
        .collect();
    degrade_oversized_transcript(
        messages,
        previous_checkpoint,
        transcript_budget_tokens,
        &mut entries,
    );
    CompactionPrompt {
        prompt: format_compaction_prompt(
            previous_checkpoint.map(str::trim).unwrap_or("(none)"),
            &format_compaction_transcript(&entries),
        ),
        system: COMPACTION_SYSTEM_PROMPT.to_string(),
    }
}

fn degrade_oversized_transcript(
    messages: &[ModelMessage],
    previous_checkpoint: Option<&str>,
    budget: Option<f64>,
    entries: &mut [TranscriptEntry],
) {
    let Some(budget) = budget else {
        return;
    };
    let full_prompt = format_compaction_prompt(
        previous_checkpoint.map(str::trim).unwrap_or("(none)"),
        &format_compaction_transcript(entries),
    );
    let mut excess_tokens = estimate_tokens(&full_prompt) - budget;
    for (index, entry) in entries.iter_mut().enumerate() {
        if excess_tokens <= 0.0 {
            break;
        }
        let Some(message) = messages.get(index) else {
            continue;
        };
        let degraded = render_compaction_message_content(message, Some(DEGRADED_TEXT_LIMIT));
        if js_length(&degraded) >= js_length(&entry.content) {
            continue;
        }
        excess_tokens -= (js_length(&entry.content) as f64 - js_length(&degraded) as f64) / 4.0;
        entry.content = degraded;
    }
}

fn format_compaction_prompt(previous_checkpoint: &str, transcript: &str) -> String {
    format!(
        "<previous-checkpoint>\n{previous_checkpoint}\n</previous-checkpoint>\n\n<conversation>\nConversation transcript:\n{transcript}\n</conversation>\n\n{COMPACTION_CHECKPOINT_PROMPT}"
    )
}

fn format_compaction_transcript(entries: &[TranscriptEntry]) -> String {
    let sections: Vec<String> = entries
        .iter()
        .filter(|entry| !entry.content.trim().is_empty())
        .map(|entry| format!("### {}\n{}", entry.role, entry.content.trim()))
        .collect();
    if sections.is_empty() {
        "(empty)".to_string()
    } else {
        sections.join("\n\n")
    }
}

fn render_compaction_message_content(
    message: &ModelMessage,
    conversation_text_limit: Option<usize>,
) -> String {
    match message {
        ModelMessage::System { content, .. } => {
            render_conversation_text(content, conversation_text_limit)
        }
        ModelMessage::User { content, .. } => match content {
            UserMessageContent::Text(text) => {
                render_conversation_text(text, conversation_text_limit)
            }
            UserMessageContent::Parts(parts) => join_parts(parts.iter().map(|part| match part {
                UserContentPart::Text { text, .. } => {
                    render_conversation_text(text, conversation_text_limit)
                }
                UserContentPart::File {
                    filename,
                    media_type,
                    ..
                } => render_attached_file_stub(filename.as_deref(), media_type),
                UserContentPart::Image { media_type, .. } => {
                    render_attached_file_stub(None, media_type.as_deref().unwrap_or("image"))
                }
            })),
        },
        ModelMessage::Assistant { content, .. } => match content {
            AssistantMessageContent::Text(text) => {
                render_conversation_text(text, conversation_text_limit)
            }
            AssistantMessageContent::Parts(parts) => {
                join_parts(parts.iter().map(|part| match part {
                    AssistantContentPart::Text { text, .. } => {
                        render_conversation_text(text, conversation_text_limit)
                    }
                    AssistantContentPart::Reasoning { .. } => String::new(),
                    AssistantContentPart::File {
                        filename,
                        media_type,
                        ..
                    } => render_attached_file_stub(filename.as_deref(), media_type),
                    AssistantContentPart::ToolCall {
                        tool_name, input, ..
                    } => {
                        render_transcript_tool_call(tool_name, Some(input), conversation_text_limit)
                    }
                    AssistantContentPart::ToolResult {
                        tool_name, output, ..
                    } => render_transcript_tool_result(tool_name, output, conversation_text_limit),
                    AssistantContentPart::ToolApprovalRequest { .. } => String::new(),
                }))
            }
        },
        ModelMessage::Tool { content, .. } => join_parts(content.iter().map(|part| match part {
            ToolContentPart::ToolResult {
                tool_name, output, ..
            } => render_transcript_tool_result(tool_name, output, conversation_text_limit),
            ToolContentPart::ToolApprovalResponse { .. } => String::new(),
        })),
    }
}

fn join_parts(parts: impl Iterator<Item = String>) -> String {
    parts
        .filter(|summary| !summary.is_empty())
        .collect::<Vec<_>>()
        .join("\n")
        .trim()
        .to_string()
}

fn render_transcript_tool_call(
    tool_name: &str,
    input: Option<&JsonValue>,
    conversation_text_limit: Option<usize>,
) -> String {
    let limit = if conversation_text_limit.is_none() {
        TRANSCRIPT_PAYLOAD_LIMIT
    } else {
        COMPACT_PAYLOAD_LIMIT
    };
    let rendered = render_payload(input, limit);
    if rendered.is_empty() {
        format!("Called {tool_name}")
    } else {
        format!("Called {tool_name} with {rendered}")
    }
}

fn render_transcript_tool_result(
    tool_name: &str,
    output: &ToolResultOutput,
    conversation_text_limit: Option<usize>,
) -> String {
    let limit = if conversation_text_limit.is_none() {
        TRANSCRIPT_PAYLOAD_LIMIT
    } else {
        COMPACT_PAYLOAD_LIMIT
    };
    let status = if crate::action_result_helpers::is_tool_result_error(output) {
        "errored"
    } else {
        "returned"
    };
    let rendered = render_tool_result_output(output, limit);
    if rendered.is_empty() {
        format!("Tool {tool_name} {status}")
    } else {
        format!("Tool {tool_name} {status} {rendered}")
    }
}

/// A `content` tool output carries model-facing parts whose file payloads are base64: they
/// render as the same stub used for message file parts; text parts stay raw.
fn render_tool_result_output(output: &ToolResultOutput, limit: usize) -> String {
    match output {
        ToolResultOutput::Content { value } => {
            let rendered = value
                .iter()
                .map(|part| match part {
                    ToolResultContentPart::Text { text } => text.clone(),
                    ToolResultContentPart::Media { media_type, .. } => {
                        render_attached_file_stub(None, media_type)
                    }
                    ToolResultContentPart::FileData {
                        media_type,
                        filename,
                        ..
                    } => render_attached_file_stub(filename.as_deref(), media_type),
                })
                .filter(|entry| !entry.is_empty())
                .collect::<Vec<_>>()
                .join(" ");
            cap_text(&rendered, limit)
        }
        other => render_payload(
            Some(&serde_json::to_value(other).expect("serializes")),
            limit,
        ),
    }
}

/// Replaces the file parts of a `content` tool output with their text stubs.
pub fn stub_content_output_file_parts(output: &ToolResultOutput) -> ToolResultOutput {
    let ToolResultOutput::Content { value } = output else {
        return output.clone();
    };
    let mut changed = false;
    let stubbed = value
        .iter()
        .map(|part| match part {
            ToolResultContentPart::Text { .. } => part.clone(),
            ToolResultContentPart::Media { media_type, .. } => {
                changed = true;
                ToolResultContentPart::Text {
                    text: render_attached_file_stub(None, media_type),
                }
            }
            ToolResultContentPart::FileData {
                media_type,
                filename,
                ..
            } => {
                changed = true;
                ToolResultContentPart::Text {
                    text: render_attached_file_stub(filename.as_deref(), media_type),
                }
            }
        })
        .collect();
    if changed {
        ToolResultOutput::Content { value: stubbed }
    } else {
        output.clone()
    }
}

fn render_payload(value: Option<&JsonValue>, limit: usize) -> String {
    match value {
        None => String::new(),
        Some(value) => cap_text(&serde_json::to_string(value).unwrap_or_default(), limit),
    }
}

/// One summarized-attachment surface for the checkpoint model.
pub fn render_attached_file_stub(filename: Option<&str>, media_type: &str) -> String {
    format!(
        "Attached file {} ({media_type})",
        filename.unwrap_or("attachment")
    )
}

fn render_conversation_text(value: &str, limit: Option<usize>) -> String {
    match limit {
        None => value.trim().to_string(),
        Some(limit) => cap_text(value, limit),
    }
}

/// Cuts a string to `limit` UTF-16 units without splitting a surrogate pair.
pub fn slice_utf16_safe(value: &str, limit: usize) -> String {
    if limit == 0 {
        return String::new();
    }
    if js_length(value) <= limit {
        return value.to_string();
    }
    let mut units = 0;
    let mut out = String::new();
    for ch in value.chars() {
        let width = ch.len_utf16();
        if units + width > limit {
            break;
        }
        units += width;
        out.push(ch);
    }
    out
}

fn cap_text(value: &str, limit: usize) -> String {
    let normalized = value.split_whitespace().collect::<Vec<_>>().join(" ");
    if js_length(&normalized) <= limit {
        return normalized;
    }
    format!("{}…", slice_utf16_safe(&normalized, limit).trim_end())
}
