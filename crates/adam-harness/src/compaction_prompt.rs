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
        // Keep as much of an oversized current-message middle as this prompt can hold.
        // The slack absorbs rounding instead of unnecessarily degrading the next entry.
        let limit = js_length(&entry.content)
            .saturating_sub((excess_tokens * 4.0).ceil() as usize)
            .saturating_sub(64)
            .max(DEGRADED_TEXT_LIMIT);
        let degraded = render_compaction_message_content(message, Some(limit));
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
                    AssistantContentPart::Custom { .. }
                    | AssistantContentPart::ToolApprovalRequest { .. } => String::new(),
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

/// Content-output files render as attachment stubs without copying inline bytes or provider
/// references into the compaction prompt; text parts stay raw.
fn render_tool_result_output(output: &ToolResultOutput, limit: usize) -> String {
    match output {
        ToolResultOutput::Content { value } => {
            let rendered = value
                .iter()
                .map(|part| match part {
                    ToolResultContentPart::Text { text, .. } => text.clone(),
                    ToolResultContentPart::Media { media_type, .. } => {
                        render_attached_file_stub(None, media_type)
                    }
                    ToolResultContentPart::File {
                        media_type,
                        filename,
                        ..
                    }
                    | ToolResultContentPart::FileData {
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
                    provider_options: None,
                }
            }
            ToolResultContentPart::File {
                media_type,
                filename,
                ..
            }
            | ToolResultContentPart::FileData {
                media_type,
                filename,
                ..
            } => {
                changed = true;
                ToolResultContentPart::Text {
                    text: render_attached_file_stub(filename.as_deref(), media_type),
                    provider_options: None,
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

/// Bounded UTF16-safe summary text, retaining both ends when the omission note fits.
pub(crate) fn clip_middle_utf16_safe(value: &str, limit: usize) -> String {
    let length = js_length(value);
    if length <= limit {
        return value.into();
    }
    if limit < 40 {
        return slice_utf16_safe(value, limit);
    }
    let mut keep = limit.saturating_sub(40);
    loop {
        let prefix = slice_utf16_safe(value, keep / 2);
        let mut units = 0;
        let mut start = value.len();
        for (index, ch) in value.char_indices().rev() {
            if units + ch.len_utf16() > keep - keep / 2 {
                break;
            }
            units += ch.len_utf16();
            start = index;
        }
        let suffix = &value[start..];
        let omitted = length - js_length(&prefix) - js_length(suffix);
        let clipped = format!("{prefix}\n… [{omitted} chars omitted] …\n{suffix}");
        if js_length(&clipped) <= limit {
            return clipped;
        }
        if keep == 0 {
            return slice_utf16_safe(value, limit);
        }
        keep -= 1;
    }
}

fn cap_text(value: &str, limit: usize) -> String {
    let normalized = value.split_whitespace().collect::<Vec<_>>().join(" ");
    if js_length(&normalized) <= limit {
        return normalized;
    }
    format!("{}…", slice_utf16_safe(&normalized, limit).trim_end())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn user(text: impl Into<String>) -> ModelMessage {
        ModelMessage::user_text(text)
    }

    fn tool_result(tool_name: &str, output: ToolResultOutput) -> ModelMessage {
        ModelMessage::Tool {
            content: vec![ToolContentPart::ToolResult {
                tool_call_id: "call-1".into(),
                tool_name: tool_name.into(),
                output,
                provider_options: None,
            }],
            provider_options: None,
        }
    }

    // --- createCompactionPrompt ---

    #[test]
    fn preserves_the_previous_checkpoint_without_applying_transcript_truncation() {
        let marker_after_text_limit = "CRITICAL_STATE_AFTER_280_CHARACTERS";
        let previous_checkpoint =
            format!("{}{marker_after_text_limit}", "completed work ".repeat(24));

        let result =
            create_compaction_prompt(&[user("New evidence")], Some(&previous_checkpoint), None);

        assert_eq!(result.system, compaction_prompt_envelope().system);
        assert!(
            result
                .prompt
                .contains(&format!("<previous-checkpoint>\n{previous_checkpoint}"))
        );
        assert!(result.prompt.contains(marker_after_text_limit));
    }

    #[test]
    fn passes_tool_payloads_to_the_summarizer_raw_so_it_can_judge_what_matters() {
        let messages = vec![
            ModelMessage::Assistant {
                content: AssistantMessageContent::Parts(vec![AssistantContentPart::ToolCall {
                    tool_call_id: "call-1".into(),
                    tool_name: "search".into(),
                    input: json!({"query": "debug"}),
                    provider_executed: None,
                    provider_options: None,
                }]),
                provider_options: None,
            },
            tool_result(
                "search",
                ToolResultOutput::Json {
                    value: json!(["alpha", "beta", "gamma", "delta"]),
                },
            ),
        ];

        let result = create_compaction_prompt(&messages, None, None);

        assert!(result.prompt.contains("Conversation transcript:"));
        assert!(result.prompt.contains("### assistant"));
        // Raw clipped JSON, not a pre-digested skeleton: the checkpoint model decides which
        // parts of a payload matter.
        assert!(
            result
                .prompt
                .contains(r#"Called search with {"query":"debug"}"#)
        );
        assert!(result.prompt.contains("\"alpha\""));
        assert!(result.prompt.contains("\"delta\""));
    }

    #[test]
    fn clips_oversized_tool_payloads_instead_of_reproducing_them() {
        let big = "match line ".repeat(1_000);
        let messages = vec![tool_result(
            "grep",
            ToolResultOutput::Json {
                value: json!({ "content": big }),
            },
        )];

        let result = create_compaction_prompt(&messages, None, None);

        assert!(result.prompt.contains("Tool grep returned"));
        assert!(result.prompt.contains("match line"));
        assert!(!result.prompt.contains(&big));
        assert!(result.prompt.contains('…'));
    }

    #[test]
    fn stubs_content_output_file_parts_instead_of_reproducing_base64() {
        let base64 = "iVBORw0KGgo".repeat(500);
        let messages = vec![tool_result(
            "render_pixel",
            ToolResultOutput::Content {
                value: vec![
                    ToolResultContentPart::Text {
                        text: "Rendered pixel for smoke-test:".into(),
                        provider_options: None,
                    },
                    ToolResultContentPart::FileData {
                        data: base64,
                        filename: Some("pixel.png".into()),
                        media_type: "image/png".into(),
                        provider_options: None,
                    },
                ],
            },
        )];

        let result = create_compaction_prompt(&messages, None, None);

        assert!(result.prompt.contains(
            "Tool render_pixel returned Rendered pixel for smoke-test: Attached file pixel.png (image/png)"
        ));
        assert!(!result.prompt.contains("iVBORw0KGgo"));
    }

    #[test]
    fn reference_file_compaction_keeps_attachment_identity_without_provider_ids() {
        let output = ToolResultOutput::Content {
            value: vec![ToolResultContentPart::File {
                data: adam_protocol::FileData::Tagged(adam_protocol::TaggedFileData::Reference {
                    reference: json!({"anthropic":"private-file-id"}),
                }),
                media_type: "application/pdf".into(),
                filename: Some("report.pdf".into()),
                provider_options: None,
            }],
        };
        let messages = vec![tool_result("report", output.clone())];
        let prompt = create_compaction_prompt(&messages, None, None).prompt;
        assert!(prompt.contains("Attached file report.pdf (application/pdf)"));
        assert!(!prompt.contains("private-file-id"));
        assert_eq!(
            stub_content_output_file_parts(&output),
            ToolResultOutput::Content {
                value: vec![ToolResultContentPart::Text {
                    text: "Attached file report.pdf (application/pdf)".into(),
                    provider_options: None
                }]
            }
        );
        assert!(
            serde_json::to_string(&output)
                .unwrap()
                .contains("private-file-id")
        );
    }

    #[test]
    fn stubs_content_output_file_parts_without_filenames_as_attachments() {
        let messages = vec![tool_result(
            "screenshot",
            ToolResultOutput::Content {
                value: vec![ToolResultContentPart::FileData {
                    data: "aGVsbG8=".into(),
                    filename: None,
                    media_type: "image/jpeg".into(),
                    provider_options: None,
                }],
            },
        )];

        let result = create_compaction_prompt(&messages, None, None);

        assert!(
            result
                .prompt
                .contains("Tool screenshot returned Attached file attachment (image/jpeg)")
        );
        assert!(!result.prompt.contains("aGVsbG8="));
    }

    #[test]
    fn renders_conversational_text_verbatim_regardless_of_length() {
        // A delegated task message destroyed here is unrecoverable after the first compaction,
        // so user/assistant text must reach the summarizer whole.
        let task_tail = "CRITICAL_REQUIREMENT_AFTER_280_CHARACTERS";
        let task = format!("{}{task_tail}", "do the following work item. ".repeat(30));

        let result = create_compaction_prompt(
            &[
                user(task.clone()),
                ModelMessage::Assistant {
                    content: AssistantMessageContent::Parts(vec![AssistantContentPart::Text {
                        text: task.clone(),
                        provider_options: None,
                    }]),
                    provider_options: None,
                },
            ],
            None,
            None,
        );

        assert!(result.prompt.contains(task_tail));
        assert_eq!(result.prompt.split(task_tail).count(), 3);
    }

    #[test]
    fn degrades_the_oldest_conversational_text_first_under_budget_pressure() {
        let oldest = format!(
            "{}OLDEST_TAIL_MARKER",
            "oldest message padding. ".repeat(400)
        );
        let newest = format!(
            "{}NEWEST_TAIL_MARKER",
            "newest message padding. ".repeat(400)
        );

        // Fits one full entry plus a degraded one, but not both full.
        let result = create_compaction_prompt(&[user(oldest), user(newest)], None, Some(3_500.0));

        assert!(!result.prompt.contains("OLDEST_TAIL_MARKER"));
        assert!(result.prompt.contains("NEWEST_TAIL_MARKER"));
    }

    #[test]
    fn does_not_split_a_utf16_surrogate_pair_when_capping_degraded_conversational_text() {
        // 📥 is U+1F4E5 — two UTF-16 units. Its high surrogate sits exactly at the
        // degraded-text limit boundary (index 1999 of the 2000-unit cap).
        let content = format!("{}📥{}", "x".repeat(1999), " tail ".repeat(400));
        let result = create_compaction_prompt(&[user(content)], None, Some(100.0));

        assert!(!result.prompt.contains('📥'));
        assert!(result.prompt.contains(&format!("{}…", "x".repeat(1999))));
    }

    // --- sliceUtf16Safe ---

    #[test]
    fn steps_back_when_the_cut_falls_on_a_high_surrogate() {
        let value = format!("{}📥y", "x".repeat(1999));
        assert_eq!(js_length(&value), 1999 + 2 + 1);

        let sliced = slice_utf16_safe(&value, TRANSCRIPT_PAYLOAD_LIMIT);
        assert_eq!(sliced, "x".repeat(1999));
    }

    #[test]
    fn keeps_a_complete_astral_character_that_fits_inside_the_limit() {
        let value = format!("{}📥yyyy", "x".repeat(1998));
        let sliced = slice_utf16_safe(&value, TRANSCRIPT_PAYLOAD_LIMIT);
        assert_eq!(sliced, format!("{}📥", "x".repeat(1998)));
    }
}
