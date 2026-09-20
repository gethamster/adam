//! History compaction (`harness/compaction.ts`).

use std::collections::BTreeMap;

use adam_context::keys::RuntimeModelReference;
use adam_definitions::context::CancelToken;
use adam_model::{ModelRequest, SharedModel, SystemMessage};
use adam_protocol::{
    AssistantContentPart, AssistantMessageContent, JsonObject, ModelMessage, ToolContentPart,
    UserMessageContent, UserMessageKind, js_length,
};

use crate::compaction_prompt::{
    COMPACTION_CHECKPOINT_MARKER, COMPACTION_RESUMPTION_MESSAGE, TRANSCRIPT_PAYLOAD_LIMIT,
    compaction_prompt_envelope, create_compaction_prompt, slice_utf16_safe,
    stub_content_output_file_parts,
};
use crate::error::{HarnessError, HarnessResult};
use crate::messages::{create_framework_user_message, is_framework_user_message};
use crate::token_estimate::estimate_tokens;
use crate::types::{CompactionConfig, ResolveModelFn};

const COMPACTION_SUMMARY_RESERVE_TOKENS: f64 = 2_048.0;

/// Static envelope estimate for the summarization call.
pub fn compaction_prompt_overhead_tokens() -> f64 {
    let envelope = compaction_prompt_envelope();
    estimate_tokens(&[
        ModelMessage::system(envelope.system),
        create_framework_user_message(UserMessageKind::ContextCompaction, envelope.prompt),
    ])
}

/// Best available input-token count: the model-reported count from the last step plus a rough
/// estimate of whatever was appended since.
pub fn get_input_token_count(
    messages: &[ModelMessage],
    config: &CompactionConfig,
    request_envelope_tokens: f64,
    previous_envelope_tokens: f64,
) -> f64 {
    match (
        config.last_known_input_tokens,
        config.last_known_prompt_message_count,
    ) {
        (Some(prior), Some(prior_count)) if prior_count <= messages.len() => {
            prior as f64
                + estimate_tokens(&messages[prior_count..])
                + (request_envelope_tokens - previous_envelope_tokens).max(0.0)
        }
        _ => estimate_tokens(messages) + request_envelope_tokens,
    }
}

/// True when the history plus the fixed compaction-prompt envelope exceed the threshold.
pub fn should_compact(
    messages: &[ModelMessage],
    config: &CompactionConfig,
    request_envelope_tokens: f64,
    previous_envelope_tokens: f64,
) -> bool {
    !messages.is_empty()
        && get_input_token_count(
            messages,
            config,
            request_envelope_tokens,
            previous_envelope_tokens,
        ) + compaction_prompt_overhead_tokens()
            > config.threshold as f64
}

pub struct ResolvedCompactionModel {
    pub model: SharedModel,
    pub provider_options: Option<JsonObject>,
}

/// Resolves the model used to summarize older context during compaction.
pub async fn resolve_compaction_model(
    compaction_model_reference: Option<&RuntimeModelReference>,
    model: &SharedModel,
    model_reference: &RuntimeModelReference,
    resolve_model: &ResolveModelFn,
) -> HarnessResult<ResolvedCompactionModel> {
    let reference = compaction_model_reference.unwrap_or(model_reference);
    let resolved = if reference == model_reference {
        model.clone()
    } else {
        resolve_model(reference.clone(), None).await?
    };
    Ok(ResolvedCompactionModel {
        model: resolved,
        provider_options: crate::provider_safety::reference_provider_options(reference),
    })
}

struct HeuristicInput<'a> {
    config: &'a CompactionConfig,
    conversation: &'a [ModelMessage],
    older: &'a [ModelMessage],
    previous_checkpoint: Option<&'a str>,
    recent: &'a [ModelMessage],
    token_estimate_adjustment: f64,
}

enum ThresholdRuler {
    Estimate,
    ShouldCompact,
}

fn evaluate_threshold(
    messages: &[ModelMessage],
    config: &CompactionConfig,
    ruler: ThresholdRuler,
    token_estimate_adjustment: f64,
) -> bool {
    let overhead = match ruler {
        ThresholdRuler::ShouldCompact => compaction_prompt_overhead_tokens(),
        ThresholdRuler::Estimate => 0.0,
    };
    estimate_tokens(messages) + overhead + token_estimate_adjustment <= config.threshold as f64
}

/// Caps oversized tool-result outputs in the older region while every message stays
/// structurally verbatim.
fn tool_result_cap_heuristic(input: &HeuristicInput<'_>) -> Option<Vec<ModelMessage>> {
    let checkpoint_head: Vec<ModelMessage> = match input.previous_checkpoint {
        None => vec![],
        Some(checkpoint) => vec![
            create_framework_user_message(
                UserMessageKind::ContextCompaction,
                COMPACTION_CHECKPOINT_MARKER,
            ),
            ModelMessage::assistant_text(checkpoint),
        ],
    };
    let mut candidate = checkpoint_head;
    candidate.extend(cap_tool_results(input.older));
    candidate.extend(input.recent.iter().cloned());
    let capped =
        with_resumption_guard(candidate, input.conversation, input.config.threshold as f64);
    evaluate_threshold(
        &capped,
        input.config,
        ThresholdRuler::ShouldCompact,
        input.token_estimate_adjustment,
    )
    .then_some(capped)
}

/// Compacts messages by escalation: heuristics first, then summarizing the older region with the
/// compaction model, keeping the recent tail verbatim when it fits, degrading it to text-only,
/// then shrinking the window.
pub async fn compact_messages(
    messages: &[ModelMessage],
    model: &SharedModel,
    config: &CompactionConfig,
    provider_options: Option<&JsonObject>,
    headers: BTreeMap<String, String>,
    abort: Option<&CancelToken>,
    force_summary: bool,
    history_input_token_count: Option<f64>,
) -> HarnessResult<Vec<ModelMessage>> {
    let (conversation, previous_checkpoint) = extract_previous_checkpoint(messages);
    let recent_config = if force_summary {
        CompactionConfig {
            recent_window_size: 1,
            ..config.clone()
        }
    } else {
        config.clone()
    };
    let mut keep = select_recent_window_size(&conversation, &recent_config);

    if !force_summary {
        let (older, recent) = split_messages_for_compaction(&conversation, keep);
        if older.is_empty() && previous_checkpoint.is_none() {
            return Ok(keep_non_tool_result_messages(&recent));
        }
        let token_estimate_adjustment = (history_input_token_count
            .unwrap_or_else(|| get_input_token_count(messages, config, 0.0, 0.0))
            - estimate_tokens(messages))
        .max(0.0);
        let heuristic_input = HeuristicInput {
            config,
            conversation: &conversation,
            older: &older,
            previous_checkpoint: previous_checkpoint.as_deref(),
            recent: &recent,
            token_estimate_adjustment,
        };
        if let Some(capped) = tool_result_cap_heuristic(&heuristic_input) {
            return Ok(capped);
        }
    }

    loop {
        let (older, recent) = split_messages_for_compaction(&conversation, keep);
        let summary_prompt = create_compaction_prompt(
            &older,
            previous_checkpoint.as_deref(),
            Some(config.threshold as f64),
        );
        let mut request = ModelRequest::new(vec![create_framework_user_message(
            UserMessageKind::ContextCompaction,
            summary_prompt.prompt,
        )]);
        request.system = vec![SystemMessage::new(summary_prompt.system)];
        request.provider_options = provider_options.cloned();
        request.headers = headers.clone();
        request.temperature = Some(0.0);
        request.abort = abort.cloned();
        let result = model.generate(request).await?;
        let text = result.text();
        if text.trim().is_empty() {
            return Err(HarnessError::message(format!(
                "The compaction model returned an empty summary. Finish reason: {}.",
                result
                    .finish_reason
                    .map(|reason| reason.as_str().to_string())
                    .unwrap_or_else(|| "unknown".into())
            )));
        }
        let summary_head = vec![
            create_framework_user_message(
                UserMessageKind::ContextCompaction,
                COMPACTION_CHECKPOINT_MARKER,
            ),
            ModelMessage::assistant_text(text),
        ];
        let mut verbatim = summary_head.clone();
        verbatim.extend(recent.iter().cloned());
        let verbatim = with_resumption_guard(verbatim, &conversation, config.threshold as f64);
        if evaluate_threshold(&verbatim, config, ThresholdRuler::Estimate, 0.0) {
            return Ok(verbatim);
        }
        let mut stripped = summary_head;
        stripped.extend(keep_non_tool_result_messages(&recent));
        let stripped = with_resumption_guard(stripped, &conversation, config.threshold as f64);
        if evaluate_threshold(&stripped, config, ThresholdRuler::Estimate, 0.0) || keep == 0 {
            return Ok(stripped);
        }
        keep -= 1;
    }
}

const CAPPED_RESULT_ANNOTATION: &str = "[Truncated by eve: tool result reduced during context compaction. Re-run the tool if you need the full output.]";

fn cap_tool_results(messages: &[ModelMessage]) -> Vec<ModelMessage> {
    messages
        .iter()
        .map(|message| {
            let ModelMessage::Tool {
                content,
                provider_options,
            } = message
            else {
                return message.clone();
            };
            let mut changed = false;
            let capped: Vec<ToolContentPart> = content
                .iter()
                .map(|part| {
                    let ToolContentPart::ToolResult {
                        tool_call_id,
                        tool_name,
                        output,
                        provider_options,
                    } = part
                    else {
                        return part.clone();
                    };
                    let stubbed = stub_content_output_file_parts(output);
                    let serialized = serde_json::to_string(&stubbed).unwrap_or_default();
                    if js_length(&serialized) <= TRANSCRIPT_PAYLOAD_LIMIT {
                        if stubbed == *output {
                            return part.clone();
                        }
                        changed = true;
                        return ToolContentPart::ToolResult {
                            tool_call_id: tool_call_id.clone(),
                            tool_name: tool_name.clone(),
                            output: stubbed,
                            provider_options: provider_options.clone(),
                        };
                    }
                    changed = true;
                    ToolContentPart::ToolResult {
                        tool_call_id: tool_call_id.clone(),
                        tool_name: tool_name.clone(),
                        output: adam_protocol::ToolResultOutput::Text {
                            value: format!(
                                "{CAPPED_RESULT_ANNOTATION}\n\n{}",
                                slice_utf16_safe(&serialized, TRANSCRIPT_PAYLOAD_LIMIT)
                            ),
                        },
                        provider_options: provider_options.clone(),
                    }
                })
                .collect();
            if changed {
                ModelMessage::Tool {
                    content: capped,
                    provider_options: provider_options.clone(),
                }
            } else {
                message.clone()
            }
        })
        .collect()
}

/// Providers that reject assistant-final requests need compaction to resume from a user turn:
/// replay the conversation's last real user message when compaction folded it away, else
/// "Continue.".
fn with_resumption_guard(
    mut messages: Vec<ModelMessage>,
    conversation: &[ModelMessage],
    threshold: f64,
) -> Vec<ModelMessage> {
    let last_role = messages.last().map(ModelMessage::role);
    let replay = find_last_real_user_message(conversation);
    let already_kept = replay.as_ref().is_some_and(|replay| {
        messages.iter().any(|message| match (message, replay) {
            (ModelMessage::User { content: a, .. }, ModelMessage::User { content: b, .. }) => {
                a == b
            }
            _ => false,
        })
    });
    if let Some(role) = last_role
        && role != "assistant"
    {
        if role == "tool"
            && let Some(replay) = &replay
            && !already_kept
            && estimate_tokens(std::slice::from_ref(replay)) <= threshold
        {
            messages.push(replay.clone());
        }
        return messages;
    }
    match replay {
        Some(replay) if !already_kept => messages.push(replay),
        _ => messages.push(create_framework_user_message(
            UserMessageKind::ExecutionContinuation,
            COMPACTION_RESUMPTION_MESSAGE,
        )),
    }
    messages
}

/// Latest user message authored by the user rather than the framework.
fn find_last_real_user_message(conversation: &[ModelMessage]) -> Option<ModelMessage> {
    conversation
        .iter()
        .rev()
        .find(|message| {
            matches!(
                message,
                ModelMessage::User {
                    content: UserMessageContent::Text(_),
                    ..
                }
            ) && !is_framework_user_message(message)
        })
        .cloned()
}

fn extract_previous_checkpoint(messages: &[ModelMessage]) -> (Vec<ModelMessage>, Option<String>) {
    let marker_matches = matches!(
        messages.first(),
        Some(ModelMessage::User {
            content: UserMessageContent::Text(text),
            ..
        }) if text == COMPACTION_CHECKPOINT_MARKER
    );
    match (marker_matches, messages.get(1)) {
        (true, Some(checkpoint @ ModelMessage::Assistant { .. })) => (
            messages[2..].to_vec(),
            Some(assistant_message_text(checkpoint)),
        ),
        _ => (messages.to_vec(), None),
    }
}

/// The kept tail for a compacted history: recent messages with tool activity removed.
fn keep_non_tool_result_messages(messages: &[ModelMessage]) -> Vec<ModelMessage> {
    let mut kept = Vec::new();
    for message in messages {
        match message {
            ModelMessage::Tool { .. } => continue,
            ModelMessage::Assistant { .. } => {
                let text = assistant_message_text(message);
                if !text.is_empty() {
                    kept.push(ModelMessage::assistant_text(text));
                }
            }
            other => kept.push(other.clone()),
        }
    }
    kept
}

fn assistant_message_text(message: &ModelMessage) -> String {
    match message {
        ModelMessage::Assistant {
            content: AssistantMessageContent::Text(text),
            ..
        } => text.trim().to_string(),
        ModelMessage::Assistant {
            content: AssistantMessageContent::Parts(parts),
            ..
        } => parts
            .iter()
            .filter_map(|part| match part {
                AssistantContentPart::Text { text, .. } => Some(text.as_str()),
                _ => None,
            })
            .collect::<String>()
            .trim()
            .to_string(),
        _ => String::new(),
    }
}

fn select_recent_window_size(messages: &[ModelMessage], config: &CompactionConfig) -> usize {
    let max_keep = config
        .recent_window_size
        .min(messages.len().saturating_sub(1));
    let reserve = resolve_compaction_summary_reserve(config);
    let mut keep = 0;
    let mut recent_tokens = 0.0;
    for message in messages.iter().rev() {
        if keep >= max_keep {
            break;
        }
        let message_tokens = estimate_tokens(std::slice::from_ref(message));
        if recent_tokens + message_tokens + reserve > config.threshold as f64 {
            break;
        }
        recent_tokens += message_tokens;
        keep += 1;
    }
    keep
}

fn resolve_compaction_summary_reserve(config: &CompactionConfig) -> f64 {
    COMPACTION_SUMMARY_RESERVE_TOKENS.min((64.0f64).max((config.threshold as f64 / 4.0).floor()))
}

/// The recent tail must not open with tool results whose calls fall in the older region.
fn split_messages_for_compaction(
    messages: &[ModelMessage],
    keep: usize,
) -> (Vec<ModelMessage>, Vec<ModelMessage>) {
    if keep == 0 {
        return (messages.to_vec(), Vec::new());
    }
    let mut split = messages.len().saturating_sub(keep);
    while split < messages.len() && matches!(messages[split], ModelMessage::Tool { .. }) {
        split += 1;
    }
    (messages[..split].to_vec(), messages[split..].to_vec())
}
