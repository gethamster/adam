//! History compaction (`harness/compaction.ts`).

use std::collections::BTreeMap;

use adam_context::keys::RuntimeModelReference;
use adam_definitions::context::CancelToken;
use adam_model::{ModelRequest, SharedModel, SystemMessage};
use adam_protocol::{
    AssistantContentPart, AssistantMessageContent, JsonObject, ModelMessage, ToolContentPart,
    UserContentPart, UserMessageContent, UserMessageKind, js_length,
};

use crate::compaction_prompt::{
    COMPACTION_CHECKPOINT_MARKER, COMPACTION_RESUMPTION_MESSAGE, TRANSCRIPT_PAYLOAD_LIMIT,
    clip_middle_utf16_safe, compaction_prompt_envelope, create_compaction_prompt, slice_utf16_safe,
    stub_content_output_file_parts,
};
use crate::error::{HarnessError, HarnessResult};
use crate::messages::{create_framework_user_message, is_framework_user_message};
use crate::token_estimate::estimate_tokens;
use crate::types::{CompactionConfig, ResolveModelFn};

const KEPT_TAIL_TOKENS: f64 = 20_000.0;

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
    compact_messages_with_start(
        messages,
        model,
        config,
        provider_options,
        headers,
        abort,
        force_summary,
        history_input_token_count,
        None,
        None,
    )
    .await
}

pub(crate) type CompactionStart = std::sync::Arc<
    dyn Fn() -> adam_definitions::BoxFuture<'static, HarnessResult<()>> + Send + Sync,
>;

pub(crate) async fn compact_messages_with_start(
    messages: &[ModelMessage],
    model: &SharedModel,
    config: &CompactionConfig,
    provider_options: Option<&JsonObject>,
    headers: BTreeMap<String, String>,
    abort: Option<&CancelToken>,
    force_summary: bool,
    history_input_token_count: Option<f64>,
    start: Option<CompactionStart>,
    summary_usage: Option<&crate::attempt_usage::SummaryUsage>,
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
    let budget = KEPT_TAIL_TOKENS.min((config.threshold / 2) as f64);
    let first = plan_tail(&conversation, &recent_config, budget);

    if !force_summary && first.fit.is_none() {
        let (older, recent) = split_messages_for_compaction(&conversation, first.keep);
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

    // A recent result must not consume the entire tail simply because it is recent.
    let capped = cap_tool_results(&conversation);
    let mut plan = plan_tail(&capped, &recent_config, budget);
    let awaited = crate::provider_tool_history::awaited_provider_tool_call_ids(&capped);
    if !awaited.is_empty() {
        // This existing provider continuation cannot append a replay after its tool results.
        // Its summary must receive the original request, not only a middle whose replay
        // would then be suppressed by the provider-history guard.
        plan.fit = None;
    }
    let required_tail = required_provider_tail(&capped, &awaited);
    if estimate_tokens(&required_tail) > budget {
        return Err(compaction_over_limit(config));
    }
    plan.keep = plan.keep.max(required_tail.len());
    let current = plan.current_index.and_then(|index| capped.get(index));
    let no_files = current.map(omit_files);
    let floor_request = no_files.as_ref().map(|message| {
        fit_current_message(message, 1.0)
            .map(|fit| fit.replay)
            .filter(|cut| {
                estimate_tokens(std::slice::from_ref(cut))
                    < estimate_tokens(std::slice::from_ref(message))
            })
            .unwrap_or_else(|| message.clone())
    });
    let floor = resume_after(
        checkpoint_with_tail("", &required_tail),
        floor_request.as_ref(),
        f64::INFINITY,
    );
    if !evaluate_threshold(&floor, config, ThresholdRuler::Estimate, 0.0) {
        return Err(compaction_over_limit(config));
    }

    let (mut older, recent) = split_messages_for_compaction(&capped, plan.keep);
    if let (Some(index), Some(fit)) = (plan.current_index, &plan.fit)
        && let Some(current) = older.get_mut(index)
    {
        *current = fit.cut.clone();
    }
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
    request.headers = headers;
    request.temperature = Some(0.0);
    request.abort = abort.cloned();
    if let Some(start) = &start {
        start().await?;
    }
    let observation = summary_usage
        .map(crate::attempt_usage::SummaryUsage::begin)
        .transpose()?;
    crate::usage_handoff::checkpoint_current().await?;
    let result = model.generate(request).await?;
    // Credit only a completed native receipt, before blank/fit validation can fail.
    if let (Some(usage), Some(observation)) = (summary_usage, observation) {
        usage.complete(observation, &result);
        crate::usage_handoff::checkpoint_current().await?;
    }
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
    let fits = |candidate: &[ModelMessage]| {
        evaluate_threshold(candidate, config, ThresholdRuler::Estimate, 0.0)
            && crate::provider_tool_history::awaited_provider_tool_call_ids(candidate) == awaited
    };
    // One paid summary, then only deterministic reductions. Never retry the same summary
    // because the tail got shorter, and never drop an unresolved provider continuation.
    for tail in [
        recent.clone(),
        keep_non_tool_result_messages(&recent),
        required_tail.clone(),
    ] {
        let candidate = resume_after(
            checkpoint_with_tail(&text, &tail),
            plan.replay.as_ref(),
            config.threshold as f64,
        );
        if fits(&candidate) {
            return Ok(candidate);
        }
    }
    if let Some(candidate) = fit_summary(&text, &required_tail, plan.replay.as_ref(), config, &fits)
    {
        return Ok(candidate);
    }
    let request_budget = config.threshold as f64
        - estimate_tokens(&resume_after(
            checkpoint_with_tail("", &required_tail),
            None,
            config.threshold as f64,
        ));
    let smaller = no_files.as_ref().map(|message| {
        fit_current_message(message, request_budget)
            .map(|fit| fit.replay)
            .unwrap_or_else(|| message.clone())
    });
    fit_summary(&text, &required_tail, smaller.as_ref(), config, &fits)
        .or_else(|| fit_summary(&text, &required_tail, floor_request.as_ref(), config, &fits))
        .ok_or_else(|| compaction_over_limit(config))
}

fn compaction_over_limit(config: &CompactionConfig) -> HarnessError {
    HarnessError::CompactionOverLimit {
        message: format!(
            "The instructions, tools and protected context leave only ~{} tokens for the conversation, too few to compact it while preserving the current request. Shorten the instructions, remove tools or trim context.",
            config.threshold,
        ),
    }
}

fn checkpoint_with_tail(summary: &str, tail: &[ModelMessage]) -> Vec<ModelMessage> {
    let mut messages = vec![
        create_framework_user_message(
            UserMessageKind::ContextCompaction,
            COMPACTION_CHECKPOINT_MARKER,
        ),
        ModelMessage::assistant_text(summary),
    ];
    messages.extend_from_slice(tail);
    messages
}

fn fit_summary(
    summary: &str,
    tail: &[ModelMessage],
    replay: Option<&ModelMessage>,
    config: &CompactionConfig,
    fits: &impl Fn(&[ModelMessage]) -> bool,
) -> Option<Vec<ModelMessage>> {
    let build = |units| {
        resume_after(
            checkpoint_with_tail(&clip_middle_utf16_safe(summary, units), tail),
            replay,
            config.threshold as f64,
        )
    };
    if !fits(&build(0)) {
        return None;
    }
    let (mut low, mut high) = (0, js_length(summary));
    while low < high {
        let mid = low + (high - low).div_ceil(2);
        if fits(&build(mid)) {
            low = mid;
        } else {
            high = mid - 1;
        }
    }
    Some(build(low))
}

fn required_provider_tail(
    messages: &[ModelMessage],
    awaited: &std::collections::HashSet<String>,
) -> Vec<ModelMessage> {
    messages.iter().position(|message| matches!(message,
        ModelMessage::Assistant { content: AssistantMessageContent::Parts(parts), .. }
            if parts.iter().any(|part| matches!(part,
                AssistantContentPart::ToolCall { tool_call_id, .. } if awaited.contains(tool_call_id)
            ))
    )).map(|index| messages[index..].to_vec()).unwrap_or_default()
}

struct FittedMessage {
    cut: ModelMessage,
    replay: ModelMessage,
}
struct TailPlan {
    current_index: Option<usize>,
    fit: Option<FittedMessage>,
    replay: Option<ModelMessage>,
    keep: usize,
}

fn plan_tail(history: &[ModelMessage], config: &CompactionConfig, budget: f64) -> TailPlan {
    let current_index = history.iter().rposition(|message| {
        matches!(message, ModelMessage::User { .. }) && !is_framework_user_message(message)
    });
    let current = current_index.and_then(|index| history.get(index));
    let fit = current.and_then(|message| fit_current_message(message, budget));
    let replay = fit
        .as_ref()
        .map(|fit| fit.replay.clone())
        .or_else(|| current.cloned());
    let mut keep = select_recent_window_size(history, config, budget);
    if let (Some(replay), Some(index)) = (&replay, current_index)
        && index < history.len().saturating_sub(keep)
    {
        keep = select_recent_window_size(
            history,
            config,
            (budget - estimate_tokens(std::slice::from_ref(replay))).max(0.0),
        );
    }
    TailPlan {
        current_index,
        fit,
        replay,
        keep,
    }
}

fn message_text(message: &ModelMessage) -> Option<String> {
    let ModelMessage::User { content, .. } = message else {
        return None;
    };
    match content {
        UserMessageContent::Text(text) => Some(text.clone()),
        UserMessageContent::Parts(parts) => {
            let texts: Vec<_> = parts
                .iter()
                .filter_map(|part| match part {
                    UserContentPart::Text { text, .. } => Some(text.as_str()),
                    _ => None,
                })
                .collect();
            (!texts.is_empty()).then(|| texts.concat())
        }
    }
}

fn fit_current_message(message: &ModelMessage, budget: f64) -> Option<FittedMessage> {
    let text = message_text(message)?;
    if budget <= 0.0 || estimate_tokens(std::slice::from_ref(message)) <= budget {
        return None;
    }
    let mut keep = ((budget * 4.0).floor() as usize).min(js_length(&text));
    while keep > 0 {
        let start = slice_utf16_safe(&text, keep / 5).len();
        let end = suffix_start(&text, keep - keep / 5);
        if start < end {
            let fit =
                split_message_text(message, start, end, &cut_note(js_length(&text[start..end])));
            if estimate_tokens(std::slice::from_ref(&fit.replay)) <= budget {
                return Some(fit);
            }
        }
        keep = ((keep as f64 * 0.9).floor() as usize).saturating_sub(1);
    }
    Some(split_message_text(
        message,
        0,
        text.len(),
        &cut_note(js_length(&text)),
    ))
}

fn cut_note(omitted: usize) -> String {
    format!(
        "\n\n[eve: {omitted} characters from the middle of this message were cut during context compaction to fit the context window.]\n\n"
    )
}

fn suffix_start(text: &str, units: usize) -> usize {
    let (mut kept, mut start) = (0, text.len());
    for (index, ch) in text.char_indices().rev() {
        if kept + ch.len_utf16() > units {
            break;
        }
        kept += ch.len_utf16();
        start = index;
    }
    start
}

fn split_message_text(
    message: &ModelMessage,
    start: usize,
    end: usize,
    note: &str,
) -> FittedMessage {
    let (mut cut, mut replay) = (message.clone(), message.clone());
    let ModelMessage::User { content, .. } = message else {
        unreachable!("native user message");
    };
    let (cut_content, replay_content) = match content {
        UserMessageContent::Text(text) => (
            UserMessageContent::Text(text[start..end].into()),
            UserMessageContent::Text(format!("{}{}{}", &text[..start], note, &text[end..])),
        ),
        UserMessageContent::Parts(parts) => {
            let (mut cut_parts, mut replay_parts) = (Vec::new(), Vec::new());
            let (mut offset, mut noted) = (0, false);
            for part in parts {
                let UserContentPart::Text { text, .. } = part else {
                    cut_parts.push(part.clone());
                    replay_parts.push(part.clone());
                    continue;
                };
                let from = start.saturating_sub(offset).min(text.len());
                let to = end.saturating_sub(offset).min(text.len()).max(from);
                offset += text.len();
                if to > from {
                    let mut middle = part.clone();
                    if let UserContentPart::Text { text: value, .. } = &mut middle {
                        *value = text[from..to].into();
                    }
                    cut_parts.push(middle);
                }
                let insert = to > from && !noted;
                if insert {
                    noted = true;
                }
                let kept = format!(
                    "{}{}{}",
                    &text[..from],
                    if insert { note } else { "" },
                    &text[to..]
                );
                if !kept.is_empty() {
                    let mut kept_part = part.clone();
                    if let UserContentPart::Text { text, .. } = &mut kept_part {
                        *text = kept;
                    }
                    replay_parts.push(kept_part);
                }
            }
            if !noted {
                replay_parts.push(UserContentPart::Text {
                    text: note.into(),
                    provider_options: None,
                });
            }
            (
                UserMessageContent::Parts(cut_parts),
                UserMessageContent::Parts(replay_parts),
            )
        }
    };
    if let ModelMessage::User { content, .. } = &mut cut {
        *content = cut_content;
    }
    if let ModelMessage::User { content, .. } = &mut replay {
        *content = replay_content;
    }
    FittedMessage { cut, replay }
}

fn omit_files(message: &ModelMessage) -> ModelMessage {
    let mut message = message.clone();
    if let ModelMessage::User {
        content: UserMessageContent::Parts(parts),
        ..
    } = &mut message
    {
        let mut noted = false;
        *parts = parts.iter().filter_map(|part| match part {
            UserContentPart::Text { .. } => Some(part.clone()),
            UserContentPart::File { .. } | UserContentPart::Image { .. } => {
                if noted { return None; }
                noted = true;
                Some(UserContentPart::Text {
                    text: "[eve: a file in this message was omitted during context compaction: it is too large for the context window.]".into(),
                    provider_options: None,
                })
            }
        }).collect();
    }
    message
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
                    let value = format!(
                        "{CAPPED_RESULT_ANNOTATION}\n\n{}",
                        slice_utf16_safe(&serialized, TRANSCRIPT_PAYLOAD_LIMIT),
                    );
                    let output = if crate::action_result_helpers::is_tool_result_error(output) {
                        adam_protocol::ToolResultOutput::ErrorText { value }
                    } else {
                        adam_protocol::ToolResultOutput::Text { value }
                    };
                    ToolContentPart::ToolResult {
                        tool_call_id: tool_call_id.clone(),
                        tool_name: tool_name.clone(),
                        output,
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
    messages: Vec<ModelMessage>,
    conversation: &[ModelMessage],
    threshold: f64,
) -> Vec<ModelMessage> {
    resume_after(
        messages,
        find_last_real_user_message(conversation).as_ref(),
        threshold,
    )
}

fn resume_after(
    mut messages: Vec<ModelMessage>,
    replay: Option<&ModelMessage>,
    threshold: f64,
) -> Vec<ModelMessage> {
    if crate::provider_tool_history::awaits_provider_tool_result(&messages) {
        return messages;
    }
    let last_role = messages.last().map(ModelMessage::role);
    let already_kept = replay.is_some_and(|replay| {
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
            && let Some(replay) = replay
            && !already_kept
            && estimate_tokens(std::slice::from_ref(replay)) <= threshold
            && !crate::provider_tool_history::awaits_provider_tool_result(&messages)
        {
            messages.push(replay.clone());
        }
        return messages;
    }
    match replay {
        Some(replay) if !already_kept => messages.push(replay.clone()),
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
            matches!(message, ModelMessage::User { .. }) && !is_framework_user_message(message)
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

fn select_recent_window_size(
    messages: &[ModelMessage],
    config: &CompactionConfig,
    budget: f64,
) -> usize {
    let max_keep = config
        .recent_window_size
        .min(messages.len().saturating_sub(1));
    let mut keep = 0;
    let mut recent_tokens = 0.0;
    for message in messages.iter().rev() {
        if keep >= max_keep {
            break;
        }
        let message_tokens = estimate_tokens(std::slice::from_ref(message));
        if recent_tokens + message_tokens > budget {
            break;
        }
        recent_tokens += message_tokens;
        keep += 1;
    }
    keep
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
    while split < messages.len() && opens_with_earlier_result(&messages[split]) {
        split += 1;
    }
    (messages[..split].to_vec(), messages[split..].to_vec())
}

fn opens_with_earlier_result(message: &ModelMessage) -> bool {
    match message {
        ModelMessage::Tool { .. } => true,
        ModelMessage::Assistant {
            content: AssistantMessageContent::Parts(parts),
            ..
        } => {
            let calls: std::collections::HashSet<_> = parts
                .iter()
                .filter_map(|part| match part {
                    AssistantContentPart::ToolCall { tool_call_id, .. } => Some(tool_call_id),
                    _ => None,
                })
                .collect();
            parts.iter().any(|part| matches!(part, AssistantContentPart::ToolResult { tool_call_id, .. } if !calls.contains(tool_call_id)))
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use adam_compiler::manifest::CompiledRuntimeModelReference;
    use adam_definitions::BoxFuture;
    use adam_definitions::agent::ModelRouting;
    use adam_model::{
        FinishReason, GenerateResult, GeneratedPart, LanguageModel, MockModel, ModelResult,
        ModelStream,
    };
    use adam_protocol::{
        AssistantContentPart, AssistantMessageContent, JsonValue, ToolResultContentPart,
        ToolResultOutput, UserMessageKind,
    };
    use indexmap::IndexMap;
    use parking_lot::Mutex;
    use serde_json::json;

    use crate::compaction_prompt::COMPACTION_CHECKPOINT_MARKER;
    use crate::messages::create_framework_user_message;
    use crate::token_estimate::estimate_tokens;

    const ROOMY: u64 = 100_000;

    fn config() -> CompactionConfig {
        CompactionConfig {
            recent_window_size: 2,
            threshold: 100,
            ..Default::default()
        }
    }

    fn user(text: impl Into<String>) -> ModelMessage {
        ModelMessage::user_text(text)
    }

    fn assistant(text: impl Into<String>) -> ModelMessage {
        ModelMessage::assistant_text(text)
    }

    fn compaction_marker(text: &str) -> ModelMessage {
        create_framework_user_message(UserMessageKind::ContextCompaction, text)
    }

    fn checkpoint_head(text: &str) -> Vec<ModelMessage> {
        vec![
            compaction_marker(COMPACTION_CHECKPOINT_MARKER),
            assistant(text),
        ]
    }

    /// An assistant tool-call message and its paired tool-result message.
    fn tool_exchange(
        call_id: &str,
        payload_chars: usize,
        prose: Option<&str>,
    ) -> [ModelMessage; 2] {
        let mut parts: Vec<AssistantContentPart> = Vec::new();
        if let Some(prose) = prose {
            parts.push(AssistantContentPart::Text {
                text: prose.to_string(),
                provider_options: None,
            });
        }
        parts.push(AssistantContentPart::ToolCall {
            tool_call_id: call_id.to_string(),
            tool_name: "grep".into(),
            input: json!({"pattern": "todo"}),
            provider_executed: None,
            provider_options: None,
        });
        [
            ModelMessage::Assistant {
                content: AssistantMessageContent::Parts(parts),
                provider_options: None,
            },
            ModelMessage::Tool {
                content: vec![ToolContentPart::ToolResult {
                    tool_call_id: call_id.to_string(),
                    tool_name: "grep".into(),
                    output: ToolResultOutput::Json {
                        value: json!({"content": "x".repeat(payload_chars)}),
                    },
                    provider_options: None,
                }],
                provider_options: None,
            },
        ]
    }

    fn message_text(message: &ModelMessage) -> String {
        serde_json::to_string(message).unwrap_or_default()
    }

    fn expect_well_formed_compaction(result: &[ModelMessage], threshold: u64) {
        let mut seen_call_ids: std::collections::HashSet<String> = Default::default();
        for message in result {
            match message {
                ModelMessage::Assistant {
                    content: AssistantMessageContent::Parts(parts),
                    ..
                } => {
                    for part in parts {
                        match part {
                            AssistantContentPart::ToolCall { tool_call_id, .. } => {
                                seen_call_ids.insert(tool_call_id.clone());
                            }
                            AssistantContentPart::ToolResult { tool_call_id, .. } => {
                                assert!(
                                    seen_call_ids.contains(tool_call_id),
                                    "orphaned tool_result"
                                );
                            }
                            _ => {}
                        }
                    }
                }
                ModelMessage::Tool { content, .. } => {
                    for part in content {
                        if let ToolContentPart::ToolResult { tool_call_id, .. } = part {
                            assert!(seen_call_ids.contains(tool_call_id), "orphaned tool_result");
                        }
                    }
                }
                _ => {}
            }
        }
        assert_ne!(
            result.last().map(ModelMessage::role),
            Some("assistant"),
            "history must not trail on assistant content"
        );
        if result.len() > 2 {
            assert!(estimate_tokens(result) <= threshold as f64);
        }
    }

    /// A model that records every request and answers with fixed text.
    struct RecordingModel {
        requests: Arc<Mutex<Vec<adam_model::ModelRequest>>>,
        text: String,
        finish_reason: FinishReason,
    }

    impl RecordingModel {
        fn new(text: &str) -> (Arc<Self>, Arc<Mutex<Vec<adam_model::ModelRequest>>>) {
            Self::with_finish_reason(text, FinishReason::Stop)
        }
        fn with_finish_reason(
            text: &str,
            finish_reason: FinishReason,
        ) -> (Arc<Self>, Arc<Mutex<Vec<adam_model::ModelRequest>>>) {
            let requests = Arc::new(Mutex::new(Vec::new()));
            let model = Arc::new(RecordingModel {
                requests: requests.clone(),
                text: text.to_string(),
                finish_reason,
            });
            (model, requests)
        }
    }

    impl LanguageModel for RecordingModel {
        fn provider(&self) -> &str {
            "eve-mock"
        }
        fn model_id(&self) -> &str {
            "recording"
        }
        fn stream(&self, _request: ModelRequest) -> BoxFuture<'_, ModelResult<ModelStream>> {
            unimplemented!("compaction only calls generate")
        }
        fn generate(&self, request: ModelRequest) -> BoxFuture<'_, ModelResult<GenerateResult>> {
            self.requests.lock().push(request);
            let text = self.text.clone();
            let finish_reason = self.finish_reason;
            Box::pin(async move {
                Ok(GenerateResult {
                    content: vec![GeneratedPart::Text {
                        text,
                        provider_metadata: None,
                    }],
                    finish_reason: Some(finish_reason),
                    ..Default::default()
                })
            })
        }
    }

    /// Counts summarization calls while answering with `summary`.
    fn summarizer(summary: &str) -> (SharedModel, Arc<Mutex<Vec<String>>>) {
        let prompts: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let sink = prompts.clone();
        let summary = summary.to_string();
        let model = MockModel::respond(move |request| {
            sink.lock().push(
                request
                    .messages
                    .iter()
                    .map(|message| message.text.clone())
                    .collect::<Vec<_>>()
                    .join("\n"),
            );
            summary.clone()
        });
        (Arc::new(model) as SharedModel, prompts)
    }

    struct Compacted {
        result: Vec<ModelMessage>,
        prompts: Vec<String>,
    }

    async fn compact(
        messages: &[ModelMessage],
        config: &CompactionConfig,
        summary: &str,
    ) -> Compacted {
        let (model, prompts) = summarizer(summary);
        let result = compact_messages(
            messages,
            &model,
            config,
            None,
            BTreeMap::new(),
            None,
            false,
            None,
        )
        .await
        .expect("compacted");
        expect_well_formed_compaction(&result, config.threshold);
        let prompts = prompts.lock().clone();
        Compacted { result, prompts }
    }

    fn compaction_config(
        recent_window_size: usize,
        threshold: u64,
        last_known_input_tokens: Option<u64>,
        last_known_prompt_message_count: Option<usize>,
    ) -> CompactionConfig {
        CompactionConfig {
            last_known_input_tokens,
            last_known_prompt_message_count,
            recent_window_size,
            threshold,
            threshold_percent: None,
        }
    }

    fn envelope_tokens() -> f64 {
        compaction_prompt_overhead_tokens()
    }

    fn heuristics_forbidden() -> u64 {
        envelope_tokens().floor() as u64
    }

    // --- estimateTokens ---

    #[test]
    fn estimates_based_on_serialized_character_length() {
        let messages = vec![user("a".repeat(400))];
        // JSON.stringify wraps the payload with struct chars; the estimate is serialized-length
        // / 4. The exact value matters less than the rough relationship to raw content length.
        assert!(estimate_tokens(&messages) >= 100.0);
        assert!(estimate_tokens(&messages) < 120.0);
    }

    #[test]
    fn treats_structured_payloads_as_denser_than_plain_text_of_similar_size() {
        let text = "a".repeat(400);
        let plain = vec![user(text.clone())];
        let structured = vec![ModelMessage::Tool {
            content: vec![ToolContentPart::ToolResult {
                tool_call_id: "call-1".into(),
                tool_name: "search".into(),
                output: ToolResultOutput::Json {
                    value: json!({"value": text}),
                },
                provider_options: None,
            }],
            provider_options: None,
        }];
        assert!(estimate_tokens(&structured) > estimate_tokens(&plain));
    }

    #[test]
    fn counts_structured_tool_result_payloads_when_they_grow() {
        let make = |value: String| {
            vec![ModelMessage::Tool {
                content: vec![ToolContentPart::ToolResult {
                    tool_call_id: "call-1".into(),
                    tool_name: "search".into(),
                    output: ToolResultOutput::Json {
                        value: json!({ "value": value }),
                    },
                    provider_options: None,
                }],
                provider_options: None,
            }]
        };
        assert!(estimate_tokens(&make("a".repeat(400))) > estimate_tokens(&make("a".into())));
    }

    #[test]
    fn counts_all_content_parts_including_reasoning() {
        // The simplified estimator uses serialized length / 4 with no type-specific skipping.
        let base = vec![ModelMessage::Assistant {
            content: AssistantMessageContent::Parts(vec![AssistantContentPart::ToolCall {
                tool_call_id: "call-1".into(),
                tool_name: "search".into(),
                input: json!({"query": "debug logs"}),
                provider_executed: None,
                provider_options: None,
            }]),
            provider_options: None,
        }];
        let mut with_reasoning = base.clone();
        with_reasoning.push(ModelMessage::Assistant {
            content: AssistantMessageContent::Parts(vec![AssistantContentPart::Reasoning {
                text: "chain of thought".into(),
                provider_options: None,
            }]),
            provider_options: None,
        });
        assert!(estimate_tokens(&base) > 0.0);
        assert!(estimate_tokens(&with_reasoning) > estimate_tokens(&base));
    }

    // --- getInputTokenCount ---

    #[test]
    fn prefers_the_last_known_exact_token_count_when_available() {
        let messages = vec![user("a".repeat(400))];
        let result = get_input_token_count(
            &messages,
            &compaction_config(2, 100, Some(42), Some(1)),
            0.0,
            0.0,
        );
        // No appended messages — the tail is empty and the exact prior count dominates.
        assert!(result >= 42.0);
        assert!(result < 43.0);
    }

    #[test]
    fn adds_appended_message_estimates_on_top_of_the_last_exact_prompt_count() {
        let messages = vec![user("a".repeat(400)), assistant("b".repeat(80))];
        let result = get_input_token_count(
            &messages,
            &compaction_config(2, 100, Some(42), Some(1)),
            0.0,
            0.0,
        );
        assert!(result > 42.0 + 20.0);
        assert!(result < 42.0 + 40.0);
    }

    #[test]
    fn counts_only_positive_envelope_growth_above_the_previous_provider_usage() {
        let messages = vec![user("unchanged")];
        let measured = compaction_config(2, 100, Some(8_000), Some(1));
        let empty: Vec<ModelMessage> = Vec::new();
        let stable = get_input_token_count(&messages, &measured, 3_000.0, 3_000.0);
        assert_eq!(stable, 8_000.0 + estimate_tokens(&empty));
        assert_eq!(
            get_input_token_count(&messages, &measured, 5_000.0, 3_000.0),
            stable + 2_000.0
        );
        assert_eq!(
            get_input_token_count(&messages, &measured, 1_000.0, 3_000.0),
            stable
        );
    }

    #[test]
    fn includes_the_full_envelope_when_provider_usage_cannot_describe_the_current_history() {
        let messages = vec![user("replacement")];
        assert_eq!(
            get_input_token_count(&messages, &config(), 3_000.0, 0.0),
            estimate_tokens(&messages) + 3_000.0
        );
        assert_eq!(
            get_input_token_count(
                &messages,
                &compaction_config(2, 100, Some(8_000), Some(5)),
                3_000.0,
                0.0
            ),
            estimate_tokens(&messages) + 3_000.0
        );
    }

    // --- shouldCompact ---

    #[test]
    fn returns_false_when_under_threshold() {
        let messages = vec![user("short")];
        assert!(!should_compact(
            &messages,
            &compaction_config(2, 1_000, None, None),
            0.0,
            0.0
        ));
    }

    #[test]
    fn returns_true_when_over_threshold() {
        let messages = vec![user("a".repeat(500))];
        assert!(should_compact(&messages, &config(), 0.0, 0.0));
    }

    #[test]
    fn uses_the_fixed_prompt_envelope_in_threshold_accounting() {
        let messages = vec![user("Continue the investigation.")];
        let compaction = compaction_config(2, 1_000, Some(200), Some(messages.len()));
        let active = get_input_token_count(&messages, &compaction, 0.0, 0.0);
        // adam's threshold is an integer token count, so the exact boundary is its ceiling.
        let boundary = (active + envelope_tokens()).ceil() as u64;

        assert!(!should_compact(
            &messages,
            &CompactionConfig {
                threshold: boundary,
                ..compaction.clone()
            },
            0.0,
            0.0
        ));
        assert!(should_compact(
            &messages,
            &CompactionConfig {
                threshold: boundary - 1,
                ..compaction
            },
            0.0,
            0.0
        ));
    }

    #[test]
    fn does_not_compact_an_empty_history_based_on_prompt_overhead_alone() {
        assert!(!should_compact(
            &[],
            &compaction_config(2, 0, None, None),
            0.0,
            0.0
        ));
    }

    // --- resolveCompactionModel ---

    fn model_reference(
        id: &str,
        provider_options: Option<IndexMap<String, JsonObject>>,
    ) -> RuntimeModelReference {
        RuntimeModelReference {
            model: CompiledRuntimeModelReference {
                id: id.into(),
                routing: ModelRouting::Gateway {
                    target: "test".into(),
                    byok: None,
                },
                context_window_tokens: None,
                max_output_tokens: None,
                provider_options,
                prompt_cache_ttl: None,
                source: None,
            },
            reasoning: None,
        }
    }

    fn provider_options(namespace: &str, value: JsonValue) -> IndexMap<String, JsonObject> {
        IndexMap::from([(
            namespace.to_string(),
            value.as_object().cloned().expect("object"),
        )])
    }

    #[tokio::test]
    async fn reuses_the_active_model_when_compaction_uses_the_same_reference() {
        let model: SharedModel = Arc::new(MockModel::text("unused"));
        let calls: Arc<Mutex<usize>> = Arc::new(Mutex::new(0));
        let sink = calls.clone();
        let resolve_model: ResolveModelFn = Arc::new(move |_reference, _instance| {
            *sink.lock() += 1;
            Box::pin(async { Ok(Arc::new(MockModel::text("other")) as SharedModel) })
        });
        let reference = model_reference(
            "main",
            Some(provider_options(
                "openai",
                json!({"reasoning": {"effort": "low"}}),
            )),
        );

        let result = resolve_compaction_model(None, &model, &reference, &resolve_model)
            .await
            .expect("resolved");

        assert!(Arc::ptr_eq(&result.model, &model));
        assert_eq!(
            result.provider_options,
            json!({"openai": {"reasoning": {"effort": "low"}}})
                .as_object()
                .cloned()
        );
        assert_eq!(*calls.lock(), 0);
    }

    #[tokio::test]
    async fn resolves_the_authored_compaction_model_when_configured() {
        let model: SharedModel = Arc::new(MockModel::text("main"));
        let summary_model: SharedModel = Arc::new(MockModel::text("summary"));
        let requested: Arc<Mutex<Vec<RuntimeModelReference>>> = Arc::new(Mutex::new(Vec::new()));
        let sink = requested.clone();
        let returned = summary_model.clone();
        let resolve_model: ResolveModelFn = Arc::new(move |reference, _instance| {
            sink.lock().push(reference);
            let returned = returned.clone();
            Box::pin(async move { Ok(returned) })
        });
        let compaction_reference = model_reference(
            "summary",
            Some(provider_options(
                "anthropic",
                json!({"thinking": {"budget_tokens": 128}}),
            )),
        );

        let result = resolve_compaction_model(
            Some(&compaction_reference),
            &model,
            &model_reference("main", None),
            &resolve_model,
        )
        .await
        .expect("resolved");

        assert!(Arc::ptr_eq(&result.model, &summary_model));
        assert_eq!(
            result.provider_options,
            json!({"anthropic": {"thinking": {"budget_tokens": 128}}})
                .as_object()
                .cloned()
        );
        assert_eq!(requested.lock().as_slice(), &[compaction_reference]);
    }

    // --- compactMessages: tool-result cap heuristic ---

    async fn summarizes_provider_measured_pressure(with_tool_output: bool) {
        let mut messages = checkpoint_head("Previous investigation checkpoint.");
        messages.push(user("Dense multilingual context ".repeat(30)));
        if with_tool_output {
            messages.extend(tool_exchange("call-0", 4_000, None));
        } else {
            messages.push(assistant("Evidence recorded."));
        }
        messages.push(user("Continue the investigation."));
        let measured = compaction_config(1, 20_000, Some(30_000), Some(messages.len() - 1));
        assert!(should_compact(&messages, &measured, 0.0, 0.0));
        assert!(estimate_tokens(&messages) + envelope_tokens() < measured.threshold as f64);

        let compacted = compact(&messages, &measured, "checkpoint text").await;

        assert_eq!(compacted.prompts.len(), 1);
        assert_eq!(compacted.result[1], assistant("checkpoint text"));
        assert_eq!(compacted.result.last(), messages.last());
        assert_eq!(compacted.result.len(), 3);
        assert!(!should_compact(
            &compacted.result,
            &compaction_config(1, 20_000, None, None),
            0.0,
            0.0
        ));
    }

    #[tokio::test]
    async fn summarizes_provider_measured_pressure_when_capping_is_insufficient_without_tool_output()
     {
        summarizes_provider_measured_pressure(false).await;
    }

    #[tokio::test]
    async fn summarizes_provider_measured_pressure_when_capping_is_insufficient_with_tool_output() {
        summarizes_provider_measured_pressure(true).await;
    }

    #[tokio::test]
    async fn accepts_capping_that_frees_enough_space_against_the_measured_input_count() {
        let mut messages = vec![user("Investigate.")];
        messages.extend(tool_exchange("large", 100_000, None));
        messages.push(user("Continue."));
        let measured = compaction_config(1, 20_000, Some(30_000), Some(messages.len()));
        assert!(should_compact(&messages, &measured, 0.0, 0.0));

        let compacted = compact(&messages, &measured, "checkpoint text").await;

        assert!(compacted.prompts.is_empty());
        assert_eq!(compacted.result.len(), messages.len());
        assert!(
            serde_json::to_string(&compacted.result)
                .unwrap()
                .contains("Truncated by eve")
        );
    }

    #[tokio::test]
    async fn ignores_unusable_prompt_counts_when_evaluating_capping() {
        for prompt_count in [None, Some(100)] {
            let mut messages = vec![user("Investigate.")];
            messages.extend(tool_exchange("large", 4_000, None));
            messages.push(user("Continue."));
            let compacted = compact(
                &messages,
                &compaction_config(1, 20_000, Some(30_000), prompt_count),
                "checkpoint text",
            )
            .await;
            assert!(compacted.prompts.is_empty(), "{prompt_count:?}");
        }
    }

    #[tokio::test]
    async fn credits_removed_history_against_an_explicit_history_only_token_floor() {
        let [call, result_message] = tool_exchange("large", 40_000, None);
        let messages = vec![user("investigate"), call, result_message, user("continue")];
        let (model, prompts) = summarizer("summary");
        let result = compact_messages(
            &messages,
            &model,
            &compaction_config(1, 10_000, None, None),
            None,
            BTreeMap::new(),
            None,
            false,
            Some(15_000.0),
        )
        .await
        .expect("compacted");

        assert!(prompts.lock().is_empty());
        assert!(estimate_tokens(&result) < 2_000.0);
        assert_eq!(
            result.iter().map(ModelMessage::role).collect::<Vec<_>>(),
            messages.iter().map(ModelMessage::role).collect::<Vec<_>>()
        );
    }

    #[tokio::test]
    async fn summarizes_when_a_no_op_cannot_satisfy_the_explicit_history_only_token_floor() {
        let (model, prompts) = summarizer("summary");
        compact_messages(
            &[user("earlier"), assistant("reply"), user("continue")],
            &model,
            &compaction_config(0, 2_000, None, None),
            None,
            BTreeMap::new(),
            None,
            false,
            Some(8_000.0),
        )
        .await
        .expect("compacted");

        assert_eq!(prompts.lock().len(), 1);
    }

    fn tool_result_text(message: &ModelMessage) -> String {
        let ModelMessage::Tool { content, .. } = message else {
            panic!("expected a tool message");
        };
        let ToolContentPart::ToolResult { output, .. } = &content[0] else {
            panic!("expected a tool result");
        };
        match output {
            ToolResultOutput::Text { value } | ToolResultOutput::ErrorText { value } => {
                value.clone()
            }
            other => serde_json::to_string(other).unwrap_or_default(),
        }
    }

    #[tokio::test]
    async fn caps_oversized_older_tool_results_in_place_without_calling_the_summarizer() {
        let [call, result_message] = tool_exchange("call-0", 4_000, Some("Searching first."));
        let messages = vec![
            user("investigate the bug"),
            call.clone(),
            result_message,
            user("what did you find?"),
        ];

        let compacted = compact(
            &messages,
            &compaction_config(1, ROOMY, None, None),
            "checkpoint text",
        )
        .await;

        assert!(compacted.prompts.is_empty());
        // Structure survives untouched: the assistant message keeps its prose and its tool-call
        // part, and the result stays a tool message.
        assert_eq!(compacted.result[0], user("investigate the bug"));
        assert_eq!(compacted.result[1], call);
        let value = tool_result_text(&compacted.result[2]);
        // Annotation leads; a real content prefix follows; the 4k bulk is gone.
        assert!(value.contains("Truncated by eve"));
        assert!(value.contains("xxx"));
        assert!(value.len() < 2_400);
        assert_eq!(compacted.result.last(), Some(&user("what did you find?")));
        assert!(!should_compact(
            &compacted.result,
            &compaction_config(1, ROOMY, None, None),
            0.0,
            0.0
        ));
    }

    #[tokio::test]
    async fn does_not_split_a_utf16_surrogate_pair_when_capping_tool_results() {
        // Serializing this output places 📥's high surrogate at index 1999 of the 2000-unit
        // TRANSCRIPT_PAYLOAD_LIMIT cut.
        let content = format!("{}📥{}", "x".repeat(1964), "y".repeat(500));
        let call = ModelMessage::Assistant {
            content: AssistantMessageContent::Parts(vec![AssistantContentPart::ToolCall {
                tool_call_id: "call-0".into(),
                tool_name: "grep".into(),
                input: json!({}),
                provider_executed: None,
                provider_options: None,
            }]),
            provider_options: None,
        };
        let result_message = ModelMessage::Tool {
            content: vec![ToolContentPart::ToolResult {
                tool_call_id: "call-0".into(),
                tool_name: "grep".into(),
                output: ToolResultOutput::Json {
                    value: json!({ "content": content }),
                },
                provider_options: None,
            }],
            provider_options: None,
        };
        let messages = vec![
            user("investigate"),
            call,
            result_message,
            user("what did you find?"),
        ];

        let compacted = compact(
            &messages,
            &compaction_config(1, ROOMY, None, None),
            "checkpoint text",
        )
        .await;

        assert!(compacted.prompts.is_empty());
        let value = tool_result_text(&compacted.result[2]);
        assert!(value.contains("Truncated by eve"));
        // Rust strings are always well formed; the cut must not have kept the emoji either.
        assert!(!value.contains('📥'));
        assert!(value.contains(&"x".repeat(1964)));
    }

    #[tokio::test]
    async fn stubs_content_output_file_parts_instead_of_truncating_into_their_payloads() {
        let base64 = "iVBORw0KGgo".repeat(500);
        let messages = vec![
            user("render the chart"),
            ModelMessage::Assistant {
                content: AssistantMessageContent::Parts(vec![AssistantContentPart::ToolCall {
                    tool_call_id: "call-0".into(),
                    tool_name: "render_chart".into(),
                    input: json!({}),
                    provider_executed: None,
                    provider_options: None,
                }]),
                provider_options: None,
            },
            ModelMessage::Tool {
                content: vec![ToolContentPart::ToolResult {
                    tool_call_id: "call-0".into(),
                    tool_name: "render_chart".into(),
                    output: ToolResultOutput::Content {
                        value: vec![
                            ToolResultContentPart::Text {
                                text: "Chart summary: revenue up.".into(),
                                provider_options: None,
                            },
                            ToolResultContentPart::FileData {
                                data: base64,
                                filename: Some("chart.png".into()),
                                media_type: "image/png".into(),
                                provider_options: None,
                            },
                        ],
                    },
                    provider_options: None,
                }],
                provider_options: None,
            },
            user("what does it show?"),
        ];

        let compacted = compact(
            &messages,
            &compaction_config(1, ROOMY, None, None),
            "checkpoint text",
        )
        .await;

        assert!(compacted.prompts.is_empty());
        let ModelMessage::Tool { content, .. } = &compacted.result[2] else {
            panic!("expected a tool message");
        };
        let ToolContentPart::ToolResult { output, .. } = &content[0] else {
            panic!("expected a tool result");
        };
        // Stubbing the file part is enough to fit: the output stays a structured content output,
        // the sibling text survives whole, and no payload bytes remain.
        assert_eq!(
            output,
            &ToolResultOutput::Content {
                value: vec![
                    ToolResultContentPart::Text {
                        text: "Chart summary: revenue up.".into(),
                        provider_options: None
                    },
                    ToolResultContentPart::Text {
                        text: "Attached file chart.png (image/png)".into(),
                        provider_options: None
                    },
                ],
            }
        );
    }

    #[tokio::test]
    async fn falls_back_to_the_annotated_text_cap_when_a_content_output_is_oversized_after_stubbing()
     {
        let long_text = "finding line ".repeat(500);
        let messages = vec![
            user("inspect everything"),
            ModelMessage::Assistant {
                content: AssistantMessageContent::Parts(vec![AssistantContentPart::ToolCall {
                    tool_call_id: "call-0".into(),
                    tool_name: "render_chart".into(),
                    input: json!({}),
                    provider_executed: None,
                    provider_options: None,
                }]),
                provider_options: None,
            },
            ModelMessage::Tool {
                content: vec![ToolContentPart::ToolResult {
                    tool_call_id: "call-0".into(),
                    tool_name: "render_chart".into(),
                    output: ToolResultOutput::Content {
                        value: vec![
                            ToolResultContentPart::Text {
                                text: long_text,
                                provider_options: None,
                            },
                            ToolResultContentPart::FileData {
                                data: "iVBORw0KGgo".repeat(500),
                                filename: None,
                                media_type: "image/png".into(),
                                provider_options: None,
                            },
                        ],
                    },
                    provider_options: None,
                }],
                provider_options: None,
            },
            user("what did you find?"),
        ];

        let compacted = compact(
            &messages,
            &compaction_config(1, ROOMY, None, None),
            "checkpoint text",
        )
        .await;

        assert!(compacted.prompts.is_empty());
        let value = tool_result_text(&compacted.result[2]);
        // The prefix cap now truncates stubbed content — readable text — never raw payload bytes.
        assert!(value.contains("Truncated by eve"));
        assert!(value.contains("finding line"));
        assert!(!value.contains("iVBORw0KGgo"));
    }

    #[test]
    fn preserves_a_pending_provider_tail_without_replaying_folded_human_input() {
        let messages:Vec<ModelMessage> = serde_json::from_value(json!([
            {"role":"assistant","content":[
                {"type":"tool-call","toolCallId":"server","toolName":"web_search","input":{},"providerExecuted":true},
                {"type":"tool-call","toolCallId":"local","toolName":"read_file","input":{}}
            ]},
            {"role":"tool","content":[{"type":"tool-result","toolCallId":"local","toolName":"read_file","output":{"type":"text","value":"read"}}]}
        ])).unwrap();
        assert_eq!(
            with_resumption_guard(messages.clone(), &[user("Original task")], 1000.0),
            messages
        );
    }

    #[tokio::test]
    async fn summary_compaction_keeps_the_actual_pending_provider_tail_without_user_replay() {
        let tail:Vec<ModelMessage> = serde_json::from_value(json!([
            {"role":"assistant","content":[
                {"type":"tool-call","toolCallId":"server","toolName":"web_search","input":{},"providerExecuted":true},
                {"type":"tool-call","toolCallId":"local","toolName":"read_file","input":{}}
            ]},
            {"role":"tool","content":[{"type":"tool-result","toolCallId":"local","toolName":"read_file","output":{"type":"text","value":"read"}}]}
        ])).unwrap();
        let mut messages = vec![
            user("Original task"),
            assistant("Long investigation notes ".repeat(2000)),
        ];
        messages.extend(tail.clone());
        let compacted = compact(
            &messages,
            &compaction_config(2, 5000, None, None),
            "Checkpoint summary",
        )
        .await;
        assert_eq!(compacted.prompts.len(), 1);
        assert_eq!(
            &compacted.result[compacted.result.len() - 2..],
            tail.as_slice()
        );
        assert!(crate::provider_tool_history::awaits_provider_tool_result(
            &compacted.result
        ));
        assert!(
            !compacted
                .result
                .iter()
                .any(|message| *message == user("Original task"))
        );
    }

    #[test]
    fn keeps_a_delayed_assistant_provider_result_on_the_same_side_of_the_compaction_split() {
        let messages:Vec<ModelMessage> = serde_json::from_value(json!([
            {"role":"assistant","content":[{"type":"tool-call","toolCallId":"server","toolName":"web_search","input":{},"providerExecuted":true}]},
            {"role":"assistant","content":[{"type":"tool-result","toolCallId":"server","toolName":"web_search","output":{"type":"text","value":"actual"},"providerExecuted":true}]},
            {"role":"user","kind":"user","content":"Next task"}
        ])).unwrap();
        let (older, recent) = split_messages_for_compaction(&messages, 2);
        assert_eq!(older, messages[..2]);
        assert_eq!(recent, messages[2..]);
    }

    #[tokio::test]
    async fn keeps_the_recent_tail_verbatim_tool_results_included() {
        let [older_call, older_result] = tool_exchange("call-0", 4_000, None);
        let [recent_call, recent_result] = tool_exchange("call-1", 50, None);
        let messages = vec![
            user("older question"),
            older_call,
            older_result,
            user("do the thing"),
            recent_call.clone(),
            recent_result.clone(),
        ];

        let compacted = compact(
            &messages,
            &compaction_config(3, ROOMY, None, None),
            "checkpoint text",
        )
        .await;

        assert!(compacted.prompts.is_empty());
        // A tool-ending tail gets no "Continue." guard, so the exchange is last.
        assert_eq!(
            &compacted.result[compacted.result.len() - 2..],
            &[recent_call, recent_result]
        );
    }

    #[tokio::test]
    async fn retains_the_prior_checkpoint_pair_so_chaining_survives_cap_only_cycles() {
        let [call, result_message] = tool_exchange("call-0", 4_000, None);
        let mut messages = checkpoint_head("Previous checkpoint");
        messages.push(user("new evidence"));
        messages.push(call);
        messages.push(result_message);
        messages.push(user("recent question"));

        let compacted = compact(
            &messages,
            &compaction_config(1, ROOMY, None, None),
            "checkpoint text",
        )
        .await;

        assert!(compacted.prompts.is_empty());
        assert_eq!(
            compacted.result[0],
            compaction_marker(COMPACTION_CHECKPOINT_MARKER)
        );
        assert_eq!(compacted.result[1], assistant("Previous checkpoint"));
    }

    #[tokio::test]
    async fn keeps_a_tool_result_paired_with_its_call_when_the_window_would_split_them() {
        let [call, result_message] = tool_exchange("call-1", 40, None);
        // recentWindowSize 2 splits between call and result; the snap pulls the result into the
        // older region, and capping leaves both untouched.
        let messages = vec![
            user("old context"),
            call.clone(),
            result_message.clone(),
            user("next question"),
        ];

        let compacted = compact(
            &messages,
            &compaction_config(2, ROOMY, None, None),
            "checkpoint text",
        )
        .await;

        assert!(compacted.prompts.is_empty());
        let call_index = compacted.result.iter().position(|m| *m == call);
        let result_index = compacted.result.iter().position(|m| *m == result_message);
        assert!(call_index.is_some());
        assert!(result_index.is_some());
        assert!(call_index < result_index);
    }

    // --- compactMessages: forced summary ---

    #[tokio::test]
    async fn rejects_a_blank_checkpoint_without_replacing_history() {
        for text in ["", " \n\t"] {
            let (model, _requests) =
                RecordingModel::with_finish_reason(text, FinishReason::ContentFilter);
            let messages = vec![
                user("Keep the original request."),
                assistant("Work is in progress."),
                user("A background task completed."),
            ];
            let original = messages.clone();
            let error = compact_messages(
                &messages,
                &(model as SharedModel),
                &compaction_config(10, ROOMY, None, None),
                None,
                BTreeMap::new(),
                None,
                true,
                None,
            )
            .await
            .expect_err("a blank checkpoint is rejected");

            assert_eq!(
                error.to_string(),
                "The compaction model returned an empty summary. Finish reason: content-filter."
            );
            assert_eq!(messages, original);
        }
    }

    #[tokio::test]
    async fn summarizes_the_full_conversation_even_when_it_is_already_under_the_threshold() {
        let (model, prompts) = summarizer("forced checkpoint");
        let result = compact_messages(
            &[user("old message"), assistant("old reply")],
            &model,
            &compaction_config(10, ROOMY, None, None),
            None,
            BTreeMap::new(),
            None,
            true,
            None,
        )
        .await
        .expect("compacted");

        assert_eq!(prompts.lock().len(), 1);
        assert!(result.contains(&assistant("forced checkpoint")));
    }

    // --- compactMessages: summarization fallback ---

    #[tokio::test]
    async fn summarizes_when_capping_cannot_free_enough_space() {
        // All bulk is conversational prose — capping removes nothing — and the threshold sits
        // below the prompt envelope, so no heuristic can be accepted regardless.
        let messages = vec![
            user("old context to fold away"),
            assistant("old reply"),
            user("continue"),
        ];

        let compacted = compact(
            &messages,
            &compaction_config(1, heuristics_forbidden(), None, None),
            "Distilled story",
        )
        .await;

        assert_eq!(compacted.prompts.len(), 1);
        assert!(compacted.prompts[0].contains("old context to fold away"));
        assert_eq!(
            compacted.result[0],
            compaction_marker(COMPACTION_CHECKPOINT_MARKER)
        );
        assert_eq!(compacted.result[1], assistant("Distilled story"));
        assert!(
            !compacted
                .result
                .iter()
                .any(|m| message_text(m).contains("old context to fold away"))
        );
    }

    #[tokio::test]
    async fn feeds_the_previous_checkpoint_to_the_summarizer_untruncated_and_replaces_it() {
        let marker_past_280 = "CRITICAL_STATE_AFTER_280_CHARACTERS";
        let previous_checkpoint = format!("{}{marker_past_280}", "completed work ".repeat(24));
        let mut messages = checkpoint_head(&previous_checkpoint);
        messages.push(user("new evidence"));
        messages.push(assistant("latest response"));

        let compacted = compact(
            &messages,
            &compaction_config(4, heuristics_forbidden(), None, None),
            "Updated checkpoint",
        )
        .await;

        assert!(compacted.prompts[0].contains(&previous_checkpoint));
        assert!(compacted.prompts[0].contains(marker_past_280));
        assert_eq!(
            compacted
                .result
                .iter()
                .filter(|m| **m == assistant(previous_checkpoint.clone()))
                .count(),
            0
        );
        assert_eq!(
            compacted
                .result
                .iter()
                .filter(|m| **m == assistant("Updated checkpoint"))
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn keeps_the_recent_window_verbatim_after_summarizing_when_it_fits() {
        // Prose bulk forces summarization; the threshold has room for the tail.
        let old_prose = user("investigation notes ".repeat(2_000));
        let [recent_call, recent_result] = tool_exchange("call-1", 100, None);
        let messages = vec![
            old_prose,
            assistant("done reading"),
            recent_call.clone(),
            recent_result.clone(),
        ];

        let compacted = compact(
            &messages,
            &compaction_config(2, 5_000, None, None),
            "checkpoint text",
        )
        .await;

        assert_eq!(compacted.prompts.len(), 1);
        assert_eq!(&compacted.result[2..4], &[recent_call, recent_result]);
    }

    #[tokio::test]
    async fn replays_a_folded_away_task_when_recent_tool_results_survive() {
        let task = user("Keep the original request and its final task sentinel.");
        let [call, result_message] = tool_exchange("call-1", 100, None);
        let messages = vec![
            user("old notes ".repeat(4_000)),
            task.clone(),
            call.clone(),
            result_message.clone(),
        ];

        let compacted = compact(
            &messages,
            &compaction_config(2, 2_048, None, None),
            "checkpoint text",
        )
        .await;

        assert!(!compacted.prompts.is_empty());
        assert!(compacted.result.contains(&call));
        assert!(compacted.result.contains(&result_message));
        assert_eq!(compacted.result.last(), Some(&task));
    }

    #[tokio::test]
    async fn makes_room_for_the_original_task_before_keeping_a_large_tool_result_tail() {
        let task = user("Keep these requirements. ".repeat(25));
        let [call, result_message] = tool_exchange("call-1", 600, None);
        let summary = "s".repeat(2_800);
        let head = checkpoint_head(&summary);
        let mut head_with_task = head.clone();
        head_with_task.push(task.clone());
        let mut head_with_tail = head;
        head_with_tail.extend([call.clone(), result_message.clone(), task.clone()]);
        let threshold =
            ((estimate_tokens(&head_with_task) + estimate_tokens(&head_with_tail)) / 2.0).floor();

        let compacted = compact(
            &[
                user("old notes ".repeat(4_000)),
                task.clone(),
                call,
                result_message,
            ],
            &compaction_config(2, threshold as u64, None, None),
            &summary,
        )
        .await;

        assert_eq!(compacted.result.last(), Some(&task));
        assert!(estimate_tokens(&compacted.result) <= threshold);
    }

    #[tokio::test]
    async fn strips_tool_activity_from_the_tail_when_verbatim_does_not_fit_but_text_does() {
        let old_prose = user("investigation notes ".repeat(2_000));
        let [recent_call, recent_result] =
            tool_exchange("call-1", 1_400, Some("Running the tool."));
        let tail = vec![user("do the thing"), recent_call, recent_result];
        let mut messages = vec![old_prose];
        messages.extend(tail.clone());

        // Derive a threshold between the stripped and verbatim tail sizes so the regime is
        // explicit rather than encoded in magic numbers.
        // The selected tail must fit the bounded half-threshold budget before the
        // summary forces deterministic stripping of its tool activity.
        let summary = "s".repeat(8_000);
        let summary_head = checkpoint_head(&summary);
        let mut verbatim = summary_head.clone();
        verbatim.extend(tail.clone());
        let verbatim_size = estimate_tokens(&verbatim);
        let mut stripped = summary_head;
        stripped.extend([user("do the thing"), assistant("Running the tool.")]);
        let stripped_size = estimate_tokens(&stripped);
        let threshold = ((verbatim_size + stripped_size) / 2.0).floor();
        assert!(estimate_tokens(&tail) <= (threshold as u64 / 2) as f64);
        assert!(stripped_size < threshold);
        assert!(verbatim_size > threshold);

        let compacted = compact(
            &messages,
            &compaction_config(3, threshold as u64, None, None),
            &summary,
        )
        .await;

        assert_eq!(compacted.prompts.len(), 1);
        assert!(compacted.result.contains(&user("do the thing")));
        assert!(compacted.result.contains(&assistant("Running the tool.")));
        assert!(!compacted.result.iter().any(|m| m.role() == "tool"));
    }

    #[tokio::test]
    async fn folds_everything_into_the_summary_when_even_the_stripped_tail_cannot_fit() {
        let [call, result_message] = tool_exchange("call-1", 2_000, None);
        let messages = vec![user("Find the relevant rows."), call, result_message];

        let compacted = compact(
            &messages,
            &compaction_config(10, heuristics_forbidden(), None, None),
            "Summary of the large SQL result",
        )
        .await;

        // The folded-away user prompt is replayed as the live turn, so the model resumes against
        // its actual instruction rather than a bare "Continue.".
        assert_eq!(
            compacted.result,
            vec![
                compaction_marker(COMPACTION_CHECKPOINT_MARKER),
                assistant("Summary of the large SQL result"),
                user("Find the relevant rows."),
            ]
        );
    }

    #[tokio::test]
    async fn replays_the_folded_away_user_prompt_when_the_tail_would_trail_on_assistant_content() {
        let messages = vec![
            user("please fix the flaky test"),
            assistant("working on it"),
            assistant("still going"),
        ];

        let compacted = compact(
            &messages,
            &compaction_config(1, heuristics_forbidden(), None, None),
            "checkpoint text",
        )
        .await;

        assert_eq!(
            compacted.result.last(),
            Some(&user("please fix the flaky test"))
        );
    }

    #[tokio::test]
    async fn falls_back_to_a_framework_continuation_when_the_real_user_prompt_survives_in_the_tail()
    {
        let messages = vec![
            user("old context"),
            user("latest question"),
            assistant("answering"),
        ];

        let compacted = compact(
            &messages,
            &compaction_config(2, heuristics_forbidden(), None, None),
            "checkpoint text",
        )
        .await;

        // "latest question" is already in the kept tail — replaying it would ask the model to
        // answer again instead of continuing.
        assert_eq!(
            compacted.result.last(),
            Some(&create_framework_user_message(
                UserMessageKind::ExecutionContinuation,
                "Continue."
            ))
        );
        assert_eq!(
            compacted
                .result
                .iter()
                .filter(|m| **m == user("latest question"))
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn does_not_append_any_resumption_when_the_tail_already_ends_on_a_user_turn() {
        let messages = vec![user("old"), assistant("old reply"), user("latest question")];

        let compacted = compact(
            &messages,
            &compaction_config(1, heuristics_forbidden(), None, None),
            "checkpoint text",
        )
        .await;

        assert_eq!(compacted.result.last(), Some(&user("latest question")));
        assert!(
            !compacted
                .result
                .iter()
                .any(|m| message_text(m).contains("Continue."))
        );
    }

    #[tokio::test]
    async fn forwards_model_options_to_the_summarization_call() {
        let (model, requests) = RecordingModel::new("summary");
        let messages = vec![
            user("old message"),
            assistant("old reply"),
            user("continue"),
        ];
        let options = json!({"anthropic": {"thinking": {"budget_tokens": 128}}})
            .as_object()
            .cloned()
            .expect("object");
        let headers = BTreeMap::from([("x-title".to_string(), "My Agent".to_string())]);
        let abort = CancelToken::default();

        compact_messages(
            &messages,
            &(model as SharedModel),
            &compaction_config(1, heuristics_forbidden(), None, None),
            Some(&options),
            headers.clone(),
            Some(&abort),
            false,
            None,
        )
        .await
        .expect("compacted");

        let requests = requests.lock();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].provider_options.as_ref(), Some(&options));
        assert_eq!(requests[0].headers, headers);
        assert!(requests[0].abort.is_some());
    }
}
