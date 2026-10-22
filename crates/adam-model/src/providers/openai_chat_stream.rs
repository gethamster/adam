//! Chat Completions SSE state, stream projection, and usage accounting.
//!
//! Public entrypoints remain reexported from `openai_chat` for compatibility.

use adam_protocol::{JsonObject, JsonValue};
use futures::StreamExt;
use serde_json::json;

use super::convert::openai_finish_reason;
use crate::error::{ModelError, ModelResult};
use crate::http;
use crate::model::ModelStream;
use crate::sse::SseEvent;
use crate::types::{FinishReason, ModelStreamPart, ModelUsage, ResponseMetadata};

#[derive(Default)]
struct ChatState {
    text_open: bool,
    reasoning_open: bool,
    tool_calls: super::chat_tool_tracker::ChatToolTracker,
    finish_reason: Option<FinishReason>,
    usage: Option<ModelUsage>,
    usage_metadata: Option<JsonObject>,
    usage_verified: bool,
    usage_invalid: bool,
    terminal_received: bool,
    metadata_sent: bool,
    finished: bool,
    native_errors: bool,
    output_received: bool,
    provider: String,
}

/// Turns Chat Completions SSE chunks into stream parts.
pub fn parse_chat_stream<S>(
    provider: &str,
    events: S,
    abort: Option<adam_definitions::context::CancelToken>,
) -> ModelStream
where
    S: futures::Stream<Item = ModelResult<SseEvent>> + Send + 'static,
{
    parse_chat_stream_profile(provider, events, abort, false)
}

/// The native adapter opts into OpenAI's early-error helper; compatible parsers retain
/// their existing error projection independently of the provider label supplied by callers.
pub(super) fn parse_native_chat_stream<S>(
    provider: &str,
    events: S,
    abort: Option<adam_definitions::context::CancelToken>,
) -> ModelStream
where
    S: futures::Stream<Item = ModelResult<SseEvent>> + Send + 'static,
{
    parse_chat_stream_profile(provider, events, abort, true)
}

fn parse_chat_stream_profile<S>(
    provider: &str,
    events: S,
    abort: Option<adam_definitions::context::CancelToken>,
    native_errors: bool,
) -> ModelStream
where
    S: futures::Stream<Item = ModelResult<SseEvent>> + Send + 'static,
{
    let state = ChatState {
        provider: provider.to_string(),
        native_errors,
        tool_calls: super::chat_tool_tracker::ChatToolTracker::new(provider),
        ..Default::default()
    };
    let started =
        futures::stream::once(async { Ok(ModelStreamPart::StreamStart { warnings: vec![] }) });
    let parts = futures::stream::unfold(
        (Box::pin(events), state, std::collections::VecDeque::new()),
        move |(mut events, mut state, mut queue)| {
            let abort = abort.clone();
            async move {
                loop {
                    if let Some(part) = queue.pop_front() {
                        return Some((part, (events, state, queue)));
                    }
                    if state.finished {
                        return None;
                    }
                    if abort.as_ref().is_some_and(|token| token.is_cancelled()) {
                        state.finished = true;
                        return Some((Err(ModelError::Aborted), (events, state, queue)));
                    }
                    match events.next().await {
                        Some(Ok(event)) => match handle_chunk(&mut state, &event) {
                            Ok(parts) => queue.extend(parts.into_iter().map(Ok)),
                            Err(error) => {
                                state.finished = true;
                                return Some((Err(error), (events, state, queue)));
                            }
                        },
                        Some(Err(error)) => {
                            state.finished = true;
                            return Some((Err(error), (events, state, queue)));
                        }
                        None => {
                            state.finished = true;
                            match finish_parts(&mut state) {
                                Ok(parts) => queue.extend(parts.into_iter().map(Ok)),
                                Err(error) => queue.push_back(Err(error)),
                            }
                        }
                    }
                }
            }
        },
    );
    Box::pin(started.chain(parts))
}

fn finish_parts(state: &mut ChatState) -> ModelResult<Vec<ModelStreamPart>> {
    let mut parts = Vec::new();
    if state.text_open {
        state.text_open = false;
        parts.push(ModelStreamPart::TextEnd {
            id: "text_0".into(),
            provider_metadata: None,
        });
    }
    if state.reasoning_open {
        state.reasoning_open = false;
        parts.push(ModelStreamPart::ReasoningEnd {
            id: "reasoning_0".into(),
            provider_metadata: None,
        });
    }
    parts.extend(state.tool_calls.finish()?);
    let finish_reason = state.finish_reason.unwrap_or(FinishReason::Unknown);
    let mut metadata = state.usage_metadata.take().unwrap_or_default();
    if state.terminal_received
        && state.finish_reason.is_some()
        && state.usage_verified
        && !state.usage_invalid
    {
        metadata.extend(crate::model::terminal_usage_metadata());
    }
    parts.push(ModelStreamPart::Finish {
        finish_reason,
        usage: state.usage.unwrap_or_default(),
        provider_metadata: (!metadata.is_empty()).then_some(metadata),
    });
    Ok(parts)
}

fn handle_chunk(state: &mut ChatState, event: &SseEvent) -> ModelResult<Vec<ModelStreamPart>> {
    let data = event.data.trim();
    if data.is_empty() {
        return Ok(vec![]);
    }
    if data == "[DONE]" {
        state.terminal_received = true;
        state.finished = true;
        return finish_parts(state);
    }
    let chunk: JsonValue = serde_json::from_str(data).map_err(|e| ModelError::Parse {
        provider: state.provider.clone(),
        message: e.to_string(),
    })?;
    if let Some(error) = chunk.get("error") {
        if state.native_errors && !state.output_received && !error.is_null() {
            return Err(super::openai_stream_error::before_output(
                &state.provider,
                error,
            ));
        }
        let message = http::extract_error_message(&chunk).unwrap_or_else(|| error.to_string());
        return Err(ModelError::Other(message));
    }
    if state.native_errors {
        state.output_received |= chunk["choices"].as_array().is_some_and(|choices| {
            choices.iter().any(|choice| {
                let delta = &choice["delta"];
                delta["content"]
                    .as_str()
                    .is_some_and(|text| !text.is_empty())
                    || ["tool_calls", "annotations"]
                        .iter()
                        .any(|key| delta[key].as_array().is_some_and(|items| !items.is_empty()))
            })
        });
    }
    let mut parts = Vec::new();
    if !state.metadata_sent {
        state.metadata_sent = true;
        parts.push(ModelStreamPart::ResponseMetadata(ResponseMetadata {
            id: chunk["id"].as_str().map(str::to_string),
            model_id: chunk["model"].as_str().map(str::to_string),
            timestamp: chunk["created"].as_u64().map(|created| created.to_string()),
        }));
    }
    if let Some(usage) = chunk.get("usage").filter(|usage| !usage.is_null()) {
        if super::deepseek::is_provider(&state.provider) {
            let (usage, valid, metadata) = super::deepseek_usage::read(&state.provider, usage);
            state.usage_invalid |= !valid;
            state.usage_verified = valid;
            state.usage = Some(usage);
            state.usage_metadata = Some(metadata);
        } else {
            let valid = usage["prompt_tokens"]
                .as_u64()
                .zip(usage["completion_tokens"].as_u64())
                .is_some_and(|(input, output)| {
                    let cached = &usage["prompt_tokens_details"]["cached_tokens"];
                    let reasoning = &usage["completion_tokens_details"]["reasoning_tokens"];
                    (cached.is_null() || cached.as_u64().is_some_and(|n| n <= input))
                        && (reasoning.is_null() || reasoning.as_u64().is_some_and(|n| n <= output))
                });
            state.usage_invalid |= !valid;
            state.usage_verified = valid;
            state.usage = Some(read_usage(usage));
        }
    }
    let Some(choice) = chunk["choices"]
        .as_array()
        .and_then(|choices| choices.first())
    else {
        return Ok(parts);
    };
    let delta = &choice["delta"];
    let reasoning = delta["reasoning_content"]
        .as_str()
        .or_else(|| delta["reasoning"].as_str());
    if let Some(reasoning) = reasoning.filter(|text| !text.is_empty()) {
        if !state.reasoning_open {
            state.reasoning_open = true;
            parts.push(ModelStreamPart::ReasoningStart {
                id: "reasoning_0".into(),
                provider_metadata: None,
            });
        }
        parts.push(ModelStreamPart::ReasoningDelta {
            id: "reasoning_0".into(),
            delta: reasoning.to_string(),
        });
    }
    if let Some(text) = delta["content"].as_str().filter(|text| !text.is_empty()) {
        if state.reasoning_open {
            state.reasoning_open = false;
            parts.push(ModelStreamPart::ReasoningEnd {
                id: "reasoning_0".into(),
                provider_metadata: None,
            });
        }
        if !state.text_open {
            state.text_open = true;
            parts.push(ModelStreamPart::TextStart {
                id: "text_0".into(),
                provider_metadata: None,
            });
        }
        parts.push(ModelStreamPart::TextDelta {
            id: "text_0".into(),
            delta: text.to_string(),
        });
    }
    if let Some(tool_calls) = delta["tool_calls"].as_array() {
        for (position, call) in tool_calls.iter().enumerate() {
            // Frozen Moonshot preserves positional correlation for index-less parallel
            // frames. Generic/direct adapters retain their ambiguity rules (#21618).
            if state.provider == "moonshotai.chat"
                && call.is_object()
                && call.get("index").is_none_or(JsonValue::is_null)
            {
                let mut positioned = call.clone();
                positioned["index"] = json!(position);
                parts.extend(state.tool_calls.process(&positioned)?);
            } else {
                parts.extend(state.tool_calls.process(call)?);
            }
        }
    }
    if let Some(reason) = choice["finish_reason"].as_str() {
        state.finish_reason = Some(openai_finish_reason(Some(reason)));
    }
    Ok(parts)
}

/// Reads Chat Completions usage (`prompt_tokens`, `completion_tokens`, cached/reasoning details).
pub fn read_usage(usage: &JsonValue) -> ModelUsage {
    let prompt = usage["prompt_tokens"].as_u64().unwrap_or(0);
    let cached = usage["prompt_tokens_details"]["cached_tokens"]
        .as_u64()
        .unwrap_or(0)
        .min(prompt);
    let completion = usage["completion_tokens"].as_u64().unwrap_or(0);
    let reasoning = usage["completion_tokens_details"]["reasoning_tokens"]
        .as_u64()
        .unwrap_or(0);
    ModelUsage {
        input_tokens: prompt - cached,
        cache_read_tokens: cached,
        cache_write_tokens: 0,
        output_tokens: completion,
        reasoning_tokens: reasoning,
    }
}
