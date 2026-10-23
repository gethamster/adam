//! Native Chat response validation, ordered content, tools and terminal receipts.
use super::super::chat_tool_tracker::ChatToolTracker;
use crate::sse::SseEvent;
use crate::{
    FinishReason, ModelError, ModelResult, ModelStream, ModelStreamPart, ModelUsage,
    ResponseMetadata,
};
use adam_definitions::context::CancelToken;
use adam_protocol::JsonValue;
use futures::{Stream, StreamExt};
use serde_json::json;
use std::collections::VecDeque;

fn invalid() -> ModelError {
    ModelError::Parse {
        provider: "mistral.chat".into(),
        message: "Invalid native Mistral Chat response.".into(),
    }
}
fn optional(value: &JsonValue, key: &str, kind: fn(&JsonValue) -> bool) -> bool {
    value.get(key).is_none_or(|v| v.is_null() || kind(v))
}
pub(super) fn validate(chunk: &JsonValue) -> ModelResult<()> {
    if !chunk.is_object()
        || chunk.get("error").is_some()
        || !optional(chunk, "id", JsonValue::is_string)
        || !optional(chunk, "model", JsonValue::is_string)
        || !optional(chunk, "created", JsonValue::is_number)
        || !optional(chunk, "usage", JsonValue::is_object)
    {
        return Err(invalid());
    }
    if let Some(usage) = chunk.get("usage").filter(|v| !v.is_null()) {
        validate_usage(usage)?;
    }
    for choice in chunk["choices"].as_array().ok_or_else(invalid)? {
        let delta = &choice["delta"];
        if !choice.is_object()
            || !optional(choice, "finish_reason", JsonValue::is_string)
            || !choice["index"].is_number()
            || !delta.is_object()
            || delta.get("role").is_some_and(|v| v != "assistant")
        {
            return Err(invalid());
        }
        validate_content(&delta["content"])?;
        if let Some(calls) = delta.get("tool_calls").filter(|v| !v.is_null()) {
            for call in calls.as_array().ok_or_else(invalid)? {
                if !call.is_object()
                    || !optional(call, "index", JsonValue::is_number)
                    || !optional(call, "id", JsonValue::is_string)
                    || !call["function"].is_object()
                    || !optional(&call["function"], "name", JsonValue::is_string)
                    || !optional(&call["function"], "arguments", JsonValue::is_string)
                {
                    return Err(invalid());
                }
            }
        }
    }
    Ok(())
}
fn validate_usage(value: &JsonValue) -> ModelResult<()> {
    if !value.is_object()
        || ["prompt_tokens", "completion_tokens", "total_tokens"]
            .iter()
            .any(|key| !value[key].is_number())
        || ["prompt_audio_seconds", "request_count", "num_cached_tokens"]
            .iter()
            .any(|key| !optional(value, key, JsonValue::is_number))
        || !optional(value, "service_tier", JsonValue::is_string)
    {
        return Err(invalid());
    }
    for key in ["prompt_tokens_details", "prompt_token_details"] {
        if !optional(value, key, JsonValue::is_object) {
            return Err(invalid());
        }
        if let Some(details) = value.get(key).filter(|v| !v.is_null())
            && (!optional(details, "messages", JsonValue::is_array)
                || !optional(details, "cached_tokens", JsonValue::is_number)
                || !optional(details, "audio_tokens", JsonValue::is_number))
        {
            return Err(invalid());
        }
    }
    if !optional(value, "completion_tokens_details", JsonValue::is_object)
        || !optional(
            &value["completion_tokens_details"],
            "reasoning_tokens",
            JsonValue::is_number,
        )
    {
        return Err(invalid());
    }
    Ok(())
}
fn validate_content(content: &JsonValue) -> ModelResult<()> {
    if content.is_null() || content.is_string() {
        return Ok(());
    }
    for part in content.as_array().ok_or_else(invalid)? {
        let valid = match part["type"].as_str() {
            Some("text") => part["text"].is_string(),
            Some("thinking") => part["thinking"].as_array().is_some_and(|v| {
                v.iter()
                    .all(|p| p["type"] == "text" && p["text"].is_string())
            }),
            Some("reference") => part["reference_ids"]
                .as_array()
                .is_some_and(|v| v.iter().all(|p| p.is_string() || p.is_number())),
            Some("image_url") => {
                part["image_url"].is_string()
                    || (part["image_url"]["url"].is_string()
                        && part["image_url"]
                            .get("detail")
                            .is_some_and(|v| v.is_null() || v.is_string()))
            }
            _ => false,
        };
        if !valid {
            return Err(invalid());
        }
    }
    Ok(())
}
pub(super) fn completion(mut value: JsonValue) -> ModelResult<JsonValue> {
    if value["object"] != "chat.completion" {
        return Err(invalid());
    }
    validate_usage(&value["usage"])?;
    let choices = value["choices"]
        .as_array()
        .filter(|v| !v.is_empty())
        .ok_or_else(invalid)?;
    for choice in choices {
        let message = &choice["message"];
        if !message.is_object() || message["role"] != "assistant" {
            return Err(invalid());
        }
        if let Some(calls) = message.get("tool_calls").filter(|v| !v.is_null()) {
            for call in calls.as_array().ok_or_else(invalid)? {
                if !call["id"].is_string()
                    || !call["function"]["name"].is_string()
                    || !call["function"]["arguments"].is_string()
                {
                    return Err(invalid());
                }
            }
        }
    }
    value["choices"]=json!(choices.iter().map(|c|json!({"delta":c["message"],"finish_reason":c["finish_reason"],"index":c["index"]})).collect::<Vec<_>>());
    validate(&value)?;
    Ok(value)
}
struct State {
    mode: Option<bool>,
    sequence: u64,
    tools: ChatToolTracker,
    finish: Option<FinishReason>,
    usage: ModelUsage,
    usage_valid: bool,
    usage_invalid: bool,
    metadata: bool,
    finished: bool,
}
impl Default for State {
    fn default() -> Self {
        Self {
            mode: None,
            sequence: 0,
            tools: ChatToolTracker::new("mistral.chat"),
            finish: None,
            usage: ModelUsage::default(),
            usage_valid: false,
            usage_invalid: false,
            metadata: false,
            finished: false,
        }
    }
}
impl State {
    fn close(&mut self, parts: &mut Vec<ModelStreamPart>) {
        if let Some(reasoning) = self.mode.take() {
            let id = self.sequence.to_string();
            parts.push(if reasoning {
                ModelStreamPart::ReasoningEnd {
                    id,
                    provider_metadata: None,
                }
            } else {
                ModelStreamPart::TextEnd {
                    id,
                    provider_metadata: None,
                }
            });
            self.sequence += 1;
        }
    }
    fn content(&mut self, reasoning: bool, text: &str, parts: &mut Vec<ModelStreamPart>) {
        if text.is_empty() {
            return;
        }
        if self.mode != Some(reasoning) {
            self.close(parts);
            self.mode = Some(reasoning);
            let id = self.sequence.to_string();
            parts.push(if reasoning {
                ModelStreamPart::ReasoningStart {
                    id,
                    provider_metadata: None,
                }
            } else {
                ModelStreamPart::TextStart {
                    id,
                    provider_metadata: None,
                }
            });
        }
        let id = self.sequence.to_string();
        parts.push(if reasoning {
            ModelStreamPart::ReasoningDelta {
                id,
                delta: text.into(),
            }
        } else {
            ModelStreamPart::TextDelta {
                id,
                delta: text.into(),
            }
        });
    }
    fn finish(&mut self, terminal: bool) -> ModelResult<Vec<ModelStreamPart>> {
        self.finished = true;
        let mut parts = Vec::new();
        self.close(&mut parts);
        parts.extend(self.tools.finish()?);
        let verified = terminal && self.finish.is_some() && self.usage_valid && !self.usage_invalid;
        parts.push(ModelStreamPart::Finish {
            finish_reason: self.finish.unwrap_or(FinishReason::Other),
            usage: self.usage,
            provider_metadata: verified.then(crate::model::terminal_usage_metadata),
        });
        Ok(parts)
    }
    fn chunk(&mut self, event: SseEvent) -> ModelResult<Vec<ModelStreamPart>> {
        let data = event.data.trim();
        if data.is_empty() {
            return Ok(vec![]);
        }
        if data == "[DONE]" {
            return self.finish(true);
        }
        let chunk: JsonValue = serde_json::from_str(data).map_err(|_| invalid())?;
        validate(&chunk)?;
        let mut parts = Vec::new();
        if !self.metadata {
            self.metadata = true;
            parts.push(ModelStreamPart::ResponseMetadata(ResponseMetadata {
                id: chunk["id"].as_str().map(str::to_owned),
                model_id: chunk["model"].as_str().map(str::to_owned),
                timestamp: chunk["created"].as_u64().map(|n| n.to_string()),
            }));
        }
        if let Some(usage) = chunk.get("usage").filter(|v| !v.is_null()) {
            let (usage, valid) = read_usage(usage);
            self.usage = usage;
            self.usage_valid = valid;
            self.usage_invalid |= !valid;
        }
        let Some(choice) = chunk["choices"].as_array().and_then(|v| v.first()) else {
            return Ok(parts);
        };
        let delta = &choice["delta"];
        match &delta["content"] {
            JsonValue::String(text) => self.content(false, text, &mut parts),
            JsonValue::Array(content) => {
                for part in content {
                    match part["type"].as_str() {
                        Some("text") => {
                            self.content(false, part["text"].as_str().unwrap(), &mut parts)
                        }
                        Some("thinking") => {
                            for part in part["thinking"].as_array().unwrap() {
                                self.content(true, part["text"].as_str().unwrap(), &mut parts);
                            }
                        }
                        _ => {}
                    }
                }
            }
            _ => {}
        }
        if let Some(calls) = delta["tool_calls"].as_array() {
            for call in calls {
                parts.extend(self.tools.process(call)?);
            }
        }
        if let Some(reason) = choice["finish_reason"].as_str() {
            self.finish = Some(super::finish_reason(reason));
        }
        Ok(parts)
    }
}
fn read_usage(value: &JsonValue) -> (ModelUsage, bool) {
    let input = value["prompt_tokens"].as_u64();
    let output = value["completion_tokens"].as_u64();
    let cache = [
        &value["num_cached_tokens"],
        &value["prompt_tokens_details"]["cached_tokens"],
        &value["prompt_token_details"]["cached_tokens"],
    ]
    .into_iter()
    .find(|v| !v.is_null());
    let cached = cache.and_then(JsonValue::as_u64).unwrap_or(0);
    let reasoning = &value["completion_tokens_details"]["reasoning_tokens"];
    let valid = input.zip(output).is_some_and(|(i, o)| {
        [
            "prompt_tokens_details",
            "prompt_token_details",
            "completion_tokens_details",
        ]
        .iter()
        .all(|key| optional(value, key, JsonValue::is_object))
            && [
                &value["num_cached_tokens"],
                &value["prompt_tokens_details"]["cached_tokens"],
                &value["prompt_token_details"]["cached_tokens"],
            ]
            .iter()
            .all(|v| v.is_null() || v.as_u64().is_some_and(|c| c <= i))
            && (reasoning.is_null() || reasoning.as_u64().is_some_and(|n| n <= o))
            && optional(value, "total_tokens", |v| v.as_u64().is_some())
    });
    let prompt = input.unwrap_or(0);
    let cached = cached.min(prompt);
    (
        ModelUsage {
            input_tokens: prompt - cached,
            cache_read_tokens: cached,
            cache_write_tokens: 0,
            output_tokens: output.unwrap_or(0),
            reasoning_tokens: reasoning.as_u64().unwrap_or(0),
        },
        valid,
    )
}
pub(super) fn parse<S>(events: S, abort: Option<CancelToken>, warnings: Vec<String>) -> ModelStream
where
    S: Stream<Item = ModelResult<SseEvent>> + Send + 'static,
{
    let start = futures::stream::once(async move { Ok(ModelStreamPart::StreamStart { warnings }) });
    let parts = futures::stream::unfold(
        (Box::pin(events), State::default(), VecDeque::new()),
        move |(mut events, mut state, mut queue)| {
            let abort = abort.clone();
            async move {
                loop {
                    if state.finished && queue.is_empty() {
                        return None;
                    }
                    if abort.as_ref().is_some_and(CancelToken::is_cancelled) {
                        return Some((
                            Err(ModelError::Aborted),
                            (
                                events,
                                State {
                                    finished: true,
                                    ..state
                                },
                                VecDeque::new(),
                            ),
                        ));
                    }
                    if let Some(part) = queue.pop_front() {
                        return Some((part, (events, state, queue)));
                    }
                    if state.finished {
                        return None;
                    }
                    let next = match &abort {
                        Some(token) => {
                            tokio::select! {biased;_=token.cancelled()=>Some(Err(ModelError::Aborted)),next=events.next()=>next}
                        }
                        None => events.next().await,
                    };
                    let result = match next {
                        Some(Ok(event)) => state.chunk(event),
                        Some(Err(error)) => Err(error),
                        None => state.finish(false),
                    };
                    match result {
                        Ok(parts) => queue.extend(parts.into_iter().map(Ok)),
                        Err(error) => {
                            state.finished = true;
                            return Some((Err(error), (events, state, queue)));
                        }
                    }
                }
            }
        },
    );
    Box::pin(start.chain(parts))
}
