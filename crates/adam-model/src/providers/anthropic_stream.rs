//! Anthropic event parsing, signed blocks and native tool metadata.
use super::convert::{anthropic_finish_reason, parse_tool_input};
use crate::{
    FinishReason, ModelError, ModelResult, ModelStream, ModelStreamPart, ModelUsage,
    ResponseMetadata, ToolSpec,
};
use adam_protocol::{JsonObject, JsonValue};
use futures::StreamExt;
use serde_json::json;
use std::collections::BTreeMap;
const PROVIDER: &str = "anthropic.messages";
#[derive(Default)]
struct StreamState {
    blocks: BTreeMap<u64, Block>,
    tools: Vec<ToolSpec>,
    json_response_tool: bool,
    saw_json_response: bool,
    call_names: BTreeMap<String, String>,
    usage: ModelUsage,
    input_received: bool,
    output_received: bool,
    usage_invalid: bool,
    iterations: Option<JsonValue>,
    safeguard_results: Option<JsonValue>,
    finish_reason: FinishReason,
    finished: bool,
}

enum Block {
    JsonResponse {
        id: String,
        seed: Option<String>,
        emitted: bool,
    },
    Text {
        id: String,
    },
    Compaction {
        id: String,
    },
    Thinking {
        id: String,
        signature: Option<String>,
    },
    ToolUse {
        id: String,
        name: String,
        input: String,
        provider_executed: bool,
        metadata: Option<JsonObject>,
        toolset_member: Option<String>,
    },
}

/// Turns Anthropic SSE events into stream parts.
pub fn parse_stream<S>(
    events: S,
    abort: Option<adam_definitions::context::CancelToken>,
) -> ModelStream
where
    S: futures::Stream<Item = ModelResult<crate::sse::SseEvent>> + Send + 'static,
{
    parse_with_tools(events, abort, Vec::new())
}

pub(super) fn parse_with_tools<S>(
    events: S,
    abort: Option<adam_definitions::context::CancelToken>,
    tools: Vec<ToolSpec>,
) -> ModelStream
where
    S: futures::Stream<Item = ModelResult<crate::sse::SseEvent>> + Send + 'static,
{
    parse_with_response_tool(events, abort, tools, false)
}

pub(super) fn parse_with_response_tool<S>(
    events: S,
    abort: Option<adam_definitions::context::CancelToken>,
    tools: Vec<ToolSpec>,
    json_response_tool: bool,
) -> ModelStream
where
    S: futures::Stream<Item = ModelResult<crate::sse::SseEvent>> + Send + 'static,
{
    let state = StreamState {
        tools,
        json_response_tool,
        finish_reason: FinishReason::Unknown,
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
                        Some(Ok(event)) => match handle_event(&mut state, &event) {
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
                            queue.push_back(Ok(ModelStreamPart::Finish {
                                finish_reason: state.finish_reason,
                                usage: state.usage,
                                provider_metadata: None,
                            }));
                        }
                    }
                }
            }
        },
    );
    Box::pin(started.chain(parts))
}

fn parse_error(message: impl Into<String>) -> ModelError {
    ModelError::Parse {
        provider: PROVIDER.to_string(),
        message: message.into(),
    }
}

fn handle_event(
    state: &mut StreamState,
    event: &crate::sse::SseEvent,
) -> ModelResult<Vec<ModelStreamPart>> {
    if event.data.trim().is_empty() {
        return Ok(vec![]);
    }
    let data: JsonValue =
        serde_json::from_str(&event.data).map_err(|e| parse_error(e.to_string()))?;
    let event_type = data
        .get("type")
        .and_then(JsonValue::as_str)
        .or(event.event.as_deref())
        .unwrap_or("");
    let mut parts = Vec::new();
    match event_type {
        "message_start" => {
            let message = &data["message"];
            let usage = &message["usage"];
            state.usage_invalid |= state.input_received
                || usage["input_tokens"].as_u64().is_none()
                || [
                    "cache_read_input_tokens",
                    "cache_creation_input_tokens",
                    "output_tokens",
                ]
                .iter()
                .any(|key| {
                    usage
                        .get(*key)
                        .is_some_and(|value| value.as_u64().is_none())
                });
            state.input_received = true;
            state.usage.input_tokens = usage["input_tokens"].as_u64().unwrap_or(0);
            state.usage.cache_read_tokens = usage["cache_read_input_tokens"].as_u64().unwrap_or(0);
            state.usage.cache_write_tokens =
                usage["cache_creation_input_tokens"].as_u64().unwrap_or(0);
            parts.push(ModelStreamPart::ResponseMetadata(ResponseMetadata {
                id: message["id"].as_str().map(str::to_string),
                model_id: message["model"].as_str().map(str::to_string),
                timestamp: None,
            }));
            parts.push(ModelStreamPart::Custom {
                kind: "anthropic.message_start".into(),
                provider_metadata: json!({"anthropic": {
                    "id": message["id"].as_str(),
                    "model": message["model"].as_str(),
                    "usage": usage.clone()
                }})
                .as_object()
                .cloned(),
            });
        }
        "content_block_start" => {
            let index = data["index"].as_u64().unwrap_or(0);
            let block = &data["content_block"];
            match block["type"].as_str().unwrap_or("") {
                "fallback" => {
                    let boundary = super::anthropic_custom::fallback(block)
                        .map_err(|_| parse_error("Invalid Anthropic fallback boundary."))?;
                    parts.push(ModelStreamPart::Custom {
                        kind: "anthropic.fallback".into(),
                        provider_metadata: json!({"anthropic": boundary}).as_object().cloned(),
                    });
                }
                "text" => {
                    if state.json_response_tool {
                        return Ok(parts);
                    }
                    let id = format!("text_{index}");
                    state.blocks.insert(index, Block::Text { id: id.clone() });
                    parts.push(ModelStreamPart::TextStart {
                        id,
                        provider_metadata: None,
                    });
                }
                "compaction" => {
                    let id = format!("compaction_{index}");
                    state
                        .blocks
                        .insert(index, Block::Compaction { id: id.clone() });
                    let mut metadata = json!({"anthropic":{"type":"compaction"}});
                    if let Some(signature) = block["signature"].as_str() {
                        metadata["anthropic"]["signature"] = json!(signature);
                    }
                    parts.push(ModelStreamPart::TextStart {
                        id: id.clone(),
                        provider_metadata: metadata.as_object().cloned(),
                    });
                    if block["signature"].is_string()
                        && let Some(content) =
                            block["content"].as_str().filter(|text| !text.is_empty())
                    {
                        parts.push(ModelStreamPart::TextDelta {
                            id,
                            delta: content.into(),
                        });
                    }
                }
                "thinking" | "redacted_thinking" => {
                    let id = format!("reasoning_{index}");
                    state.blocks.insert(
                        index,
                        Block::Thinking {
                            id: id.clone(),
                            signature: None,
                        },
                    );
                    parts.push(ModelStreamPart::ReasoningStart {
                        id: id.clone(),
                        provider_metadata: None,
                    });
                    if let Some(redacted) = block["data"].as_str() {
                        parts.push(ModelStreamPart::ReasoningEnd {
                            id,
                            provider_metadata: Some(
                                json!({ "anthropic": { "redactedData": redacted } })
                                    .as_object()
                                    .cloned()
                                    .unwrap_or_default(),
                            ),
                        });
                        state.blocks.remove(&index);
                    }
                }
                "tool_use" | "server_tool_use" => {
                    if state.json_response_tool
                        && block["type"] == "tool_use"
                        && block["name"] == "json"
                    {
                        let seed = match block.get("input").filter(|input| !input.is_null()) {
                            None => None,
                            Some(JsonValue::Object(input)) => Some(json!(input).to_string()),
                            Some(_) => {
                                return Err(parse_error(
                                    "Anthropic JSON response tool input must be an object.",
                                ));
                            }
                        };
                        let id = format!("text_{index}");
                        let emitted = seed.as_deref().is_some_and(|value| value != "{}");
                        parts.push(ModelStreamPart::TextStart {
                            id: id.clone(),
                            provider_metadata: None,
                        });
                        if emitted {
                            parts.push(ModelStreamPart::TextDelta {
                                id: id.clone(),
                                delta: seed.clone().unwrap(),
                            });
                        }
                        state.saw_json_response = true;
                        state
                            .blocks
                            .insert(index, Block::JsonResponse { id, seed, emitted });
                        return Ok(parts);
                    }
                    let id = block["id"].as_str().unwrap_or("").to_string();
                    let wire_name = block["name"].as_str().unwrap_or("");
                    let provider_executed = block["type"] == "server_tool_use";
                    let set = block["toolset_name"].as_str();
                    let name = super::anthropic_history::custom_name(
                        set.unwrap_or(wire_name),
                        &state.tools,
                    );
                    let mut metadata = JsonObject::new();
                    if let Some(caller) = block.get("caller") {
                        let mut caller = caller.clone();
                        if let Some(id) = caller.as_object_mut().and_then(|m| m.remove("tool_id")) {
                            caller["toolId"] = id;
                        }
                        metadata.insert("caller".into(), caller);
                    }
                    if let Some(set) = set {
                        metadata.insert("toolsetName".into(), json!(set));
                    }
                    let input = if block["input"].as_object().is_some_and(|o| !o.is_empty()) {
                        block["input"].to_string()
                    } else {
                        String::new()
                    };
                    state.call_names.insert(id.clone(), name.clone());
                    state.blocks.insert(
                        index,
                        Block::ToolUse {
                            id: id.clone(),
                            name: name.clone(),
                            input,
                            provider_executed,
                            metadata: (!metadata.is_empty()).then(|| {
                                JsonObject::from_iter([("anthropic".into(), json!(metadata))])
                            }),
                            toolset_member: set.map(|_| wire_name.to_string()),
                        },
                    );
                    parts.push(ModelStreamPart::ToolInputStart {
                        id,
                        tool_name: name,
                        provider_executed,
                    });
                }
                other if other.ends_with("_tool_result") => {
                    let tool_name = state
                        .call_names
                        .get(block["tool_use_id"].as_str().unwrap_or(""))
                        .cloned()
                        .unwrap_or_else(|| {
                            let name = if other == "tool_search_tool_result" {
                                "tool_search_tool_regex"
                            } else {
                                other.trim_end_matches("_tool_result")
                            };
                            super::anthropic_history::custom_name(name, &state.tools)
                        });
                    let is_error = block["content"]["type"]
                        .as_str()
                        .is_some_and(|t| t.ends_with("_error"));
                    let result = if other == "tool_search_tool_result" {
                        if is_error {
                            json!({"type":"tool_search_tool_result_error","errorCode":block["content"]["error_code"]})
                        } else if let Some(refs) = block["content"]["tool_references"].as_array() {
                            json!(refs.iter().map(|r|json!({"type":"tool-reference","toolName":r["tool_name"]})).collect::<Vec<_>>())
                        } else {
                            return Err(parse_error("Invalid Anthropic tool-search result."));
                        }
                    } else {
                        block["content"].clone()
                    };
                    parts.push(ModelStreamPart::ToolResult {
                        tool_call_id: block["tool_use_id"].as_str().unwrap_or("").to_string(),
                        tool_name,
                        result,
                        is_error,
                    });
                }
                _ => {}
            }
        }
        "content_block_delta" => {
            let index = data["index"].as_u64().unwrap_or(0);
            let delta = &data["delta"];
            match (
                state.blocks.get_mut(&index),
                delta["type"].as_str().unwrap_or(""),
            ) {
                (Some(Block::Text { id }), "text_delta") => {
                    parts.push(ModelStreamPart::TextDelta {
                        id: id.clone(),
                        delta: delta["text"].as_str().unwrap_or("").to_string(),
                    });
                }
                (Some(Block::Compaction { id }), "compaction_delta") => {
                    parts.push(ModelStreamPart::TextDelta {
                        id: id.clone(),
                        delta: delta["content"].as_str().unwrap_or("").to_string(),
                    });
                }
                (Some(Block::Thinking { id, .. }), "thinking_delta") => {
                    parts.push(ModelStreamPart::ReasoningDelta {
                        id: id.clone(),
                        delta: delta["thinking"].as_str().unwrap_or("").to_string(),
                    });
                }
                (Some(Block::Thinking { signature, .. }), "signature_delta") => {
                    let existing = signature.take().unwrap_or_default();
                    *signature = Some(existing + delta["signature"].as_str().unwrap_or(""));
                }
                (Some(Block::ToolUse { id, input, .. }), "input_json_delta") => {
                    let partial = delta["partial_json"].as_str().unwrap_or("");
                    input.push_str(partial);
                    parts.push(ModelStreamPart::ToolInputDelta {
                        id: id.clone(),
                        delta: partial.to_string(),
                    });
                }
                (Some(Block::JsonResponse { id, emitted, .. }), "input_json_delta") => {
                    let partial = delta["partial_json"].as_str().ok_or_else(|| {
                        parse_error("Anthropic JSON response tool delta must be a string.")
                    })?;
                    if !partial.is_empty() {
                        *emitted = true;
                        parts.push(ModelStreamPart::TextDelta {
                            id: id.clone(),
                            delta: partial.into(),
                        });
                    }
                }
                _ => {}
            }
        }
        "content_block_stop" => {
            let index = data["index"].as_u64().unwrap_or(0);
            match state.blocks.remove(&index) {
                Some(Block::JsonResponse { id, seed, emitted }) => {
                    if !emitted && let Some(seed) = seed {
                        parts.push(ModelStreamPart::TextDelta {
                            id: id.clone(),
                            delta: seed,
                        });
                    }
                    parts.push(ModelStreamPart::TextEnd {
                        id,
                        provider_metadata: None,
                    });
                }
                Some(Block::Text { id } | Block::Compaction { id }) => {
                    parts.push(ModelStreamPart::TextEnd {
                        id,
                        provider_metadata: None,
                    })
                }
                Some(Block::Thinking { id, signature }) => {
                    parts.push(ModelStreamPart::ReasoningEnd {
                        id,
                        provider_metadata: signature.map(|signature| {
                            json!({ "anthropic": { "signature": signature } })
                                .as_object()
                                .cloned()
                                .unwrap_or_default()
                        }),
                    })
                }
                Some(Block::ToolUse {
                    id,
                    name,
                    input,
                    provider_executed,
                    metadata,
                    toolset_member,
                }) => {
                    parts.push(ModelStreamPart::ToolInputEnd { id: id.clone() });
                    let (mut parsed, invalid) = parse_tool_input(&input);
                    let mut raw_input = input;
                    if let Some(member) = toolset_member
                        && invalid.is_none()
                    {
                        let mut object = json!({"action":member}).as_object().unwrap().clone();
                        if let Some(input) = parsed.as_object() {
                            object.extend(input.clone());
                        }
                        parsed = json!(object);
                        raw_input = parsed.to_string();
                    }
                    parts.push(ModelStreamPart::ToolCall {
                        tool_call_id: id,
                        tool_name: name,
                        input: parsed,
                        raw_input,
                        provider_executed,
                        invalid,
                        provider_metadata: metadata,
                    });
                }
                None => {}
            }
        }
        "message_delta" => {
            if let Some(verdict) = data["delta"]
                .get("safeguard_results")
                .filter(|value| !value.is_null())
            {
                state.safeguard_results = Some(verdict.clone());
            }
            if let Some(iterations) = data["usage"]
                .get("iterations")
                .filter(|value| !value.is_null())
            {
                state.iterations = Some(iterations.clone());
            }
            for key in [
                "input_tokens",
                "output_tokens",
                "cache_read_input_tokens",
                "cache_creation_input_tokens",
            ] {
                if let Some(value) = data["usage"].get(key) {
                    state.usage_invalid |= value.as_u64().is_none();
                }
            }
            state.output_received |= data["usage"]["output_tokens"].as_u64().is_some();
            if let Some(reason) = data["delta"]["stop_reason"].as_str() {
                state.finish_reason = anthropic_finish_reason(Some(reason));
                if state.saw_json_response && state.finish_reason == FinishReason::ToolCalls {
                    state.finish_reason = FinishReason::Stop;
                }
            }
            if let Some(output) = data["usage"]["output_tokens"].as_u64() {
                state.usage.output_tokens = output;
            }
            if let Some(input) = data["usage"]["input_tokens"].as_u64() {
                state.usage.input_tokens = input;
            }
            if let Some(cached) = data["usage"]["cache_read_input_tokens"].as_u64() {
                state.usage.cache_read_tokens = cached;
            }
            if let Some(cached) = data["usage"]["cache_creation_input_tokens"].as_u64() {
                state.usage.cache_write_tokens = cached;
            }
        }
        "message_stop" => {
            state.finished = true;
            let iterations = state
                .iterations
                .as_ref()
                .map(|iterations| {
                    super::anthropic_compaction::apply_iterations(&mut state.usage, iterations)
                })
                .transpose()?;
            let valid = state.input_received
                && state.output_received
                && !state.usage_invalid
                && state
                    .usage
                    .input_tokens
                    .checked_add(state.usage.cache_read_tokens)
                    .and_then(|n| n.checked_add(state.usage.cache_write_tokens))
                    .is_some();
            let mut metadata = if valid {
                crate::model::terminal_usage_metadata()
            } else {
                JsonObject::new()
            };
            if let Some(iterations) = iterations {
                metadata.insert("anthropic".into(), json!({"iterations":iterations}));
            }
            if let Some(verdict) = &state.safeguard_results {
                metadata.entry("anthropic").or_insert_with(|| json!({}))["safeguardResults"] =
                    verdict.clone();
            }
            parts.push(ModelStreamPart::Finish {
                finish_reason: state.finish_reason,
                usage: state.usage,
                provider_metadata: (!metadata.is_empty()).then_some(metadata),
            });
        }
        "error" => {
            state.usage_invalid = true;
            // The AI SDK surfaces Anthropic's `error` event as a stream error part carrying the
            // provider's `{ type, message }`; the harness classifies it by `type`
            // (`overloaded_error` retries), so the type must survive.
            let message = data["error"]["message"]
                .as_str()
                .unwrap_or("unknown Anthropic stream error")
                .to_string();
            parts.push(ModelStreamPart::Error {
                message,
                error_type: data["error"]["type"].as_str().map(str::to_string),
            });
        }
        _ => {}
    }
    Ok(parts)
}
