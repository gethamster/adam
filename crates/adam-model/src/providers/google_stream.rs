//! Gemini SSE, signatures, provider tools and long decode (#23261/#23459/#23513).
use super::google::GoogleModel;
use super::google_options::Prepared;
use crate::{
    FinishReason, LanguageModel, ModelError, ModelRequest, ModelResult, ModelStream,
    ModelStreamPart, ModelUsage, ResponseMetadata,
};
use adam_protocol::{JsonObject, JsonValue};
use futures::StreamExt;
use serde_json::json;
use std::collections::{BTreeSet, VecDeque};

type Events = futures::stream::BoxStream<'static, ModelResult<crate::sse::SseEvent>>;
fn response_events(model: &GoogleModel, response: reqwest::Response) -> Events {
    Box::pin(crate::sse::sse_events(crate::http::body_stream(
        model.provider(),
        response,
    )))
}
fn parse_error(message: &str) -> ModelError {
    ModelError::Parse {
        provider: "google.generative-ai".into(),
        message: message.into(),
    }
}

struct State {
    model: GoogleModel,
    request: ModelRequest,
    body: JsonObject,
    events: Events,
    queue: VecDeque<ModelResult<ModelStreamPart>>,
    block: Option<(bool, String, Option<JsonObject>)>,
    counter: u64,
    server_id: Option<String>,
    server_calls: BTreeSet<(String, String)>,
    client_calls: bool,
    finish: String,
    token: Option<String>,
    seen_tokens: BTreeSet<String>,
    usage: Option<JsonValue>,
    banked: JsonObject,
    metadata: JsonObject,
    grounding: Option<JsonValue>,
    groundings: Vec<JsonValue>,
    initial_prompt: Option<u64>,
    response_metadata: bool,
    failed: bool,
    finished: bool,
    abort_sent: bool,
    receipts_valid: bool,
}

pub(super) fn stream(
    model: GoogleModel,
    prepared: Prepared,
    request: ModelRequest,
    response: reqwest::Response,
) -> ModelStream {
    let events = response_events(&model, response);
    project(model, prepared, request, events)
}

pub(super) fn json_response(
    model: GoogleModel,
    prepared: Prepared,
    request: ModelRequest,
    value: JsonValue,
) -> ModelStream {
    let events = Box::pin(futures::stream::iter([Ok(crate::sse::SseEvent {
        data: value.to_string(),
        ..Default::default()
    })]));
    project(model, prepared, request, events)
}

fn project(
    model: GoogleModel,
    prepared: Prepared,
    request: ModelRequest,
    events: Events,
) -> ModelStream {
    let json_tool = prepared.json_tool.clone();
    let abort = request.abort.clone();
    let mut queue = VecDeque::new();
    queue.push_back(Ok(ModelStreamPart::StreamStart {
        warnings: prepared.warnings,
    }));
    let state = State {
        model,
        request,
        body: prepared.body,
        events,
        queue,
        block: None,
        counter: 0,
        server_id: None,
        server_calls: BTreeSet::new(),
        client_calls: false,
        finish: String::new(),
        token: None,
        seen_tokens: BTreeSet::new(),
        usage: None,
        banked: JsonObject::new(),
        metadata: JsonObject::new(),
        grounding: None,
        groundings: Vec::new(),
        initial_prompt: None,
        response_metadata: false,
        failed: false,
        finished: false,
        abort_sent: false,
        receipts_valid: true,
    };
    let stream = Box::pin(futures::stream::unfold(state, |mut state| async move {
        loop {
            if state.request.is_aborted() {
                if state.abort_sent {
                    return None;
                }
                state.finished = true;
                state.abort_sent = true;
                state.queue.clear();
                return Some((Err(ModelError::Aborted), state));
            }
            if let Some(part) = state.queue.pop_front() {
                return Some((part, state));
            }
            if state.finished {
                return None;
            }
            let next = match &state.request.abort {
                Some(abort) => {
                    tokio::select! {biased;()=abort.cancelled()=>{state.finished=true;state.abort_sent=true;return Some((Err(ModelError::Aborted),state));},part=state.events.next()=>part}
                }
                None => state.events.next().await,
            };
            match next {
                Some(Ok(event)) => {
                    if event.data.trim().is_empty() || event.data.trim() == "[DONE]" {
                        continue;
                    }
                    let value = match serde_json::from_str::<JsonValue>(&event.data) {
                        Ok(value) => value,
                        Err(_) => {
                            state.finished = true;
                            return Some((Err(parse_error("Malformed Google SSE JSON.")), state));
                        }
                    };
                    if let Err(error) = state.handle(&value) {
                        state.finished = true;
                        return Some((Err(error), state));
                    }
                }
                Some(Err(error)) => {
                    state.finished = true;
                    return Some((Err(error), state));
                }
                None => {
                    if state.finish == "CONTINUATION"
                        && !state.failed
                        && let Some(token) = state.token.clone()
                    {
                        if !state.seen_tokens.insert(token.clone()) {
                            state.failed = true;
                            state.queue.push_back(Ok(ModelStreamPart::Error {
                                message: "Google returned a repeated continuation token.".into(),
                                error_type: Some("CONTINUATION_LOOP".into()),
                            }));
                        } else {
                            if state.initial_prompt.is_none() {
                                state.initial_prompt = state
                                    .usage
                                    .as_ref()
                                    .and_then(|u| u["promptTokenCount"].as_u64());
                            }
                            if let Err(error) = state.bank_usage() {
                                state.finished = true;
                                return Some((Err(error), state));
                            }
                            let mut next = state.body.clone();
                            next.insert("continuationToken".into(), json!(token));
                            match state.model.send_body(&next, &state.request).await {
                                Ok(response) => {
                                    state
                                        .groundings
                                        .push(state.grounding.take().unwrap_or(JsonValue::Null));
                                    state.events = response_events(&state.model, response);
                                    state.finish.clear();
                                    state.token = None;
                                    continue;
                                }
                                Err(error) => {
                                    state.failed = true;
                                    state.queue.push_back(Ok(ModelStreamPart::Error {
                                        message: error.to_string(),
                                        error_type: Some("CONTINUATION_FAILED".into()),
                                    }));
                                }
                            }
                        }
                    }
                    if let Err(error) = state.finish_stream() {
                        state.finished = true;
                        return Some((Err(error), state));
                    }
                }
            }
        }
    }));
    super::json_response_tool::convert(stream, json_tool, Vec::new(), abort)
}

impl State {
    fn wrapped(&self, value: JsonValue) -> JsonObject {
        self.model
            .namespaces()
            .iter()
            .map(|name| (name.to_string(), value.clone()))
            .collect()
    }
    fn close_block(&mut self) {
        if let Some((thought, id, provider_metadata)) = self.block.take() {
            self.queue.push_back(Ok(if thought {
                ModelStreamPart::ReasoningEnd {
                    id,
                    provider_metadata,
                }
            } else {
                ModelStreamPart::TextEnd {
                    id,
                    provider_metadata,
                }
            }));
        }
    }
    fn text(&mut self, thought: bool, text: &str, signature: Option<&str>) {
        if self.block.as_ref().is_some_and(|b| b.0 != thought) {
            self.close_block();
        }
        let metadata = signature.map(|s| self.wrapped(json!({"thoughtSignature":s})));
        if self.block.is_none() {
            let id = format!("google_{}", self.counter);
            self.counter += 1;
            self.block = Some((thought, id.clone(), metadata.clone()));
            self.queue.push_back(Ok(if thought {
                ModelStreamPart::ReasoningStart {
                    id,
                    provider_metadata: metadata.clone(),
                }
            } else {
                ModelStreamPart::TextStart {
                    id,
                    provider_metadata: metadata.clone(),
                }
            }));
        }
        if let Some((_, id, stored)) = &mut self.block {
            if metadata.is_some() {
                *stored = metadata;
            }
            if !text.is_empty() {
                self.queue.push_back(Ok(if thought {
                    ModelStreamPart::ReasoningDelta {
                        id: id.clone(),
                        delta: text.into(),
                    }
                } else {
                    ModelStreamPart::TextDelta {
                        id: id.clone(),
                        delta: text.into(),
                    }
                }));
            }
        }
    }
    fn call(
        &mut self,
        id: String,
        name: String,
        input: JsonValue,
        provider: bool,
        metadata: Option<JsonObject>,
    ) {
        self.close_block();
        let raw = if let Some(input) = input.as_str() {
            input.into()
        } else {
            input.to_string()
        };
        let (input, invalid) = super::convert::parse_tool_input(&raw);
        self.queue.extend([
            Ok(ModelStreamPart::ToolInputStart {
                id: id.clone(),
                tool_name: name.clone(),
                provider_executed: provider,
            }),
            Ok(ModelStreamPart::ToolInputDelta {
                id: id.clone(),
                delta: raw.clone(),
            }),
            Ok(ModelStreamPart::ToolInputEnd { id: id.clone() }),
            Ok(ModelStreamPart::ToolCall {
                tool_call_id: id,
                tool_name: name,
                input,
                raw_input: raw,
                provider_executed: provider,
                invalid,
                provider_metadata: metadata,
            }),
        ]);
        self.client_calls |= !provider;
    }
    fn handle(&mut self, value: &JsonValue) -> ModelResult<()> {
        if let Some(error) = value.get("error").filter(|v| !v.is_null()) {
            self.failed = true;
            self.finish = "ERROR".into();
            self.queue.push_back(Ok(ModelStreamPart::Error {
                message: error["message"]
                    .as_str()
                    .unwrap_or("Google stream error")
                    .into(),
                error_type: error["status"].as_str().map(str::to_string),
            }));
            return Ok(());
        }
        if !self.response_metadata && value["responseId"].is_string() {
            self.response_metadata = true;
            self.queue
                .push_back(Ok(ModelStreamPart::ResponseMetadata(ResponseMetadata {
                    id: value["responseId"].as_str().map(str::to_string),
                    model_id: value["modelVersion"].as_str().map(str::to_string),
                    timestamp: None,
                })));
        }
        if let Some(usage) = value.get("usageMetadata").filter(|v| !v.is_null()) {
            self.usage = Some(usage.clone());
        }
        if let Some(feedback) = value.get("promptFeedback").filter(|v| !v.is_null()) {
            self.metadata
                .insert("promptFeedback".into(), feedback.clone());
        }
        let Some(candidate) = value["candidates"].as_array().and_then(|c| c.first()) else {
            if !self.failed
                && value["promptFeedback"]["blockReason"]
                    .as_str()
                    .is_some_and(|reason| !matches!(reason, "BLOCK_REASON_UNSPECIFIED" | ""))
            {
                self.finish = "SAFETY".into();
            }
            return Ok(());
        };
        for key in [
            "groundingMetadata",
            "urlContextMetadata",
            "safetyRatings",
            "finishMessage",
        ] {
            if let Some(value) = candidate.get(key).filter(|v| !v.is_null()) {
                if key == "groundingMetadata" {
                    self.grounding = Some(value.clone());
                }
                self.metadata.insert(key.into(), value.clone());
            }
        }
        if !self.failed
            && let Some(reason) = candidate["finishReason"].as_str()
        {
            self.finish = reason.into();
        }
        if let Some(token) = candidate["continuationToken"].as_str() {
            self.token = Some(token.into());
        }
        for part in candidate["content"]["parts"]
            .as_array()
            .into_iter()
            .flatten()
        {
            let signature = part["thoughtSignature"].as_str();
            if part.get("text").is_some() {
                self.text(
                    part["thought"].as_bool().unwrap_or(false),
                    part["text"].as_str().unwrap_or(""),
                    signature,
                );
            } else if let Some(call) = part.get("functionCall") {
                if call.get("partialArgs").is_some() || call["willContinue"] == true {
                    return Err(ModelError::config(
                        "Vertex partial function-call argument streaming is not implemented.",
                    ));
                }
                let Some(name) = call["name"].as_str() else {
                    return Err(parse_error("Google function call is missing a name."));
                };
                let input = call.get("args").cloned().unwrap_or_else(|| json!({}));
                let id = call["id"].as_str().map(str::to_string).unwrap_or_else(|| {
                    self.counter += 1;
                    format!("google_call_{}", self.counter)
                });
                let metadata = signature.map(|s| self.wrapped(json!({"thoughtSignature":s})));
                self.call(id, name.into(), input, false, metadata);
            } else if let Some(code) = part.get("executableCode") {
                self.counter += 1;
                let id = format!("google_code_{}", self.counter);
                self.server_id = Some(id.clone());
                let metadata = signature.map(|s| self.wrapped(json!({"thoughtSignature":s})));
                self.call(id, "code_execution".into(), code.clone(), true, metadata);
            } else if let Some(result) = part.get("codeExecutionResult") {
                if signature.is_some() {
                    return Err(ModelError::config(
                        "Native Google signed code results require tool-result metadata support, which is not implemented.",
                    ));
                }
                let id = self
                    .server_id
                    .take()
                    .ok_or_else(|| parse_error("Google code result has no corresponding call."))?;
                self.queue.push_back(Ok(ModelStreamPart::ToolResult {
                    tool_call_id: id,
                    tool_name: "code_execution".into(),
                    result: result.clone(),
                    is_error: result["outcome"] != "OUTCOME_OK",
                }));
            } else if let Some(call) = part.get("toolCall") {
                let id = call["id"]
                    .as_str()
                    .ok_or_else(|| parse_error("Google server tool call is missing an ID."))?
                    .to_string();
                let kind = call["toolType"]
                    .as_str()
                    .ok_or_else(|| parse_error("Google server tool call is missing a type."))?;
                let mut metadata = json!({"serverToolCallId":id,"serverToolType":kind});
                if let Some(signature) = signature {
                    metadata["thoughtSignature"] = json!(signature);
                }
                self.server_id = Some(id.clone());
                self.server_calls.insert((id.clone(), kind.to_string()));
                self.call(
                    id,
                    format!("server:{kind}"),
                    call.get("args").cloned().unwrap_or_else(|| json!({})),
                    true,
                    Some(self.wrapped(metadata)),
                );
            } else if let Some(result) = part.get("toolResponse") {
                if signature.is_some() {
                    return Err(ModelError::config(
                        "Native Google signed server-tool results require tool-result metadata support, which is not implemented.",
                    ));
                }
                let pending = self.server_id.take();
                let id = result["id"]
                    .as_str()
                    .map(str::to_string)
                    .or(pending)
                    .ok_or_else(|| parse_error("Google server tool result is missing an ID."))?;
                let kind = result["toolType"]
                    .as_str()
                    .ok_or_else(|| parse_error("Google server tool result is missing a type."))?;
                if !self.server_calls.contains(&(id.clone(), kind.to_string())) {
                    return Err(ModelError::config(
                        "Native Google standalone server-tool results require tool-result metadata support, which is not implemented.",
                    ));
                }
                self.queue.push_back(Ok(ModelStreamPart::ToolResult {
                    tool_call_id: id,
                    tool_name: format!("server:{kind}"),
                    result: result.get("response").cloned().unwrap_or_else(|| json!({})),
                    is_error: false,
                }));
            } else if part.get("inlineData").is_some() || part.get("fileData").is_some() {
                return Err(ModelError::config(
                    "Native Google generated-media parts are not implemented.",
                ));
            }
        }
        Ok(())
    }
    fn bank_usage(&mut self) -> ModelResult<()> {
        let Some(usage) = self.usage.take() else {
            self.receipts_valid = false;
            return Ok(());
        };
        self.receipts_valid &=
            usage["promptTokenCount"].is_u64() && usage["candidatesTokenCount"].is_u64();
        let prompt = usage["promptTokenCount"].as_u64().unwrap_or(0);
        let tool = usage["toolUsePromptTokenCount"].as_u64().unwrap_or(0);
        let cached = usage["cachedContentTokenCount"].as_u64().unwrap_or(0);
        if cached
            > prompt
                .checked_add(tool)
                .ok_or_else(|| parse_error("Google input token count overflow."))?
        {
            return Err(parse_error(
                "Google cached token count exceeds input for one request.",
            ));
        }
        for (key, value) in usage
            .as_object()
            .ok_or_else(|| parse_error("Invalid Google usage metadata."))?
        {
            if key.ends_with("TokenCount") {
                if value.is_null() {
                    continue;
                }
                let value = value
                    .as_u64()
                    .ok_or_else(|| parse_error("Invalid Google token count."))?;
                let old = self
                    .banked
                    .get(key)
                    .and_then(JsonValue::as_u64)
                    .unwrap_or(0);
                self.banked.insert(
                    key.clone(),
                    json!(
                        old.checked_add(value)
                            .ok_or_else(|| parse_error("Google token count overflow."))?
                    ),
                );
            } else if key.ends_with("TokensDetails") {
                if value.is_null() {
                    self.banked.entry(key.clone()).or_insert(JsonValue::Null);
                    continue;
                }
                let incoming = value
                    .as_array()
                    .ok_or_else(|| parse_error("Invalid Google modality receipts."))?;
                let merged = self.banked.entry(key.clone()).or_insert_with(|| json!([]));
                if merged.is_null() {
                    *merged = json!([]);
                }
                let entries = merged
                    .as_array_mut()
                    .ok_or_else(|| parse_error("Invalid Google modality receipts."))?;
                for incoming in incoming {
                    let modality = incoming["modality"]
                        .as_str()
                        .ok_or_else(|| parse_error("Missing Google receipt modality."))?;
                    let count = incoming["tokenCount"]
                        .as_u64()
                        .ok_or_else(|| parse_error("Invalid Google modality token count."))?;
                    if let Some(old) = entries
                        .iter_mut()
                        .find(|entry| entry["modality"] == modality)
                    {
                        old["tokenCount"] = json!(
                            old["tokenCount"]
                                .as_u64()
                                .unwrap_or(0)
                                .checked_add(count)
                                .ok_or_else(|| parse_error(
                                    "Google modality token count overflow."
                                ))?
                        );
                    } else {
                        entries.push(json!({"modality":modality,"tokenCount":count}));
                    }
                }
            } else {
                self.banked.insert(key.clone(), value.clone());
            }
        }
        Ok(())
    }
    fn finish_stream(&mut self) -> ModelResult<()> {
        self.close_block();
        self.bank_usage()?;
        let count = |key: &str| {
            self.banked
                .get(key)
                .and_then(JsonValue::as_u64)
                .unwrap_or(0)
        };
        let input = count("promptTokenCount")
            .checked_add(count("toolUsePromptTokenCount"))
            .ok_or_else(|| parse_error("Google input token count overflow."))?;
        let cached = count("cachedContentTokenCount");
        let usage = ModelUsage {
            input_tokens: input
                .checked_sub(cached)
                .ok_or_else(|| parse_error("Google cached token count exceeds input."))?,
            cache_read_tokens: cached,
            cache_write_tokens: 0,
            output_tokens: count("candidatesTokenCount")
                .checked_add(count("thoughtsTokenCount"))
                .ok_or_else(|| parse_error("Google output token count overflow."))?,
            reasoning_tokens: count("thoughtsTokenCount"),
        };
        if !self.groundings.is_empty() {
            self.groundings
                .push(self.grounding.take().unwrap_or(JsonValue::Null));
            self.metadata
                .insert("groundingMetadataPerRequest".into(), json!(self.groundings));
        }
        if let Some(initial) = self.initial_prompt {
            self.metadata
                .insert("initialPromptTokenCount".into(), json!(initial));
        }
        if matches!(self.finish.as_str(), "MAX_TOKENS" | "CONTINUATION")
            && let Some(token) = &self.token
        {
            self.metadata
                .insert("continuationToken".into(), json!(token));
        }
        self.metadata
            .insert("usageMetadata".into(), json!(self.banked));
        self.metadata
            .insert("finishReason".into(), json!(self.finish));
        let mut metadata = self.wrapped(json!(self.metadata));
        if self.receipts_valid && !self.failed && !self.finish.is_empty() {
            metadata.extend(crate::model::terminal_usage_metadata());
        }
        let reason = match self.finish.as_str() {
            "STOP" => {
                if self.client_calls {
                    FinishReason::ToolCalls
                } else {
                    FinishReason::Stop
                }
            }
            "MAX_TOKENS" | "CONTINUATION" => FinishReason::Length,
            "SAFETY" | "IMAGE_SAFETY" | "RECITATION" | "BLOCKLIST" | "PROHIBITED_CONTENT"
            | "SPII" => FinishReason::ContentFilter,
            "ERROR" | "MALFORMED_FUNCTION_CALL" => FinishReason::Error,
            _ => FinishReason::Other,
        };
        self.queue.push_back(Ok(ModelStreamPart::Finish {
            finish_reason: reason,
            usage,
            provider_metadata: Some(metadata),
        }));
        self.finished = true;
        Ok(())
    }
}
