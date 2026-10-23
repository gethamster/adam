//! Genuine legacy /completions projection: text prompts and text chunks, not Chat wire.
use crate::model::ModelStream;
use crate::sse::SseEvent;
use crate::{
    FinishReason, GenerateResult, ModelError, ModelRequest, ModelResult, ModelStreamPart,
    ModelUsage, ResponseFormat, ResponseMetadata,
};
use adam_definitions::context::CancelToken;
use adam_protocol::{
    AssistantContentPart, AssistantMessageContent, JsonObject, JsonValue, ModelMessage,
    UserContentPart, UserMessageContent,
};
use futures::{Stream, StreamExt};
use serde_json::json;
const PROVIDER: &str = "azure.completion";

pub(super) fn validate_options(options: &JsonObject) -> ModelResult<()> {
    for key in ["echo", "suffix", "user", "logitBias", "logprobs"] {
        let Some(value) = options.get(key) else {
            continue;
        };
        let valid = match key {
            "echo" => value.is_boolean(),
            "suffix" | "user" => value.is_string(),
            "logitBias" => value
                .as_object()
                .is_some_and(|values| values.values().all(JsonValue::is_number)),
            "logprobs" => value.is_boolean() || value.is_number(),
            _ => unreachable!(),
        };
        if !valid {
            return Err(ModelError::config(
                "Invalid legacy Completion provider option.",
            ));
        }
    }
    Ok(())
}

pub(super) fn prepare(request: &ModelRequest) -> ModelResult<(JsonObject, Vec<String>)> {
    let mut body = JsonObject::new();
    body.insert("prompt".into(), json!(prompt(request)?));
    let mut stop = vec!["\nuser:".to_string()];
    stop.extend(request.stop_sequences.clone().unwrap_or_default());
    body.insert("stop".into(), json!(stop));
    for (key, value) in [
        ("max_tokens", request.max_output_tokens.map(JsonValue::from)),
        ("temperature", request.temperature.map(JsonValue::from)),
        ("top_p", request.top_p.map(JsonValue::from)),
        (
            "frequency_penalty",
            request.frequency_penalty.map(JsonValue::from),
        ),
        (
            "presence_penalty",
            request.presence_penalty.map(JsonValue::from),
        ),
        ("seed", request.seed.map(JsonValue::from)),
    ] {
        if let Some(value) = value {
            body.insert(key.into(), value);
        }
    }
    if let Some(options) = request.provider_namespace("openai") {
        validate_options(options)?;
        for key in ["echo", "suffix", "user", "logitBias", "logprobs"] {
            let Some(value) = options.get(key) else {
                continue;
            };
            match (key, value) {
                ("logprobs", JsonValue::Bool(false)) => {}
                ("logprobs", JsonValue::Bool(true)) => {
                    body.insert("logprobs".into(), json!(0));
                }
                ("logitBias", value) => {
                    body.insert("logit_bias".into(), value.clone());
                }
                (key, value) => {
                    body.insert(key.into(), value.clone());
                }
            }
        }
    }
    let mut warnings = Vec::new();
    if request.top_k.is_some() {
        warnings.push("topK is unsupported by Completion models.".into());
    }
    if !request.tools.is_empty() {
        warnings.push("tools are unsupported by Completion models.".into());
    }
    if request.tool_choice.is_some() {
        warnings.push("toolChoice is unsupported by Completion models.".into());
    }
    if matches!(request.response_format, Some(ResponseFormat::Json { .. })) {
        warnings.push("JSON responseFormat is unsupported by Completion models.".into());
    }
    Ok((body, warnings))
}
fn prompt(request: &ModelRequest) -> ModelResult<String> {
    if request.messages.is_empty() && request.system.is_empty() {
        return Err(ModelError::config("Completion requires a prompt."));
    }
    let mut text = String::new();
    let mut first = true;
    if !request.system.is_empty() {
        text.push_str(
            &request
                .system
                .iter()
                .map(|s| s.content.as_str())
                .collect::<Vec<_>>()
                .join("\n\n"),
        );
        text.push_str("\n\n");
        first = false;
    }
    for message in &request.messages {
        match message {
            ModelMessage::System { content, .. } if first => {
                text.push_str(content);
                text.push_str("\n\n");
            }
            ModelMessage::System { .. } => {
                return Err(ModelError::config(
                    "Unexpected system message in Completion prompt.",
                ));
            }
            ModelMessage::User { content, .. } => {
                let content = match content {
                    UserMessageContent::Text(text) => text.clone(),
                    UserMessageContent::Parts(parts) => parts
                        .iter()
                        .filter_map(|part| {
                            if let UserContentPart::Text { text, .. } = part {
                                Some(text.as_str())
                            } else {
                                None
                            }
                        })
                        .collect::<String>(),
                };
                text.push_str(&format!("user:\n{content}\n\n"));
            }
            ModelMessage::Assistant { content, .. } => {
                let content = match content {
                    AssistantMessageContent::Text(text) => text.clone(),
                    AssistantMessageContent::Parts(parts) => {
                        let mut text = String::new();
                        for part in parts {
                            match part {
                                AssistantContentPart::Text { text: value, .. } => {
                                    text.push_str(value)
                                }
                                AssistantContentPart::ToolCall { .. } => {
                                    return Err(ModelError::config(
                                        "Completion cannot replay tool-call messages.",
                                    ));
                                }
                                _ => {}
                            }
                        }
                        text
                    }
                };
                text.push_str(&format!("assistant:\n{content}\n\n"));
            }
            ModelMessage::Tool { .. } => {
                return Err(ModelError::config(
                    "Completion cannot replay tool messages.",
                ));
            }
        }
        first = false;
    }
    text.push_str("assistant:\n");
    Ok(text)
}
fn invalid() -> ModelError {
    ModelError::Parse {
        provider: PROVIDER.into(),
        message: "Invalid legacy Completion response.".into(),
    }
}
fn response_metadata(value: &JsonValue) -> ModelResult<ResponseMetadata> {
    let string = |key: &str| {
        value
            .get(key)
            .filter(|v| !v.is_null())
            .map(|v| v.as_str().map(str::to_string).ok_or_else(invalid))
            .transpose()
    };
    let timestamp = value
        .get("created")
        .filter(|v| !v.is_null())
        .map(|v| v.as_number().map(ToString::to_string).ok_or_else(invalid))
        .transpose()?;
    Ok(ResponseMetadata {
        id: string("id")?,
        model_id: string("model")?,
        timestamp,
    })
}
fn usage(value: &JsonValue) -> ModelResult<Option<ModelUsage>> {
    let Some(value) = value.get("usage").filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    let integer = |key: &str| {
        value[key]
            .as_u64()
            .or_else(|| {
                value[key]
                    .as_f64()
                    .filter(|v| {
                        v.is_finite() && *v >= 0.0 && v.fract() == 0.0 && *v < u64::MAX as f64
                    })
                    .map(|v| v as u64)
            })
            .ok_or_else(invalid)
    };
    let input_tokens = integer("prompt_tokens")?;
    let output_tokens = integer("completion_tokens")?;
    integer("total_tokens")?;
    Ok(Some(ModelUsage {
        input_tokens,
        output_tokens,
        ..Default::default()
    }))
}
fn logprobs(value: &JsonValue) -> ModelResult<Option<JsonValue>> {
    let Some(value) = value.get("logprobs").filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    if !value["tokens"]
        .as_array()
        .is_some_and(|a| a.iter().all(JsonValue::is_string))
        || !value["token_logprobs"]
            .as_array()
            .is_some_and(|a| a.iter().all(JsonValue::is_number))
        || value
            .get("top_logprobs")
            .filter(|v| !v.is_null())
            .is_some_and(|v| {
                !v.as_array().is_some_and(|a| {
                    a.iter().all(|v| {
                        v.as_object()
                            .is_some_and(|o| o.values().all(JsonValue::is_number))
                    })
                })
            })
    {
        return Err(invalid());
    }
    Ok(Some(value.clone()))
}
pub(super) async fn collect_response(
    response: reqwest::Response,
    request: &ModelRequest,
    warnings: Vec<String>,
) -> ModelResult<GenerateResult> {
    let value = super::json_completion::read(PROVIDER, response, request.abort.as_ref()).await?;
    let choice = value["choices"]
        .as_array()
        .and_then(|c| c.first())
        .ok_or_else(invalid)?;
    let text = choice["text"].as_str().ok_or_else(invalid)?;
    let reason = choice["finish_reason"].as_str().ok_or_else(invalid)?;
    let mut metadata = JsonObject::new();
    if let Some(logprobs) = logprobs(choice)? {
        metadata.insert("logprobs".into(), logprobs);
    }
    Ok(GenerateResult {
        content: vec![crate::GeneratedPart::Text {
            text: text.into(),
            provider_metadata: None,
        }],
        finish_reason: Some(super::convert::openai_finish_reason(Some(reason))),
        usage: usage(&value)?.unwrap_or_default(),
        response: response_metadata(&value)?,
        provider_metadata: Some(JsonObject::from_iter([(
            "openai".into(),
            JsonValue::Object(metadata),
        )])),
        warnings,
    })
}
#[derive(Default)]
struct State {
    started: bool,
    output: bool,
    finished: bool,
    reason: Option<FinishReason>,
    usage: Option<ModelUsage>,
    logprobs: Option<JsonValue>,
    terminal_received: bool,
    failed: bool,
}
fn finish(state: &State) -> Vec<ModelStreamPart> {
    let mut parts = Vec::new();
    if state.started {
        parts.push(ModelStreamPart::TextEnd {
            id: "0".into(),
            provider_metadata: None,
        });
    }
    let mut metadata = if !state.failed
        && state.terminal_received
        && state
            .reason
            .is_some_and(|reason| reason != FinishReason::Error)
        && state.usage.is_some()
    {
        crate::model::terminal_usage_metadata()
    } else {
        JsonObject::new()
    };
    let mut openai = JsonObject::new();
    if let Some(logprobs) = &state.logprobs {
        openai.insert("logprobs".into(), logprobs.clone());
    }
    metadata.insert("openai".into(), JsonValue::Object(openai));
    parts.push(ModelStreamPart::Finish {
        finish_reason: state.reason.unwrap_or(FinishReason::Other),
        usage: state.usage.unwrap_or_default(),
        provider_metadata: Some(metadata),
    });
    parts
}
fn chunk(state: &mut State, value: &JsonValue) -> ModelResult<Vec<ModelStreamPart>> {
    if value.get("error").is_some_and(|error| !error.is_null()) {
        if !state.output {
            return Err(super::openai_stream_error::before_output(PROVIDER, value));
        }
        state.failed = true;
        state.reason = Some(FinishReason::Error);
        return Ok(vec![ModelStreamPart::Error {
            message: "Azure Completion stream reported an error.".into(),
            error_type: None,
        }]);
    }
    let choices = value["choices"].as_array().ok_or_else(invalid)?;
    let mut parts = Vec::new();
    if !state.started {
        parts.push(ModelStreamPart::ResponseMetadata(response_metadata(value)?));
        parts.push(ModelStreamPart::TextStart {
            id: "0".into(),
            provider_metadata: None,
        });
        state.started = true;
    }
    if let Some(usage) = usage(value)? {
        state.usage = Some(usage);
    }
    for choice in choices {
        if choice["text"].as_str().is_none() || !choice["index"].is_number() {
            return Err(invalid());
        }
    }
    if let Some(choice) = choices.first() {
        if let Some(reason) = choice.get("finish_reason").filter(|v| !v.is_null())
            && !state.failed
        {
            state.reason = Some(super::convert::openai_finish_reason(Some(
                reason.as_str().ok_or_else(invalid)?,
            )));
        }
        if let Some(logprobs) = logprobs(choice)? {
            state.logprobs = Some(logprobs);
        }
        if let Some(text) = choice["text"].as_str().filter(|text| !text.is_empty()) {
            parts.push(ModelStreamPart::TextDelta {
                id: "0".into(),
                delta: text.into(),
            });
            state.output = true;
        }
    }
    Ok(parts)
}
pub(super) fn parse_stream<S>(events: S, abort: Option<CancelToken>) -> ModelStream
where
    S: Stream<Item = ModelResult<SseEvent>> + Send + 'static,
{
    let started = futures::stream::once(async {
        Ok(ModelStreamPart::StreamStart {
            warnings: Vec::new(),
        })
    });
    let parts = futures::stream::unfold(
        (
            Box::pin(events),
            State::default(),
            std::collections::VecDeque::new(),
        ),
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
                    if abort.as_ref().is_some_and(CancelToken::is_cancelled) {
                        state.finished = true;
                        queue.push_back(Err(ModelError::Aborted));
                        continue;
                    }
                    let next = match &abort {
                        Some(token) => {
                            tokio::select! { biased; _ = token.cancelled() => { state.finished = true; queue.push_back(Err(ModelError::Aborted)); continue; }, next = events.next() => next }
                        }
                        None => events.next().await,
                    };
                    match next {
                        Some(Ok(event)) if event.data.trim() == "[DONE]" => {
                            state.terminal_received = true;
                            state.finished = true;
                            queue.extend(finish(&state).into_iter().map(Ok));
                        }
                        Some(Ok(event)) => {
                            let parsed = serde_json::from_str::<JsonValue>(&event.data)
                                .map_err(|_| invalid())
                                .and_then(|value| chunk(&mut state, &value));
                            match parsed {
                                Ok(parts) => queue.extend(parts.into_iter().map(Ok)),
                                Err(error) => {
                                    state.finished = true;
                                    queue.push_back(Err(error));
                                }
                            }
                        }
                        Some(Err(error)) => {
                            state.finished = true;
                            queue.push_back(Err(error));
                        }
                        None => {
                            state.finished = true;
                            queue.extend(finish(&state).into_iter().map(Ok));
                        }
                    }
                }
            }
        },
    );
    Box::pin(started.chain(parts))
}
