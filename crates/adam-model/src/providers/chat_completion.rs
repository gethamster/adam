//! Dedicated native JSON Chat completion projection, including audio transcripts (#21338).
use crate::{GenerateResult, ModelError, ModelResult};
use adam_definitions::context::CancelToken;
use adam_protocol::JsonValue;
use serde_json::json;

pub(super) async fn collect_response(
    provider: &str,
    response: reqwest::Response,
    abort: Option<&CancelToken>,
    warnings: Vec<String>,
) -> ModelResult<GenerateResult> {
    let value = super::json_completion::read(provider, response, abort).await?;
    let event = completion_chunk(provider, value)?;
    // The complete HTTP JSON response is the terminal provider receipt. Reuse the validated
    // native usage/tool collector; no usage is inferred from audio or arbitrary metadata.
    let events = futures::stream::iter([
        Ok(crate::sse::SseEvent {
            data: event.to_string(),
            ..Default::default()
        }),
        Ok(crate::sse::SseEvent {
            data: "[DONE]".into(),
            ..Default::default()
        }),
    ]);
    let mut result = crate::model::collect_stream(super::openai_chat::parse_chat_stream(
        provider,
        events,
        abort.cloned(),
    ))
    .await?;
    result.warnings = warnings;
    Ok(result)
}
fn invalid(provider: &str) -> ModelError {
    ModelError::Parse {
        provider: provider.into(),
        message: "Invalid Chat JSON completion response.".into(),
    }
}
pub(super) fn completion_chunk(provider: &str, mut value: JsonValue) -> ModelResult<JsonValue> {
    let error = || invalid(provider);
    let choice = value["choices"]
        .as_array()
        .and_then(|choices| choices.first())
        .ok_or_else(error)?;
    let message = choice["message"].as_object().ok_or_else(error)?;
    if message
        .get("role")
        .is_some_and(|role| !role.is_null() && role != "assistant")
        || message
            .get("content")
            .is_some_and(|text| !text.is_null() && !text.is_string())
    {
        return Err(error());
    }
    let audio = message.get("audio").filter(|audio| !audio.is_null());
    if audio.is_some_and(|audio| {
        !audio.is_object()
            || audio
                .get("transcript")
                .is_some_and(|text| !text.is_null() && !text.is_string())
    }) {
        return Err(error());
    }
    if let Some(calls) = message.get("tool_calls").filter(|calls| !calls.is_null()) {
        let calls = calls.as_array().ok_or_else(error)?;
        for call in calls {
            if call["id"].as_str().is_none()
                || call["function"]["name"].as_str().is_none()
                || call["function"]["arguments"].as_str().is_none()
            {
                return Err(error());
            }
        }
    }
    let mut delta = JsonValue::Object(message.clone());
    if delta["content"].as_str().is_none_or(str::is_empty) {
        delta["content"] = audio
            .and_then(|audio| audio.get("transcript"))
            .cloned()
            .unwrap_or(JsonValue::Null);
    }
    let finish = choice["finish_reason"].clone();
    value["choices"] = json!([{"delta":delta,"finish_reason":finish}]);
    Ok(value)
}
