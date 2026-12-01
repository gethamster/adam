//! Small shared helpers for the `limits/*.eval.rs` evals.

use adam_client::transport::Method;
use adam_evals::{EvalAbort, EvalTargetHandle};
use adam_protocol::JsonValue;

/// POSTs a JSON body to `path` and parses the JSON response body, alongside its status code.
pub async fn post_json(
    target: &EvalTargetHandle,
    path: &str,
    body: JsonValue,
) -> Result<(u16, JsonValue), EvalAbort> {
    let bytes = bytes::Bytes::from(serde_json::to_vec(&body)?);
    let response = target.fetch(path, Method::Post, Some(bytes)).await?;
    let status = response.status;
    let text = response.text().await?;
    let parsed = serde_json::from_str(&text).unwrap_or(JsonValue::Null);
    Ok((status, parsed))
}

/// The session-limit continuation prompt a held turn raised, read from its live
/// `input.requested` event.
///
/// A budget park keeps the owning turn open and emits no turn epilogue (see
/// `docs/agent-config.md`, "Session usage limits"), so there is no turn boundary from which the
/// eval session could project pending requests. The prompt is read from the event instead and
/// answered with `respond`, which resumes or cancels that same turn.
pub async fn held_limit_prompt(
    live: &adam_evals::EvalLiveTurn,
) -> Result<adam_protocol::InputRequest, EvalAbort> {
    let event = live
        .wait_for_event(
            "input.requested",
            Some(adam_evals::ValueMatcher::object([(
                "requests",
                adam_evals::ValueMatcher::predicate(|value| {
                    value.and_then(JsonValue::as_array).is_some_and(|requests| {
                        requests.iter().any(|request| {
                            request["action"]["toolName"] == "session_limit_continuation"
                        })
                    })
                }),
            )])),
        )
        .await?;
    let data = adam_evals::r#match::event_data(&event)
        .ok_or_else(|| EvalAbort::failed("input.requested event has no data"))?;
    let requests: Vec<adam_protocol::InputRequest> =
        serde_json::from_value(data["requests"].clone())?;
    let [request] = requests.as_slice() else {
        return Err(EvalAbort::failed(format!(
            "expected one session-limit prompt, found {}",
            requests.len()
        )));
    };
    let option_ids: Vec<&str> = request
        .options
        .iter()
        .flatten()
        .map(|option| option.id.as_str())
        .collect();
    if option_ids != ["continue", "stop"]
        || request.display != Some(adam_protocol::input::InputDisplay::Confirmation)
    {
        return Err(EvalAbort::failed(format!(
            "the session-limit prompt offers continue/stop as a confirmation: {request:?}"
        )));
    }
    if !request.request_id.contains(":limit:") {
        return Err(EvalAbort::failed(format!(
            "session-limit request id {:?} is not a limit request",
            request.request_id
        )));
    }
    Ok(request.clone())
}

/// Answers a held session-limit prompt with `option` (`continue` or `stop`).
pub fn limit_answer(
    request: &adam_protocol::InputRequest,
    option: &str,
) -> Vec<adam_protocol::InputResponse> {
    vec![adam_protocol::InputResponse {
        option_id: Some(option.to_string()),
        request_id: request.request_id.clone(),
        text: None,
    }]
}
