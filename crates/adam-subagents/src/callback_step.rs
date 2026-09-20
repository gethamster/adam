//! The session's own terminal callback (`subagents/callback-step.ts`).
//!
//! Absence is a no-op. Once callback metadata is present, delivery is part of the remote
//! delegation result path, so failures are reported instead of being swallowed: the caller runs
//! these inside a durable step, so an error hands retry policy back to the workflow engine rather
//! than falsely marking the delivery complete.

use adam_context::key_names::SESSION_CALLBACK_CONTEXT_KEY_NAME;
use adam_protocol::{
    JsonObject, JsonValue, SessionCallback, SubagentAuthorizationEvent, TokenUsage,
};

use crate::agent_handle_errors::SESSION_FAILED;
use crate::http::{HttpRequest, RemoteHttp};
use crate::parent_notification::to_error_message;

/// Parses the serialized session callback on a run context.
pub fn parse_serialized_session_callback(
    serialized_context: &JsonObject,
) -> Result<Option<SessionCallback>, String> {
    let Some(value) = serialized_context.get(SESSION_CALLBACK_CONTEXT_KEY_NAME) else {
        return Ok(None);
    };
    serde_json::from_value(value.clone())
        .map(Some)
        .map_err(|_| "Serialized session callback is invalid.".to_string())
}

/// The body one task event callback posts to its parent capability.
pub fn task_event_callback_body(
    callback: &SessionCallback,
    child_continuation_token: &str,
    child_session_id: &str,
    event: &TaskCallbackEvent,
) -> Option<JsonValue> {
    let task_id = callback.task_id.as_ref()?;
    let (kind, event) = match event {
        TaskCallbackEvent::InputRequested(data) => ("task.input-requested", data.clone()),
        TaskCallbackEvent::Authorization(event) => (
            "task.authorization",
            serde_json::to_value(event).unwrap_or(JsonValue::Null),
        ),
    };
    Some(serde_json::json!({
        "callId": callback.call_id,
        "childContinuationToken": child_continuation_token,
        "childSessionId": child_session_id,
        "event": event,
        "kind": kind,
        "subagentName": callback.subagent_name,
        "taskId": task_id,
    }))
}

/// What a task-owned child reports to its parent callback.
#[derive(Clone, Debug, PartialEq)]
pub enum TaskCallbackEvent {
    /// The `data` of an `input.requested` event.
    InputRequested(JsonValue),
    Authorization(SubagentAuthorizationEvent),
}

/// The body one terminal session callback posts.
///
/// `usage` — the session's token totals — rides along on completed callbacks so the caller can
/// attribute this agent's spend. Failed callbacks never carry usage on the success path.
pub fn session_callback_body(
    callback: &SessionCallback,
    session_id: &str,
    output: Option<&JsonValue>,
    error: Option<&JsonValue>,
    usage: Option<&TokenUsage>,
) -> JsonValue {
    match error {
        None => {
            let mut body = serde_json::json!({
                "callId": callback.call_id,
                "kind": "session.completed",
                "output": output.cloned().unwrap_or(JsonValue::String(String::new())),
                "sessionId": session_id,
                "subagentName": callback.subagent_name,
            });
            if let Some(usage) = usage {
                body["usage"] = serde_json::to_value(usage).unwrap_or(JsonValue::Null);
            }
            body
        }
        Some(error) => serde_json::json!({
            "callId": callback.call_id,
            "error": {
                "code": SESSION_FAILED,
                "message": to_error_message(error),
            },
            "kind": "session.failed",
            "sessionId": session_id,
            "subagentName": callback.subagent_name,
            "usage": usage.map(|usage| serde_json::to_value(usage).unwrap_or(JsonValue::Null)),
        }),
    }
}

/// Posts one callback body, failing on a non-2xx response.
pub async fn post_session_callback_request(
    http: &dyn RemoteHttp,
    url: &str,
    body: &JsonValue,
    label: &str,
) -> Result<(), String> {
    let request = HttpRequest::post(url)
        .with_json_body(body)
        .map_err(|error| error.to_string())?;
    let response = http
        .send(request)
        .await
        .map_err(|error| error.to_string())?;
    if response.ok() {
        return Ok(());
    }
    Err(format!(
        "{label} callback failed with HTTP {}.",
        response.status
    ))
}

/// Sends the configured session terminal callback.
pub async fn fire_session_callback(
    http: &dyn RemoteHttp,
    serialized_context: &JsonObject,
    output: Option<&JsonValue>,
    error: Option<&JsonValue>,
    usage: Option<&TokenUsage>,
) -> Result<(), String> {
    let session_id = serialized_context
        .get("eve.sessionId")
        .and_then(JsonValue::as_str)
        .unwrap_or_default();
    let Some(callback) = parse_serialized_session_callback(serialized_context)? else {
        return Ok(());
    };
    let body = session_callback_body(&callback, session_id, output, error, usage);
    post_session_callback_request(http, &callback.url, &body, "Session").await
}

/// Sends task-owned remote HITL and authorization events to the parent callback capability.
pub async fn fire_task_event_callback(
    http: &dyn RemoteHttp,
    callback: &SessionCallback,
    child_continuation_token: &str,
    child_session_id: &str,
    event: &TaskCallbackEvent,
) -> Result<(), String> {
    let Some(body) =
        task_event_callback_body(callback, child_continuation_token, child_session_id, event)
    else {
        return Ok(());
    };
    post_session_callback_request(http, &callback.url, &body, "Task event").await
}

#[cfg(test)]
mod tests {
    //! Port of `subagents/callback-step.test.ts`.

    use super::*;
    use crate::http::testing::FakeRemoteHttp;
    use serde_json::json;

    fn callback(task_id: Option<&str>) -> SessionCallback {
        SessionCallback {
            call_id: "call-1".into(),
            subagent_name: "writer".into(),
            task_id: task_id.map(str::to_string),
            token: "cb-token".into(),
            url: "https://parent.example/eve/v1/callback/cb-token".into(),
        }
    }

    fn context(value: JsonValue) -> JsonObject {
        value.as_object().cloned().expect("object")
    }

    #[tokio::test]
    async fn a_root_session_fires_no_callback() {
        let http = FakeRemoteHttp::constant(202, "{}");
        fire_session_callback(&http, &JsonObject::new(), Some(&json!("x")), None, None)
            .await
            .expect("no-op");
        assert!(http.requests().is_empty());
    }

    #[tokio::test]
    async fn an_invalid_serialized_callback_is_rejected() {
        let http = FakeRemoteHttp::constant(202, "{}");
        let context = context(json!({ SESSION_CALLBACK_CONTEXT_KEY_NAME: {"callId": 7} }));
        assert_eq!(
            fire_session_callback(&http, &context, None, None, None).await,
            Err("Serialized session callback is invalid.".into())
        );
    }

    #[tokio::test]
    async fn a_completed_session_posts_its_output_and_usage() {
        let http = FakeRemoteHttp::constant(202, "{}");
        let usage = TokenUsage {
            cache_read_tokens: 0,
            cache_write_tokens: 0,
            cost_usd: None,
            input_tokens: 5,
            output_tokens: 6,
        };
        let context = context(json!({
            "eve.sessionId": "child-1",
            SESSION_CALLBACK_CONTEXT_KEY_NAME: serde_json::to_value(callback(None)).unwrap(),
        }));
        fire_session_callback(&http, &context, Some(&json!("done")), None, Some(&usage))
            .await
            .expect("posted");
        let body = http.last_body().expect("body");
        assert_eq!(body["kind"], json!("session.completed"));
        assert_eq!(body["output"], json!("done"));
        assert_eq!(body["sessionId"], json!("child-1"));
        assert_eq!(body["usage"]["inputTokens"], json!(5));
    }

    #[tokio::test]
    async fn a_failed_session_posts_the_closed_error_code() {
        let http = FakeRemoteHttp::constant(202, "{}");
        let context = context(json!({
            "eve.sessionId": "child-1",
            SESSION_CALLBACK_CONTEXT_KEY_NAME: serde_json::to_value(callback(None)).unwrap(),
        }));
        fire_session_callback(&http, &context, None, Some(&json!("boom")), None)
            .await
            .expect("posted");
        let body = http.last_body().expect("body");
        assert_eq!(body["kind"], json!("session.failed"));
        assert_eq!(
            body["error"],
            json!({"code": SESSION_FAILED, "message": "boom"})
        );
    }

    #[tokio::test]
    async fn a_non_2xx_callback_response_fails_the_step() {
        let http = FakeRemoteHttp::constant(500, "");
        let context = context(json!({
            "eve.sessionId": "child-1",
            SESSION_CALLBACK_CONTEXT_KEY_NAME: serde_json::to_value(callback(None)).unwrap(),
        }));
        assert_eq!(
            fire_session_callback(&http, &context, Some(&json!("x")), None, None).await,
            Err("Session callback failed with HTTP 500.".into())
        );
    }

    #[tokio::test]
    async fn a_task_event_callback_is_a_no_op_without_a_task_id() {
        let http = FakeRemoteHttp::constant(202, "{}");
        fire_task_event_callback(
            &http,
            &callback(None),
            "child-token",
            "child-1",
            &TaskCallbackEvent::InputRequested(json!({"requests": []})),
        )
        .await
        .expect("no-op");
        assert!(http.requests().is_empty());
    }

    #[tokio::test]
    async fn a_task_event_callback_carries_its_coordinates() {
        let http = FakeRemoteHttp::constant(202, "{}");
        fire_task_event_callback(
            &http,
            &callback(Some("task_1")),
            "child-token",
            "child-1",
            &TaskCallbackEvent::InputRequested(json!({"requests": [], "sequence": 1})),
        )
        .await
        .expect("posted");
        let body = http.last_body().expect("body");
        assert_eq!(body["kind"], json!("task.input-requested"));
        assert_eq!(body["taskId"], json!("task_1"));
        assert_eq!(body["childContinuationToken"], json!("child-token"));
        assert_eq!(body["childSessionId"], json!("child-1"));
    }
}
