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
use crate::http::{HttpRequest, HttpResponse, HttpResult, RemoteHttp};
use crate::parent_notification::to_error_message;

/// Parses the serialized session callback on a run context against the strict wire schema
/// (`parseSessionCallback`: known keys only, non-empty strings, an absolute callback-route URL
/// whose token matches, and a non-reserved host).
pub fn parse_serialized_session_callback(
    serialized_context: &JsonObject,
) -> Result<Option<SessionCallback>, String> {
    let Some(value) = serialized_context.get(SESSION_CALLBACK_CONTEXT_KEY_NAME) else {
        return Ok(None);
    };
    match adam_channel::session_callback::parse_session_callback(value) {
        adam_channel::session_callback::SessionCallbackParseResult::Ok(callback) => {
            Ok(Some(callback))
        }
        adam_channel::session_callback::SessionCallbackParseResult::Err { message } => {
            tracing::error!(cause = %message, "invalid session callback metadata");
            Err("Serialized session callback is invalid.".to_string())
        }
    }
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
        Some(error) => {
            let mut body = serde_json::json!({
                "callId": callback.call_id,
                "error": {
                    "code": SESSION_FAILED,
                    "message": to_error_message(error),
                },
                "kind": "session.failed",
                "sessionId": session_id,
                "subagentName": callback.subagent_name,
            });
            // `JSON.stringify` drops an undefined `usage`; it is never posted as `null`.
            if let Some(usage) = usage {
                body["usage"] = serde_json::to_value(usage).unwrap_or(JsonValue::Null);
            }
            body
        }
    }
}

/// eve `postSessionCallbackRequest` (`execution/session-callback-request.ts`): posts one
/// framework callback payload with the shared callback transport policy.
///
/// A transport failure or non-2xx response is logged once as `callback delivery failed` with a
/// redacted summary ([`callback_log_fields`]: the origin and the route with its capability token
/// replaced by `[redacted]`, never the full URL or the body) unless `log_failures` is false — the
/// caller then owns failure logging, as best-effort activity submission does. The response (or
/// transport error) is returned unchanged either way.
pub async fn send_session_callback_request(
    http: &dyn RemoteHttp,
    url: &str,
    body: &JsonValue,
    log_failures: bool,
) -> HttpResult<HttpResponse> {
    // eve's `redirect: "error"`: a validated callback host must not 3xx-bounce the framework to
    // an internal or metadata address after the URL check already passed.
    let request = HttpRequest::post(url)
        .refusing_redirects()
        .with_json_body(body)?;
    let fields = || callback_log_fields(url, body);
    match http.send(request).await {
        Err(error) => {
            if log_failures {
                // Transport errors can carry the capability URL in their cause chain: log a safe
                // summary and keep the original error for the caller.
                let fields = fields();
                tracing::error!(
                    target: "eve::execution.session-callback",
                    callback_origin = fields.callback_origin.as_deref(),
                    callback_path = %fields.callback_path,
                    kind = fields.kind.as_deref(),
                    call_id = fields.call_id.as_deref(),
                    task_id = fields.task_id.as_deref(),
                    session_id = fields.session_id.as_deref(),
                    child_session_id = fields.child_session_id.as_deref(),
                    subagent_name = fields.subagent_name.as_deref(),
                    update_epoch = fields.update_epoch.as_deref(),
                    update_index = fields.update_index,
                    failure = "transport",
                    error = "Callback request failed before receiving a response.",
                    "callback delivery failed"
                );
            }
            Err(error)
        }
        Ok(response) => {
            if !response.ok() && log_failures {
                let fields = fields();
                tracing::error!(
                    target: "eve::execution.session-callback",
                    callback_origin = fields.callback_origin.as_deref(),
                    callback_path = %fields.callback_path,
                    kind = fields.kind.as_deref(),
                    call_id = fields.call_id.as_deref(),
                    task_id = fields.task_id.as_deref(),
                    session_id = fields.session_id.as_deref(),
                    child_session_id = fields.child_session_id.as_deref(),
                    subagent_name = fields.subagent_name.as_deref(),
                    update_epoch = fields.update_epoch.as_deref(),
                    update_index = fields.update_index,
                    failure = "http",
                    status_code = response.status,
                    error = %format_args!("Callback request failed with HTTP {}.", response.status),
                    "callback delivery failed"
                );
            }
            Ok(response)
        }
    }
}

/// The safe summary a failed callback delivery logs (eve `callbackLogFields`).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct CallbackLogFields {
    pub callback_origin: Option<String>,
    /// The callback route with its capability token redacted (`/eve/v1/callback/[redacted]`), or
    /// just `[redacted]` when the path is not a callback or activity route.
    pub callback_path: String,
    pub kind: Option<String>,
    pub call_id: Option<String>,
    pub task_id: Option<String>,
    pub session_id: Option<String>,
    pub child_session_id: Option<String>,
    pub subagent_name: Option<String>,
    pub update_epoch: Option<String>,
    pub update_index: Option<f64>,
}

/// eve `callbackLogFields`: the origin, the route up to its `/callback` or `/activity` segment
/// with everything after it redacted, and the body's identifying string fields.
pub fn callback_log_fields(url: &str, body: &JsonValue) -> CallbackLogFields {
    let parsed = url::Url::parse(url).ok();
    let route = parsed.as_ref().and_then(|url| {
        let path = url.path();
        ["/callback/", "/activity/"]
            .iter()
            .filter_map(|segment| path.find(segment).map(|at| &path[..at + segment.len() - 1]))
            .min_by_key(|route| route.len())
            .map(str::to_string)
    });
    let string = |key: &str| {
        body.get(key)
            .and_then(JsonValue::as_str)
            .map(str::to_string)
    };
    CallbackLogFields {
        callback_origin: parsed.map(|url| url.origin().ascii_serialization()),
        callback_path: route.map_or_else(
            || "[redacted]".to_string(),
            |route| format!("{route}/[redacted]"),
        ),
        kind: string("kind"),
        call_id: string("callId"),
        task_id: string("taskId"),
        session_id: string("sessionId"),
        child_session_id: string("childSessionId"),
        subagent_name: string("subagentName"),
        update_epoch: string("updateEpoch"),
        update_index: body.get("updateIndex").and_then(JsonValue::as_f64),
    }
}

/// Posts one callback body, failing on a non-2xx response. Failures are logged once
/// ([`send_session_callback_request`]).
pub async fn post_session_callback_request(
    http: &dyn RemoteHttp,
    url: &str,
    body: &JsonValue,
    label: &str,
) -> Result<(), String> {
    let response = send_session_callback_request(http, url, body, true)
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

/// Projects a stream event onto the task callback event it forwards, if it is one
/// (`input.requested` carries its `data`; authorization transitions carry the whole event).
pub fn task_callback_event(event: &adam_protocol::StreamEventBody) -> Option<TaskCallbackEvent> {
    use adam_protocol::StreamEventBody;
    match event {
        StreamEventBody::InputRequested(data) => Some(TaskCallbackEvent::InputRequested(
            serde_json::to_value(data).ok()?,
        )),
        StreamEventBody::AuthorizationRequired(data) => Some(TaskCallbackEvent::Authorization(
            SubagentAuthorizationEvent::AuthorizationRequired(data.clone()),
        )),
        StreamEventBody::AuthorizationCompleted(data) => Some(TaskCallbackEvent::Authorization(
            SubagentAuthorizationEvent::AuthorizationCompleted(data.clone()),
        )),
        _ => None,
    }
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
    //! Port of `subagents/callback-step.test.ts` (`describe("fireSessionCallbackStep")`).
    //!
    //! eve stubs `fetch`; adam's step posts through [`RemoteHttp`], faked here. eve's
    //! `status: "completed" | "failed"` is the presence of `error`.

    use super::*;
    use crate::http::testing::FakeRemoteHttp;
    use serde_json::json;

    const URL: &str = "https://caller.example.com/eve/v1/callback/tok123";

    fn usage() -> TokenUsage {
        TokenUsage {
            cache_read_tokens: 10,
            cache_write_tokens: 5,
            cost_usd: None,
            input_tokens: 100,
            output_tokens: 50,
        }
    }

    fn context(value: JsonValue) -> JsonObject {
        value.as_object().cloned().expect("object")
    }

    fn create_serialized_context() -> JsonObject {
        context(json!({
            "eve.sessionCallback": {
                "callId": "call-1",
                "subagentName": "research",
                "token": "tok123",
                "url": URL,
            },
            "eve.sessionId": "remote-session",
        }))
    }

    /// Asserts the one posted request: its URL, method, JSON content type and exact body.
    fn assert_posted(http: &FakeRemoteHttp, body: JsonValue) {
        let requests = http.requests();
        assert_eq!(requests.len(), 1);
        let request = &requests[0];
        assert_eq!(request.url, URL);
        assert_eq!(request.method, "POST");
        assert_eq!(
            request.headers.get("content-type").map(String::as_str),
            Some("application/json")
        );
        let posted: JsonValue =
            serde_json::from_str(request.body.as_deref().expect("body")).expect("json body");
        assert_eq!(posted, body);
    }

    /// `execution/session-callback-request.test.ts`: the logged summary keeps correlation fields
    /// and a redacted destination (no credentials, token, query, fragment or private body text).
    #[test]
    fn callback_log_fields_redact_the_destination() {
        let fields = callback_log_fields(
            "https://user:password@agent.example.com/eve/v1/eve/v1/callback/private-token?secret=query#fragment",
            &json!({
                "kind": "turn.failed",
                "callId": "call-1",
                "taskId": "task-1",
                "sessionId": "child-session",
                "subagentName": "research",
                "message": "private update",
                "output": "private result",
                "error": "private failure",
                "token": "private-body-token",
            }),
        );
        assert_eq!(
            fields,
            CallbackLogFields {
                callback_origin: Some("https://agent.example.com".into()),
                callback_path: "/eve/v1/eve/v1/callback/[redacted]".into(),
                kind: Some("turn.failed".into()),
                call_id: Some("call-1".into()),
                task_id: Some("task-1".into()),
                session_id: Some("child-session".into()),
                subagent_name: Some("research".into()),
                ..Default::default()
            }
        );
        let logged = format!("{fields:?}");
        for secret in ["private", "password", "user:", "secret=query", "fragment"] {
            assert!(!logged.contains(secret), "{secret}");
        }

        let activity = callback_log_fields(
            "https://agent.example.com/eve/v1/activity/opaque-token",
            &json!({ "kind": "session.completed", "updateIndex": 3 }),
        );
        assert_eq!(activity.callback_path, "/eve/v1/activity/[redacted]");
        assert_eq!(activity.update_index, Some(3.0));
        assert_eq!(
            callback_log_fields("https://agent.example.com/hook/opaque", &json!(null))
                .callback_path,
            "[redacted]"
        );
    }

    #[tokio::test]
    async fn send_returns_the_failed_response_and_transport_error_unchanged() {
        let http = FakeRemoteHttp::constant(404, "private response body");
        let response = send_session_callback_request(&http, URL, &json!({}), true)
            .await
            .expect("an HTTP response");
        assert_eq!(response.status, 404);

        let http =
            FakeRemoteHttp::responding(|_| Err(crate::http::HttpError::new("connect refused")));
        let error = send_session_callback_request(&http, URL, &json!({}), false)
            .await
            .expect_err("a transport error");
        assert_eq!(error.to_string(), "connect refused");
    }

    #[tokio::test]
    async fn does_nothing_when_the_session_has_no_callback_metadata() {
        let http = FakeRemoteHttp::constant(202, "");
        fire_session_callback(
            &http,
            &context(json!({ "eve.sessionId": "remote-session" })),
            Some(&json!("done")),
            None,
            None,
        )
        .await
        .expect("no-op");
        assert!(http.requests().is_empty());
    }

    #[tokio::test]
    async fn posts_the_completed_callback_from_serialized_context() {
        let http = FakeRemoteHttp::constant(202, "");
        fire_session_callback(
            &http,
            &create_serialized_context(),
            Some(&json!("done")),
            None,
            None,
        )
        .await
        .expect("posted");
        assert_posted(
            &http,
            json!({
                "callId": "call-1",
                "kind": "session.completed",
                "output": "done",
                "sessionId": "remote-session",
                "subagentName": "research",
            }),
        );
    }

    #[tokio::test]
    async fn posts_an_empty_completed_output_when_output_is_omitted() {
        let http = FakeRemoteHttp::constant(202, "");
        fire_session_callback(&http, &create_serialized_context(), None, None, None)
            .await
            .expect("posted");
        assert_posted(
            &http,
            json!({
                "callId": "call-1",
                "kind": "session.completed",
                "output": "",
                "sessionId": "remote-session",
                "subagentName": "research",
            }),
        );
    }

    #[tokio::test]
    async fn includes_usage_on_the_completed_callback_when_provided() {
        let http = FakeRemoteHttp::constant(202, "");
        fire_session_callback(
            &http,
            &create_serialized_context(),
            Some(&json!("done")),
            None,
            Some(&usage()),
        )
        .await
        .expect("posted");
        assert_posted(
            &http,
            json!({
                "callId": "call-1",
                "kind": "session.completed",
                "output": "done",
                "sessionId": "remote-session",
                "subagentName": "research",
                "usage": {
                    "cacheReadTokens": 10,
                    "cacheWriteTokens": 5,
                    "inputTokens": 100,
                    "outputTokens": 50,
                },
            }),
        );
    }

    #[tokio::test]
    async fn omits_usage_when_none_is_provided() {
        let http = FakeRemoteHttp::constant(202, "");
        fire_session_callback(
            &http,
            &create_serialized_context(),
            Some(&json!("done")),
            None,
            None,
        )
        .await
        .expect("posted");
        let body = http.last_body().expect("body");
        assert!(body.get("usage").is_none(), "{body}");
    }

    #[tokio::test]
    async fn includes_usage_on_failed_callbacks() {
        let http = FakeRemoteHttp::constant(202, "");
        fire_session_callback(
            &http,
            &create_serialized_context(),
            None,
            Some(&json!({ "message": "remote exploded", "name": "Error" })),
            Some(&usage()),
        )
        .await
        .expect("posted");
        let body = http.last_body().expect("body");
        assert_eq!(body["usage"], serde_json::to_value(usage()).unwrap());
    }

    #[tokio::test]
    async fn posts_the_failed_callback_with_the_normalized_error_message() {
        let http = FakeRemoteHttp::constant(202, "");
        fire_session_callback(
            &http,
            &create_serialized_context(),
            None,
            Some(&json!({ "message": "remote exploded", "name": "Error" })),
            None,
        )
        .await
        .expect("posted");
        assert_posted(
            &http,
            json!({
                "callId": "call-1",
                "error": { "code": "SESSION_FAILED", "message": "remote exploded" },
                "kind": "session.failed",
                "sessionId": "remote-session",
                "subagentName": "research",
            }),
        );
    }

    #[tokio::test]
    async fn rejects_invalid_serialized_callback_metadata() {
        let valid = |url: &str, token: &str| json!({ "callId": "call-1", "subagentName": "research", "token": token, "url": url });
        let cases = [
            ("null", JsonValue::Null),
            ("array", json!([])),
            (
                "missing callId",
                json!({ "subagentName": "research", "token": "tok123", "url": "https://example.com" }),
            ),
            ("empty token", valid(URL, "")),
            ("relative url", valid("/eve/v1/callback/tok123", "tok123")),
            (
                "wrong callback route",
                valid("https://caller.example.com/eve/v1/session/tok123", "tok123"),
            ),
            (
                "url token mismatch",
                valid(
                    "https://caller.example.com/eve/v1/callback/other-token",
                    "tok123",
                ),
            ),
            (
                "malformed encoded token",
                valid(
                    "https://caller.example.com/eve/v1/callback/%E0%A4%A",
                    "tok123",
                ),
            ),
            (
                "private callback host",
                valid("http://169.254.169.254/eve/v1/callback/tok123", "tok123"),
            ),
            ("extra field", {
                let mut value = valid(URL, "tok123");
                value["extra"] = json!(true);
                value
            }),
        ];
        for (name, value) in cases {
            let http = FakeRemoteHttp::constant(202, "");
            let context = context(json!({
                "eve.sessionCallback": value,
                "eve.sessionId": "remote-session",
            }));
            assert_eq!(
                fire_session_callback(&http, &context, None, Some(&json!("failed")), None).await,
                Err("Serialized session callback is invalid.".into()),
                "{name}"
            );
            assert!(http.requests().is_empty(), "{name}");
        }
    }

    #[tokio::test]
    async fn rethrows_non_2xx_responses_so_workflow_owns_retry_or_failure_handling() {
        let http = FakeRemoteHttp::constant(500, "");
        assert_eq!(
            fire_session_callback(
                &http,
                &create_serialized_context(),
                Some(&json!("done")),
                None,
                None
            )
            .await,
            Err("Session callback failed with HTTP 500.".into())
        );
    }

    #[tokio::test]
    async fn rethrows_fetch_failures_so_workflow_owns_retry_or_failure_handling() {
        let http = FakeRemoteHttp::responding(|_| Err(crate::http::HttpError::new("network down")));
        let error = fire_session_callback(
            &http,
            &create_serialized_context(),
            Some(&json!("done")),
            None,
            None,
        )
        .await
        .expect_err("the fetch failure propagates");
        assert!(error.contains("network down"), "{error}");
    }

    // adam-only coverage of `fireTaskEventCallbackStep`, kept from the earlier port.

    fn task_callback(task_id: Option<&str>) -> SessionCallback {
        SessionCallback {
            call_id: "call-1".into(),
            subagent_name: "writer".into(),
            task_id: task_id.map(str::to_string),
            token: "cb-token".into(),
            url: "https://parent.example/eve/v1/callback/cb-token".into(),
        }
    }

    #[tokio::test]
    async fn a_task_event_callback_is_a_no_op_without_a_task_id() {
        let http = FakeRemoteHttp::constant(202, "{}");
        fire_task_event_callback(
            &http,
            &task_callback(None),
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
            &task_callback(Some("task_1")),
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
