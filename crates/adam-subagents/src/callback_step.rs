//! The session's own terminal callback (`subagents/callback-step.ts`).
//!
//! Absence is a no-op. Once callback metadata is present, delivery is part of the remote
//! delegation result path, so failures are reported instead of being swallowed: the caller runs
//! these inside a durable step, so an error hands retry policy back to the workflow engine rather
//! than falsely marking the delivery complete.

use std::time::Duration;

use adam_context::key_names::SESSION_CALLBACK_CONTEXT_KEY_NAME;
use adam_protocol::{
    JsonObject, JsonValue, SessionCallback, SubagentAuthorizationEvent, TokenUsage,
};

use crate::agent_handle_errors::SESSION_FAILED;
use crate::http::{HttpError, HttpRequest, HttpResponse, HttpResult, RemoteHttp};
use crate::parent_notification::to_error_message;

/// eve's `SESSION_CALLBACK_TIMEOUT_MS`: the deadline every callback POST gets, matching eve's
/// `AbortSignal.timeout(timeoutMs)`.
pub const SESSION_CALLBACK_TIMEOUT: Duration = Duration::from_millis(30_000);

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
    let request = HttpRequest::post(url).for_callback().with_json_body(body)?;
    let fields = || callback_log_fields(url, body);
    let timeout_ms = SESSION_CALLBACK_TIMEOUT.as_millis() as u64;
    // eve wraps every callback POST in `AbortSignal.timeout(timeoutMs)`: a request that has not
    // received a response by the deadline is a `"timeout"` failure, distinct from a `"transport"`
    // failure the transport itself raised before the deadline. Every caller of this function runs
    // inside a step (never a workflow body), so a wall-clock deadline is sound.
    #[allow(clippy::disallowed_methods)]
    let outcome = tokio::time::timeout(SESSION_CALLBACK_TIMEOUT, http.send(request)).await;
    match outcome {
        Err(_elapsed) => {
            if log_failures {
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
                    failure = "timeout",
                    timeout_ms,
                    error = "Callback request failed before receiving a response.",
                    "callback delivery failed"
                );
            }
            Err(HttpError::new(
                "Callback request timed out before receiving a response.",
            ))
        }
        Ok(Err(error)) => {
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
                    failure = if error.is_unsafe_destination() { "blocked-destination" } else { "transport" },
                    timeout_ms,
                    error = "Callback request failed before receiving a response.",
                    "callback delivery failed"
                );
            }
            Err(error)
        }
        Ok(Ok(response)) => {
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

/// Documented acknowledgement for a reply hook that is no longer awaiting its result.
pub(crate) const REMOTE_CALLBACK_NOT_PENDING: &str = "CALLBACK_NOT_PENDING";
/// Earlier peers identify the same acknowledgement with this exact response error.
pub(crate) const REMOTE_CALLBACK_NOT_PENDING_MESSAGE: &str = "Session callback not pending.";

/// Classifies only the documented HTTP response, never arbitrary transport error text.
pub(crate) fn is_callback_not_pending(response: &HttpResponse) -> bool {
    response.status == 404
        && response.json().is_some_and(|body| {
            body.get("code").and_then(JsonValue::as_str) == Some(REMOTE_CALLBACK_NOT_PENDING)
                || body.get("error").and_then(JsonValue::as_str)
                    == Some(REMOTE_CALLBACK_NOT_PENDING_MESSAGE)
        })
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
        StreamEventBody::ApprovalCandidate(data) => Some(TaskCallbackEvent::Authorization(
            SubagentAuthorizationEvent::ApprovalCandidate(data.clone()),
        )),
        StreamEventBody::ApprovalSettled(data) => Some(TaskCallbackEvent::Authorization(
            SubagentAuthorizationEvent::ApprovalSettled(data.clone()),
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
pub(crate) mod tests {
    //! Port of `subagents/callback-step.test.ts` (`describe("fireSessionCallbackStep")`) and
    //! `execution/session-callback-request.test.ts` (`describe("postSessionCallbackRequest")`).
    //!
    //! eve stubs `fetch`; adam's step posts through [`RemoteHttp`], faked here. eve's
    //! `status: "completed" | "failed"` is the presence of `error`.
    //!
    //! `execution/session-callback-request.test.ts` also covers Vercel's ambient-OIDC callback
    //! headers (`resolveSessionCallbackHeaders`), which adam has no seam for (no
    //! `@vercel/request-context`, no `process.env` ambient credential lookup at this layer) and
    //! deliberately does not port; those cases are adapted, not ported:
    //! "uses the request OIDC token for a callback to the current Vercel deployment",
    //! "falls back to the deployment OIDC environment variable",
    //! "does not attach ambient credentials for %s".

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

    struct FieldVisitor<'a>(&'a mut std::collections::BTreeMap<String, String>);

    impl tracing::field::Visit for FieldVisitor<'_> {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            self.0
                .insert(field.name().to_string(), format!("{value:?}"));
        }
        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            self.0.insert(field.name().to_string(), value.to_string());
        }
    }

    struct CaptureSubscriber {
        events: std::sync::Arc<std::sync::Mutex<Vec<std::collections::BTreeMap<String, String>>>>,
    }

    impl tracing::Subscriber for CaptureSubscriber {
        fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            let mut fields = std::collections::BTreeMap::new();
            event.record(&mut FieldVisitor(&mut fields));
            self.events.lock().unwrap().push(fields);
        }
        fn enter(&self, _span: &tracing::span::Id) {}
        fn exit(&self, _span: &tracing::span::Id) {}
    }

    /// Captures every tracing event logged while the guard is alive (eve's `vi.spyOn(console,
    /// "error")`).
    pub(crate) fn capture_logs() -> (
        tracing::subscriber::DefaultGuard,
        std::sync::Arc<std::sync::Mutex<Vec<std::collections::BTreeMap<String, String>>>>,
    ) {
        let events = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let guard = tracing::subscriber::set_default(CaptureSubscriber {
            events: std::sync::Arc::clone(&events),
        });
        (guard, events)
    }

    fn failure_log(
        events: &std::sync::Mutex<Vec<std::collections::BTreeMap<String, String>>>,
    ) -> std::collections::BTreeMap<String, String> {
        events
            .lock()
            .unwrap()
            .iter()
            .find(|fields| {
                fields.get("message").map(String::as_str) == Some("callback delivery failed")
            })
            .cloned()
            .expect("a callback delivery failed event")
    }

    /// `execution/session-callback-request.test.ts`: "logs %s HTTP failures with correlation
    /// fields and a redacted destination" (all three kinds: `session.completed`,
    /// `turn.completed`, `turn.failed`).
    #[tokio::test]
    async fn logs_http_failures_with_correlation_fields_and_a_redacted_destination() {
        for kind in ["session.completed", "turn.completed", "turn.failed"] {
            let (_guard, events) = capture_logs();
            let http = FakeRemoteHttp::constant(404, "private response body");
            let url = "https://user:password@agent.example.com/eve/v1/eve/v1/callback/private-token?secret=query#fragment";
            let body = json!({
                "kind": kind,
                "callId": "call-1",
                "taskId": "task-1",
                "sessionId": "child-session",
                "subagentName": "research",
                "message": "private update",
                "output": "private result",
                "error": "private failure",
                "token": "private-body-token",
            });

            let response = send_session_callback_request(&http, url, &body, true)
                .await
                .expect("an HTTP response");
            assert_eq!(response.status, 404);

            let logged = failure_log(&events);
            assert_eq!(
                logged.get("failure").map(String::as_str),
                Some("http"),
                "{kind}"
            );
            assert_eq!(
                logged.get("status_code").map(String::as_str),
                Some("404"),
                "{kind}"
            );
            assert_eq!(logged.get("kind").map(String::as_str), Some(kind));
            assert_eq!(
                logged.get("call_id").map(String::as_str),
                Some("call-1"),
                "{kind}"
            );
            assert_eq!(
                logged.get("task_id").map(String::as_str),
                Some("task-1"),
                "{kind}"
            );
            assert_eq!(
                logged.get("session_id").map(String::as_str),
                Some("child-session"),
                "{kind}"
            );
            assert_eq!(
                logged.get("subagent_name").map(String::as_str),
                Some("research"),
                "{kind}"
            );
            assert_eq!(
                logged.get("callback_origin").map(String::as_str),
                Some("https://agent.example.com"),
                "{kind}"
            );
            assert_eq!(
                logged.get("callback_path").map(String::as_str),
                Some("/eve/v1/eve/v1/callback/[redacted]"),
                "{kind}"
            );

            let dump = format!("{:?}", events.lock().unwrap());
            for secret in ["private", "password", "user:", "secret=query", "fragment"] {
                assert!(!dump.contains(secret), "{secret} leaked for {kind}: {dump}");
            }
        }
    }

    /// `execution/session-callback-request.test.ts`: "logs transport failures without exposing
    /// the original error and preserves retry semantics".
    #[tokio::test]
    async fn logs_transport_failures_without_exposing_the_original_error_and_preserves_retry_semantics()
     {
        let (_guard, events) = capture_logs();
        let http = FakeRemoteHttp::responding(|_| {
            Err(crate::http::HttpError::new(format!(
                "request to {URL} failed: secret-credential"
            )))
        });
        let body = json!({ "kind": "session.completed", "taskId": "task-1" });

        let error = send_session_callback_request(&http, URL, &body, true)
            .await
            .expect_err("the transport failure propagates unchanged");
        assert!(
            error.to_string().contains("secret-credential"),
            "the caller still sees the real error: {error}"
        );

        let logged = failure_log(&events);
        assert_eq!(logged.get("failure").map(String::as_str), Some("transport"));
        assert_eq!(logged.get("task_id").map(String::as_str), Some("task-1"));
        assert_eq!(
            logged.get("timeout_ms").map(String::as_str),
            Some(SESSION_CALLBACK_TIMEOUT.as_millis().to_string()).as_deref()
        );
        let dump = format!("{:?}", events.lock().unwrap());
        assert!(!dump.contains("tok123"), "{dump}");
        assert!(!dump.contains("secret-credential"), "{dump}");
    }

    /// A [`RemoteHttp`] whose `send` never resolves, for exercising the request-timeout branch
    /// deterministically under a paused clock (no wall-clock wait).
    struct PendingRemoteHttp;

    impl RemoteHttp for PendingRemoteHttp {
        fn send<'a>(
            &'a self,
            _request: HttpRequest,
        ) -> adam_definitions::BoxFuture<'a, HttpResult<HttpResponse>> {
            Box::pin(std::future::pending())
        }
    }

    /// `execution/session-callback-request.test.ts`: "logs timeout failures without exposing the
    /// original error and preserves retry semantics".
    #[tokio::test(start_paused = true)]
    async fn logs_timeout_failures_without_exposing_the_original_error_and_preserves_retry_semantics()
     {
        let (_guard, events) = capture_logs();
        let body = json!({ "kind": "session.completed", "taskId": "task-1" });

        // Nothing else is runnable, so the paused clock auto-advances straight to the deadline.
        let error = send_session_callback_request(&PendingRemoteHttp, URL, &body, true)
            .await
            .expect_err("the request times out");
        assert!(error.to_string().contains("timed out"), "{error}");

        let logged = failure_log(&events);
        assert_eq!(logged.get("failure").map(String::as_str), Some("timeout"));
        assert_eq!(logged.get("task_id").map(String::as_str), Some("task-1"));
        assert_eq!(
            logged.get("timeout_ms").map(String::as_str),
            Some(SESSION_CALLBACK_TIMEOUT.as_millis().to_string()).as_deref()
        );
        let dump = format!("{:?}", events.lock().unwrap());
        assert!(!dump.contains("tok123"), "{dump}");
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
    async fn remote_approval_decisions_reach_the_parent_callback() {
        for (event_type, outcome) in [
            ("approval.candidate", "rejected"),
            ("approval.settled", "approved"),
        ] {
            let mut data = serde_json::json!({
                "outcome": outcome, "requestId": "approval-1", "responderPrincipalId": "user-1",
                "sequence": 0, "stepIndex": 1, "turnId": "child-turn",
            });
            if event_type == "approval.candidate" {
                data["candidateId"] = json!("candidate-1");
            }
            let event: adam_protocol::StreamEventBody = serde_json::from_value(json!({
                "type": event_type, "data": data,
            }))
            .expect("approval event");
            let callback_event = task_callback_event(&event).expect("forwarded event");
            let http = FakeRemoteHttp::constant(202, "{}");
            fire_task_event_callback(
                &http,
                &task_callback(Some("task_1")),
                "child-token",
                "child-1",
                &callback_event,
            )
            .await
            .expect("callback posted");
            let body = http.last_body().expect("body");
            let effect = crate::callback_route::project_session_callback("invocation-reply", &body)
                .expect("parent accepts approval event");
            let crate::callback_route::SessionCallbackEffect::ResumeHook(
                adam_protocol::HookPayload::SubagentAuthorizationEvent(payload),
            ) = effect
            else {
                panic!("approval event payload")
            };
            assert_eq!(adam_protocol::StreamEventBody::from(payload.event), event);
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
