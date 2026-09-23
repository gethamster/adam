//! 1:1 ports of eve's `cli/invoke/invoke.test.ts`.
//!
//! eve stubs `globalThis.fetch` with a queue of responses; adam's client speaks real HTTP, so
//! [`serve`] answers each connection with the next queued response instead.

use std::sync::{Arc, Mutex};

use adam_protocol::message::{EVE_MESSAGE_STREAM_VERSION, EVE_STREAM_VERSION_HEADER};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use super::*;

fn remote_resume() -> Value {
    json!({
        "session": {"sessionId": "ses_1", "streamIndex": 3},
        "target": {"kind": "remote", "serverUrl": "https://example.com/"},
    })
}

fn resume() -> InvokeResume {
    serde_json::from_value(remote_resume()).expect("resume")
}

fn request() -> Value {
    json!({
        "action": {"callId": "call-1", "input": {}, "kind": "tool-call", "toolName": "bash"},
        "kind": "tool-approval",
        "display": "confirmation",
        "options": [{"id": "approve", "label": "Approve"}, {"id": "deny", "label": "Deny"}],
        "prompt": "Approve?",
        "requestId": "approval-1",
    })
}

/// eve's test events omit the per-turn stamps adam's protocol types require.
fn stamped(event: Value) -> Value {
    let mut event = event;
    let kind = event["type"].as_str().unwrap_or_default().to_string();
    if kind != "session.waiting"
        && let Some(data) = event["data"].as_object_mut()
    {
        data.entry("sequence").or_insert(json!(1));
        data.entry("turnId").or_insert(json!("turn_1"));
        if kind != "turn.failed" {
            data.entry("stepIndex").or_insert(json!(0));
        }
    }
    event
}

fn waiting() -> Value {
    json!({"type": "session.waiting", "data": {"continuationToken": "session-id", "wait": "next-user-message"}})
}

fn http(status: &str, headers: &[(&str, &str)], body: &str) -> String {
    let mut response = format!(
        "HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n",
        body.len()
    );
    for (name, value) in headers {
        response.push_str(&format!("{name}: {value}\r\n"));
    }
    response.push_str("\r\n");
    response.push_str(body);
    response
}

fn json_response(status: &str, body: &Value) -> String {
    http(
        status,
        &[("content-type", "application/json")],
        &body.to_string(),
    )
}

fn accepted() -> String {
    json_response("202 Accepted", &json!({"sessionId": "ses_1"}))
}

/// eve's `streamResponse`: newline-delimited events with the stream version header.
fn stream_response(events: &[Value]) -> String {
    let body: String = events
        .iter()
        .map(|event| format!("{}\n", stamped(event.clone())))
        .collect();
    http(
        "200 OK",
        &[
            (EVE_STREAM_VERSION_HEADER, EVE_MESSAGE_STREAM_VERSION),
            ("content-type", "application/x-ndjson"),
        ],
        &body,
    )
}

/// Answers each connection with the next queued response (eve's `mockResolvedValueOnce`
/// chain) and returns the server's origin.
async fn serve(responses: Vec<String>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let url = format!("http://{}", listener.local_addr().expect("addr"));
    let queue = Arc::new(Mutex::new(std::collections::VecDeque::from(responses)));
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let Some(response) = queue.lock().expect("lock").pop_front() else {
                return;
            };
            tokio::spawn(async move {
                let mut buf = vec![0u8; 16 * 1024];
                let _ = socket.read(&mut buf).await;
                let _ = socket.write_all(response.as_bytes()).await;
                let _ = socket.shutdown().await;
            });
        }
    });
    url
}

fn send(prompt: &str) -> InvokeOperation {
    InvokeOperation::Send {
        prompt: prompt.to_string(),
        resume: None,
    }
}

/// eve's `runStreamedInvocation`: a 202 acceptance, then the event stream.
async fn run_streamed_invocation(events: &[Value], is_local: bool) -> InvokeResult {
    let host = serve(vec![accepted(), stream_response(events)]).await;
    let headers = if is_local {
        Vec::new()
    } else {
        vec![("authorization".to_string(), "Bearer explicit".to_string())]
    };
    run_invoke(is_local, &host, headers, send("do foo"))
        .await
        .expect("invoke")
}

fn stream_index(result: &InvokeResult) -> i64 {
    result.resume().expect("resume").session.stream_index
}

/// "accepts a complete result containing durable session coordinates"
#[test]
fn accepts_a_complete_result_containing_durable_session_coordinates() {
    let result = json!({"status": "running", "resume": remote_resume()});
    assert_eq!(
        parse_invoke_resume_value(result).expect("parsed"),
        InvokeResult::Running { resume: resume() }
    );
}

/// "rejects standalone capsules, malformed results, and non-resumable results"
#[test]
fn rejects_standalone_capsules_malformed_results_and_non_resumable_results() {
    let mut malformed = remote_resume();
    malformed["session"] = json!({});
    for value in [
        remote_resume(),
        json!({"status": "running", "resume": malformed}),
        json!({"status": "failed", "message": "boom"}),
    ] {
        let error = parse_invoke_resume_value(value).expect_err("rejected");
        assert!(
            error
                .to_string()
                .contains("valid resumable adam invoke result"),
            "{error}"
        );
    }
    // Only unparseable stdin is invalid JSON; valid JSON of the wrong shape is not resumable.
    let error = parse_invoke_resume_input("{\"status\":\"failed\",\"message\":\"boom\"}")
        .expect_err("rejected");
    assert!(
        error
            .to_string()
            .contains("valid resumable adam invoke result")
    );
    let error = parse_invoke_resume_input("{not json").expect_err("rejected");
    assert!(error.to_string().contains("invalid JSON"));
}

/// "preserves an accepted session when its stream later rejects authorization"
#[tokio::test]
async fn preserves_an_accepted_session_when_its_stream_later_rejects_authorization() {
    let host = serve(vec![
        accepted(),
        json_response(
            "401 Unauthorized",
            &json!({
                "ok": false,
                "code": "unauthorized",
                "error": "Authorization is required for this route.",
            }),
        ),
    ])
    .await;
    let result = run_invoke(
        false,
        &host,
        vec![("authorization".into(), "Bearer explicit".into())],
        send("do foo"),
    )
    .await
    .expect("invoke");
    let InvokeResult::AuthenticationRequired {
        resume: Some(resume),
        ..
    } = result
    else {
        panic!("expected authentication-required with a resume, got {result:?}");
    };
    assert_eq!(resume.session.session_id, "ses_1");
}

/// "reduces a blocking input event into one resumable result"
#[tokio::test]
async fn reduces_a_blocking_input_event_into_one_resumable_result() {
    let result = run_streamed_invocation(
        &[
            json!({"type": "input.requested", "data": {"requests": [request()]}}),
            waiting(),
        ],
        true,
    )
    .await;
    assert_eq!(stream_index(&result), 2);
    let InvokeResult::InputRequired { requests, resume } = &result else {
        panic!("expected input-required, got {result:?}");
    };
    assert_eq!(resume.session.session_id, "ses_1");
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].request_id, "approval-1");
    assert_eq!(requests[0].prompt, "Approve?");
    let options: Vec<(&str, &str)> = requests[0]
        .options
        .as_deref()
        .unwrap_or_default()
        .iter()
        .map(|option| (option.id.as_str(), option.label.as_str()))
        .collect();
    assert_eq!(options, vec![("approve", "Approve"), ("deny", "Deny")]);
    let projected = serde_json::to_value(&requests[0]).expect("json");
    assert!(projected.get("action").is_none());
    assert!(projected.get("display").is_none());
}

/// "returns a ready snapshot when a recoverable turn parks the session"
#[tokio::test]
async fn returns_a_ready_snapshot_when_a_recoverable_turn_parks_the_session() {
    let result = run_streamed_invocation(
        &[
            json!({"type": "turn.failed", "data": {"code": "provider_error", "message": "Model unavailable"}}),
            waiting(),
        ],
        true,
    )
    .await;
    assert_eq!(stream_index(&result), 2);
    assert!(
        matches!(
            &result,
            InvokeResult::Ready { outcome: TurnOutcome::Failed { message }, resume }
                if message == "Model unavailable" && resume.session.session_id == "ses_1"
        ),
        "{result:?}"
    );
}

/// "parks remote authorization at its durable boundary before returning"
#[tokio::test]
async fn parks_remote_authorization_at_its_durable_boundary_before_returning() {
    let result = run_streamed_invocation(
        &[
            json!({"type": "authorization.required", "data": {"description": "Sign in", "name": "linear", "webhookUrl": "https://auth.test"}}),
            waiting(),
        ],
        false,
    )
    .await;
    assert_eq!(stream_index(&result), 2);
    let InvokeResult::AuthorizationRequired { authorizations, .. } = &result else {
        panic!("expected authorization-required, got {result:?}");
    };
    let names: Vec<&str> = authorizations.iter().map(|a| a.name.as_str()).collect();
    assert_eq!(names, vec!["linear"]);
}

/// "returns every pending remote authorization"
#[tokio::test]
async fn returns_every_pending_remote_authorization() {
    let result = run_streamed_invocation(
        &[
            json!({"type": "authorization.required", "data": {"description": "Sign in", "name": "linear", "webhookUrl": "https://linear.test"}}),
            json!({"type": "authorization.required", "data": {"description": "Sign in", "name": "github", "webhookUrl": "https://github.test"}}),
            waiting(),
        ],
        false,
    )
    .await;
    let InvokeResult::AuthorizationRequired { authorizations, .. } = &result else {
        panic!("expected authorization-required, got {result:?}");
    };
    let names: Vec<&str> = authorizations.iter().map(|a| a.name.as_str()).collect();
    assert_eq!(names, vec!["linear", "github"]);
}

/// "rejects authorization that depends on a temporary local callback server"
#[tokio::test]
async fn rejects_authorization_that_depends_on_a_temporary_local_callback_server() {
    let result = run_streamed_invocation(
        &[
            json!({"type": "authorization.required", "data": {
                "description": "Sign in",
                "name": "linear",
                "webhookUrl": "http://127.0.0.1:2000/eve/v1/connections/linear/callback/hook",
            }}),
            waiting(),
        ],
        true,
    )
    .await;
    assert_eq!(
        result,
        InvokeResult::Failed {
            message: "Local adam invoke cannot pause for connection authorization because its \
                temporary server must remain available for the callback. Run adam dev, then \
                invoke its URL with --url."
                .into(),
        }
    );
}

/// "does not preserve authorization after its completion event"
#[tokio::test]
async fn does_not_preserve_authorization_after_its_completion_event() {
    let host = serve(vec![stream_response(&[
        json!({"type": "authorization.completed", "data": {"name": "linear", "outcome": "authorized"}}),
        json!({"type": "message.completed", "data": {"finishReason": "stop", "message": "done"}}),
        waiting(),
    ])])
    .await;
    let result = run_invoke(
        false,
        &host,
        vec![("authorization".into(), "Bearer explicit".into())],
        InvokeOperation::Follow { resume: resume() },
    )
    .await
    .expect("invoke");
    assert!(
        matches!(
            &result,
            InvokeResult::Ready { outcome: TurnOutcome::Completed { message: Some(message) }, .. }
                if message == "done"
        ),
        "{result:?}"
    );
}

/// "starts an invocation from a prompt"
#[test]
fn starts_an_invocation_from_a_prompt() {
    let operation = resolve_invoke_operation(Some("do foo".into()), None).expect("operation");
    assert!(matches!(
        operation,
        InvokeOperation::Send { prompt, resume: None } if prompt == "do foo"
    ));
}

/// "forwards input response text for the harness to resolve against pending requests"
#[test]
fn forwards_input_response_text_for_the_harness_to_resolve_against_pending_requests() {
    let projected = |request_id: &str| {
        json!({
            "kind": "tool-approval",
            "options": request()["options"],
            "prompt": "Approve?",
            "requestId": request_id,
        })
    };
    let previous = parse_invoke_resume_value(json!({
        "status": "input-required",
        "requests": [projected("approval-1"), projected("approval-2")],
        "resume": remote_resume(),
    }))
    .expect("previous");
    let operation =
        resolve_invoke_operation(Some("Approve".into()), Some(previous)).expect("operation");
    assert!(matches!(
        operation,
        InvokeOperation::Send { prompt, resume: Some(resumed) }
            if prompt == "Approve" && resumed == resume()
    ));
}

/// "sends a follow-up to a ready invocation"
#[test]
fn sends_a_follow_up_to_a_ready_invocation() {
    let previous = parse_invoke_resume_value(json!({
        "status": "ready",
        "outcome": {"status": "completed", "message": "done"},
        "resume": remote_resume(),
    }))
    .expect("previous");
    let operation =
        resolve_invoke_operation(Some("follow up".into()), Some(previous)).expect("operation");
    assert!(matches!(
        operation,
        InvokeOperation::Send { prompt, resume: Some(resumed) }
            if prompt == "follow up" && resumed == resume()
    ));
}

/// "rejects follow-up prompts for terminal invocation snapshots"
#[test]
fn rejects_follow_up_prompts_for_terminal_invocation_snapshots() {
    let error = resolve_invoke_operation(
        Some("retry".into()),
        Some(InvokeResult::Failed {
            message: "terminal".into(),
        }),
    )
    .expect_err("rejected");
    assert!(
        error
            .to_string()
            .contains("terminal failed invocation cannot be resumed")
    );
}

/// "follows authorization without posting another turn"
#[test]
fn follows_authorization_without_posting_another_turn() {
    let previous = parse_invoke_resume_value(json!({
        "status": "authorization-required",
        "authorizations": [{"description": "Sign in", "name": "linear"}],
        "resume": remote_resume(),
    }))
    .expect("previous");
    let operation = resolve_invoke_operation(None, Some(previous)).expect("operation");
    assert!(matches!(
        operation,
        InvokeOperation::Follow { resume: resumed } if resumed == resume()
    ));
}
