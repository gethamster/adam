//! eve `subagents/remote-dispatch.test.ts`: trace-header replacement, the formatted create
//! request, the forwarded-principal block and `continueRemoteAgentSession`.

use super::*;
use crate::http::HttpRequest;

/// eve's `createAction()`.
fn eve_action() -> RuntimeAgentDispatchRequest {
    let mut input = JsonObject::new();
    input.insert("message".into(), json!("find the marker"));
    RuntimeAgentDispatchRequest::RemoteAgentCall {
        call_id: "call-remote".into(),
        description: "Runtime action event description.".into(),
        input,
        name: "research".into(),
        node_id: "subagents/research.ts".into(),
        remote_agent_name: "research".into(),
    }
}

/// eve's `createRemoteAgent()`; non-empty `authored` replaces its static headers.
fn eve_research_remote(
    authored: &[(&str, &str)],
    forward_principal: bool,
) -> ResolvedRuntimeRemoteAgentNode {
    let headers = if authored.is_empty() {
        BTreeMap::from([("x-static".to_string(), "yes".to_string())])
    } else {
        authored
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect()
    };
    ResolvedRuntimeRemoteAgentNode {
        name: "research".into(),
        node_id: "subagents/research.ts".into(),
        description: "Performs research.".into(),
        forward_principal,
        headers: Some(HeadersValue::Static(headers)),
        ..eve_remote("https://remote.example.com", None)
    }
}

fn trace_context(decision: Option<JsonValue>, trace_flags: u32) -> SessionTraceContext {
    SessionTraceContext {
        decision: decision.map(|decision| serde_json::from_value(decision).expect("decision")),
        forwarded_trace_policy: None,
        span_id: "2".repeat(16),
        trace_flags,
        trace_id: "1".repeat(32),
    }
}

/// `Headers.get`: case-insensitive.
fn header<'a>(request: &'a HttpRequest, name: &str) -> Option<&'a str> {
    request
        .headers
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case(name))
        .map(|(_, value)| value.as_str())
}

struct EveStart<'a> {
    auth: Option<&'a SessionAuthContext>,
    initiator_auth: Option<&'a SessionAuthContext>,
    origin_audience: Option<ChannelAudience>,
    parent: Option<&'a SubagentParentContext>,
    remote: &'a ResolvedRuntimeRemoteAgentNode,
}

async fn eve_start(
    http: &FakeRemoteHttp,
    input: EveStart<'_>,
) -> RemoteDispatchResult<RemoteAgentSessionCoordinates> {
    let session = eve_session();
    let action = eve_action();
    start_remote_agent_session(
        http,
        StartRemoteAgentSession {
            capabilities: None,
            before_dispatch: None,
            action: &action,
            auth: input.auth,
            callback_base_url: Some("https://caller.example.com"),
            origin_audience: input.origin_audience,
            activity_observer: None,
            initiator_auth: input.initiator_auth,
            operation_id: None,
            parent: input.parent,
            remote: input.remote,
            session: &session,
            task_id: None,
        },
    )
    .await
}

fn traceparent() -> String {
    format!("00-{}-{}-01", "1".repeat(32), "2".repeat(16))
}

/// eve: "preserves configured headers unless context replaces them (%s)", `true` and `false`.
#[tokio::test]
async fn preserves_configured_headers_unless_context_replaces_them() {
    for has_context in [true, false] {
        let http = FakeRemoteHttp::constant(
            202,
            json!({ "ok": true, "sessionId": "accepted-child", "status": "accepted" }).to_string(),
        );
        let tracestate = format!("eve={},vendor=opaque", "a".repeat(16));
        let remote = eve_research_remote(
            &[
                ("Traceparent", "operator-context"),
                ("Tracestate", &tracestate),
                ("baggage", "eve.conversation.id=operator-id,vendor=value"),
            ],
            false,
        );
        let parent = SubagentParentContext {
            conversation_id: Some("logical-conversation".into()),
            trace_context: Some(trace_context(None, 1)),
            ..bare_parent(None)
        };
        let coordinates = eve_start(
            &http,
            EveStart {
                auth: None,
                initiator_auth: None,
                origin_audience: None,
                parent: has_context.then_some(&parent),
                remote: &remote,
            },
        )
        .await
        .expect("started");
        assert_eq!(coordinates.session_id, "accepted-child");
        let request = http.last_request().expect("request");
        let expected_traceparent = traceparent();
        let expected_tracestate = format!("eve={},vendor=opaque", "2".repeat(16));
        let (traceparent, tracestate, baggage) = if has_context {
            (
                expected_traceparent.as_str(),
                expected_tracestate.as_str(),
                "vendor=value,eve.conversation.id=logical-conversation",
            )
        } else {
            (
                "operator-context",
                "vendor=opaque",
                "eve.conversation.id=operator-id,vendor=value",
            )
        };
        assert_eq!(header(&request, "traceparent"), Some(traceparent));
        assert_eq!(header(&request, "tracestate"), Some(tracestate));
        assert_eq!(header(&request, "baggage"), Some(baggage));
    }
}

/// eve: "posts the formatted subagent message and callback metadata".
#[tokio::test]
async fn posts_the_formatted_subagent_message_and_callback_metadata() {
    let http = accepted_202();
    let remote = eve_research_remote(
        &[("Traceparent", "00-authored"), ("x-static", "yes")],
        false,
    );
    let lineage = SessionParent {
        call_id: "call-remote".into(),
        root_session_id: "root-session".into(),
        session_id: "parent-session".into(),
        turn: SessionTurn {
            id: "parent-turn".into(),
            sequence: 0,
        },
    };
    let parent = SubagentParentContext {
        lineage: Some(lineage.clone()),
        trace_context: Some(trace_context(None, 1)),
        ..bare_parent(None)
    };
    let coordinates = eve_start(
        &http,
        EveStart {
            auth: None,
            initiator_auth: None,
            origin_audience: None,
            parent: Some(&parent),
            remote: &remote,
        },
    )
    .await
    .expect("started");
    assert_eq!(coordinates.session_id, "remote-session");
    let request = http.last_request().expect("request");
    assert_eq!(request.method, "POST");
    assert_eq!(request.url, "https://remote.example.com/eve/v1/session");
    let mut headers = request.headers.clone();
    let baggage = headers.remove("baggage").expect("baggage");
    assert_eq!(
        headers,
        BTreeMap::from([
            (
                "authorization".to_string(),
                "Bearer remote-token".to_string()
            ),
            ("content-type".to_string(), "application/json".to_string()),
            ("tracestate".to_string(), format!("eve={}", "2".repeat(16))),
            ("traceparent".to_string(), traceparent()),
            ("x-static".to_string(), "yes".to_string()),
        ])
    );
    let message = [
        "You are the subagent \"research\".",
        "Description: Performs research.",
        "",
        "The caller delegated the following task to you. Complete it and return the result directly. The caller may send follow-up messages after you answer.",
        "",
        "Caller message:",
        "find the marker",
    ]
    .join("\n");
    assert_eq!(
        http.last_body().expect("body"),
        json!({
            "callback": {
                "callId": "call-remote",
                "subagentName": "research",
                "token": "eve:parent-token",
                "url": "https://caller.example.com/eve/v1/callback/eve%3Aparent-token",
            },
            "message": message,
            "capabilities": {},
            "mode": "conversation",
        })
    );
    assert_eq!(
        adam_protocol::baggage::read_forwarded_parent_session_baggage(Some(&baggage)),
        adam_protocol::baggage::BaggageRead::Value(lineage)
    );
}

// ---- `describe("startRemoteAgentSession — forwarded principal")` ----

fn current_auth() -> SessionAuthContext {
    serde_json::from_value(json!({
        "attributes": { "user_id": "U123" },
        "authenticator": "slack-webhook",
        "issuer": "slack",
        "principalId": "slack:U123",
        "principalType": "user",
        "subject": "U123",
    }))
    .expect("auth")
}

fn initiator_auth() -> SessionAuthContext {
    serde_json::from_value(json!({
        "attributes": {},
        "authenticator": "slack-webhook",
        "issuer": "slack",
        "principalId": "slack:U999",
        "principalType": "user",
        "subject": "U999",
    }))
    .expect("auth")
}

fn traced_parent(decision: Option<JsonValue>, trace_flags: u32) -> SubagentParentContext {
    SubagentParentContext {
        trace_context: Some(trace_context(decision, trace_flags)),
        ..bare_parent(None)
    }
}

fn record(record_inputs: bool) -> Option<JsonValue> {
    Some(json!({ "action": "record", "recordInputs": record_inputs, "recordOutputs": false }))
}

fn to_json(auth: &SessionAuthContext) -> JsonValue {
    serde_json::to_value(auth).expect("json")
}

/// eve: "forwards the current and initiator principals when forwardPrincipal is set".
#[tokio::test]
async fn forwards_the_current_and_initiator_principals_when_forwardprincipal_is_set() {
    let http = accepted_202();
    let (current, initiator) = (current_auth(), initiator_auth());
    let remote = eve_research_remote(&[("baggage", "vendor=value,eve.audience=private")], true);
    let parent = traced_parent(record(true), 1);
    let coordinates = eve_start(
        &http,
        EveStart {
            auth: Some(&current),
            initiator_auth: Some(&initiator),
            origin_audience: Some(ChannelAudience::Private),
            parent: Some(&parent),
            remote: &remote,
        },
    )
    .await
    .expect("started");
    assert_eq!(coordinates.session_id, "remote-session");
    let body = http.last_body().expect("body");
    assert_eq!(
        body["forwardedPrincipal"],
        json!({ "current": to_json(&current), "initiator": to_json(&initiator) })
    );
    assert_eq!(body.get("forwardedTracePolicy"), None);
    assert_eq!(
        header(&http.last_request().expect("request"), "baggage"),
        Some("vendor=value,eve.audience=private;ceiling=i1o0")
    );
}

/// eve: "serializes the current delivery-effective decision as the next ceiling".
#[tokio::test]
async fn serializes_the_current_delivery_effective_decision_as_the_next_ceiling() {
    let http = accepted_202();
    let (current, initiator) = (current_auth(), initiator_auth());
    let remote = eve_research_remote(&[], true);
    let parent = traced_parent(record(false), 1);
    eve_start(
        &http,
        EveStart {
            auth: Some(&current),
            initiator_auth: Some(&initiator),
            origin_audience: Some(ChannelAudience::Public),
            parent: Some(&parent),
            remote: &remote,
        },
    )
    .await
    .expect("started");
    assert_eq!(
        header(&http.last_request().expect("request"), "baggage"),
        Some("eve.audience=public;ceiling=i0o0")
    );
}

/// eve: "rejects baggage overflow before dispatch (conversation addition: %s)", `false` and
/// `true`. Parity bug fixed here: adam swallowed the overflow and dispatched without the member.
#[tokio::test]
async fn rejects_baggage_overflow_before_dispatch() {
    for with_conversation in [false, true] {
        let http = accepted_202();
        let current = current_auth();
        let assertion = "eve.audience=private;ceiling=i0o0";
        let baggage = format!(
            "vendor={}",
            "a".repeat(8192 - "vendor=,".len() - assertion.len() + usize::from(!with_conversation))
        );
        let remote = eve_research_remote(&[("baggage", &baggage)], true);
        let parent = SubagentParentContext {
            conversation_id: with_conversation.then(|| "logical-conversation".to_string()),
            ..traced_parent(record(false), 1)
        };
        let error = eve_start(
            &http,
            EveStart {
                auth: Some(&current),
                initiator_auth: None,
                origin_audience: Some(ChannelAudience::Private),
                parent: Some(&parent),
                remote: &remote,
            },
        )
        .await
        .expect_err("overflow rejects");
        assert!(
            error
                .to_string()
                .contains("Cannot forward baggage: header exceeds 8192 bytes"),
            "conversation: {with_conversation}: {error}"
        );
        assert!(
            http.requests().is_empty(),
            "conversation: {with_conversation}"
        );
    }
}

/// eve: "uses unsampled trace flags as the only propagated drop signal".
#[tokio::test]
async fn uses_unsampled_trace_flags_as_the_only_propagated_drop_signal() {
    let http = accepted_202();
    let (current, initiator) = (current_auth(), initiator_auth());
    let remote = eve_research_remote(
        &[("baggage", "vendor=value,eve.audience=public;ceiling=i1o1")],
        true,
    );
    let parent = traced_parent(Some(json!({ "action": "drop" })), 0);
    eve_start(
        &http,
        EveStart {
            auth: Some(&current),
            initiator_auth: Some(&initiator),
            origin_audience: Some(ChannelAudience::Private),
            parent: Some(&parent),
            remote: &remote,
        },
    )
    .await
    .expect("started");
    let request = http.last_request().expect("request");
    assert_eq!(header(&request, "baggage"), Some("vendor=value"));
    assert!(!header(&request, "baggage").unwrap_or("").contains("drop"));
}

/// eve: "omits the initiator when the dispatching turn has none".
#[tokio::test]
async fn omits_the_initiator_when_the_dispatching_turn_has_none() {
    let http = accepted_202();
    let current = current_auth();
    let remote = eve_research_remote(&[], true);
    eve_start(
        &http,
        EveStart {
            auth: Some(&current),
            initiator_auth: None,
            origin_audience: None,
            parent: None,
            remote: &remote,
        },
    )
    .await
    .expect("started");
    assert_eq!(
        http.last_body().expect("body")["forwardedPrincipal"],
        json!({ "current": to_json(&current) })
    );
}

/// eve: "omits the field when the turn has no auth".
#[tokio::test]
async fn omits_the_field_when_the_turn_has_no_auth() {
    let http = accepted_202();
    let remote = eve_research_remote(&[], true);
    let parent = traced_parent(None, 1);
    let coordinates = eve_start(
        &http,
        EveStart {
            auth: None,
            initiator_auth: None,
            origin_audience: Some(ChannelAudience::Public),
            parent: Some(&parent),
            remote: &remote,
        },
    )
    .await
    .expect("started");
    assert_eq!(coordinates.session_id, "remote-session");
    assert_eq!(
        http.last_body().expect("body").get("forwardedPrincipal"),
        None
    );
    assert_eq!(
        header(&http.last_request().expect("request"), "baggage"),
        None
    );
}

/// eve: "does not forward when forwardPrincipal is unset even with auth in scope".
#[tokio::test]
async fn does_not_forward_when_forwardprincipal_is_unset_even_with_auth_in_scope() {
    let http = accepted_202();
    let (current, initiator) = (current_auth(), initiator_auth());
    let remote = eve_research_remote(&[("baggage", "vendor=value,eve.audience=public")], false);
    let parent = traced_parent(None, 1);
    eve_start(
        &http,
        EveStart {
            auth: Some(&current),
            initiator_auth: Some(&initiator),
            origin_audience: Some(ChannelAudience::Public),
            parent: Some(&parent),
            remote: &remote,
        },
    )
    .await
    .expect("started");
    assert_eq!(
        http.last_body().expect("body").get("forwardedPrincipal"),
        None
    );
    assert_eq!(
        header(&http.last_request().expect("request"), "baggage"),
        Some("vendor=value")
    );
}

// ---- `describe("continueRemoteAgentSession")` ----

fn eve_callback() -> RemoteAgentCallback {
    RemoteAgentCallback {
        call_id: "call-next".into(),
        subagent_name: "research".into(),
        task_id: None,
        token: "parent-inbox".into(),
        url: "https://caller.example.com/eve/v1/callback/parent-inbox".into(),
    }
}

async fn eve_continue(
    http: &FakeRemoteHttp,
    auth: Option<&SessionAuthContext>,
    forward_principal: bool,
) -> RemoteDispatchResult<()> {
    let remote = eve_research_remote(&[], forward_principal);
    let callback = eve_callback();
    continue_remote_agent_session(
        http,
        ContinueRemoteAgentSession {
            activity_observer: None,
            auth,
            callback: Some(&callback),
            message: "follow up".into(),
            output_schema: None,
            remote: &remote,
            session_id: "remote-session",
        },
    )
    .await
}

fn observer_json() -> JsonValue {
    json!({
        "sink": {
            "url": "https://caller.example.com/eve/v1/activity/abcdefghijklmnopqrstuvwxyz123456",
            "version": 1,
        },
        "workIdentity": {
            "callId": "call-next",
            "id": "work:next",
            "kind": "remote-agent",
            "name": "research",
            "rootSessionId": "root",
            "rootTurnId": "turn",
        },
    })
}

/// eve: "posts raw continuation input with callback metadata and fresh auth headers".
#[tokio::test]
async fn posts_raw_continuation_input_with_callback_metadata_and_fresh_auth_headers() {
    let http = FakeRemoteHttp::constant(200, "");
    let remote = eve_research_remote(&[], false);
    let callback = eve_callback();
    let observer: ActivityObserverConfig =
        serde_json::from_value(observer_json()).expect("observer");
    let mut output_schema = JsonObject::new();
    output_schema.insert("type".into(), json!("object"));
    continue_remote_agent_session(
        &http,
        ContinueRemoteAgentSession {
            activity_observer: Some(&observer),
            auth: None,
            callback: Some(&callback),
            message: "follow up".into(),
            output_schema: Some(output_schema),
            remote: &remote,
            session_id: "remote-session",
        },
    )
    .await
    .expect("continued");
    let request = http.last_request().expect("request");
    assert_eq!(request.method, "POST");
    assert_eq!(
        request.url,
        "https://remote.example.com/eve/v1/session/remote-session"
    );
    assert_eq!(
        request.headers,
        BTreeMap::from([
            (
                "authorization".to_string(),
                "Bearer remote-token".to_string()
            ),
            ("content-type".to_string(), "application/json".to_string()),
            ("x-static".to_string(), "yes".to_string()),
        ])
    );
    assert_eq!(
        http.last_body().expect("body"),
        json!({
            "activityObserver": observer_json(),
            "callback": {
                "callId": "call-next",
                "subagentName": "research",
                "token": "parent-inbox",
                "url": "https://caller.example.com/eve/v1/callback/parent-inbox",
            },
            "message": "follow up",
            "outputSchema": { "type": "object" },
        })
    );
}

fn continuation_auth() -> SessionAuthContext {
    serde_json::from_value(json!({
        "attributes": { "user_id": "U456" },
        "authenticator": "slack-webhook",
        "issuer": "slack",
        "principalId": "slack:U456",
        "principalType": "user",
        "subject": "U456",
    }))
    .expect("auth")
}

/// eve: "forwards only the current turn principal when continuation forwarding is enabled".
#[tokio::test]
async fn forwards_only_the_current_turn_principal_when_continuation_forwarding_is_enabled() {
    let http = FakeRemoteHttp::constant(200, "");
    let current = continuation_auth();
    eve_continue(&http, Some(&current), true)
        .await
        .expect("continued");
    assert_eq!(
        http.last_body().expect("body")["forwardedPrincipal"],
        json!({ "current": to_json(&current) })
    );
}

/// eve: "suggests receiver version skew without making a forwarded continuation permanent".
#[tokio::test]
async fn suggests_receiver_version_skew_without_making_a_forwarded_continuation_permanent() {
    let http = FakeRemoteHttp::constant(400, "");
    let current = continuation_auth();
    let error = eve_continue(&http, Some(&current), true)
        .await
        .expect_err("rejected");
    assert_eq!(
        error.to_string(),
        "Remote agent \"research\" continue-session request failed with HTTP 400. The receiver may support forwarded principals only on session creation; upgrade it before retrying."
    );
    assert!(is_retryable_remote_agent_continue_error(&error));
}

/// eve: "classifies only missing-session continue failures as permanent".
#[tokio::test]
async fn classifies_only_missing_session_continue_failures_as_permanent() {
    let http = sequence(vec![
        (503, JsonValue::Null),
        (401, JsonValue::Null),
        (410, json!({ "code": "SESSION_NOT_RESUMABLE" })),
        (404, JsonValue::Null),
    ]);
    let transient = eve_continue(&http, None, false).await.expect_err("503");
    let rejected = eve_continue(&http, None, false).await.expect_err("401");
    let not_resumable = eve_continue(&http, None, false).await.expect_err("410");
    let missing = eve_continue(&http, None, false).await.expect_err("404");

    assert!(is_retryable_remote_agent_continue_error(&transient));
    assert!(is_ambiguous_remote_agent_continue_error(&transient));
    assert!(is_retryable_remote_agent_continue_error(&rejected));
    assert!(!is_ambiguous_remote_agent_continue_error(&rejected));
    assert!(!is_retryable_remote_agent_continue_error(&not_resumable));
    assert!(!is_ambiguous_remote_agent_continue_error(&not_resumable));
    assert!(!is_retryable_remote_agent_continue_error(&missing));
    assert!(!is_ambiguous_remote_agent_continue_error(&missing));
    // eve's `new TypeError("network unavailable")`: a transport failure.
    let network = RemoteDispatchError::Http(HttpError::new("network unavailable"));
    assert!(is_retryable_remote_agent_continue_error(&network));
    assert!(is_ambiguous_remote_agent_continue_error(&network));
}
