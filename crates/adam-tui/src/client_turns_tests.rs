//! Ports of eve's `runner.test.ts` stream-translation and session-lifecycle cases, driven
//! through [`EveStreamTranslator`] directly and through [`ClientTurnSource`] over a scripted
//! HTTP transport.

use std::collections::HashMap;

use super::*;
use adam_client::transport::{Method, ScriptedResponse, ScriptedTransport, TransportRequest};
use serde_json::json;

fn event(value: serde_json::Value) -> StreamEvent {
    serde_json::from_value(value).expect("stream event")
}

fn waiting() -> serde_json::Value {
    json!({"type": "session.waiting", "data": {"continuationToken": "session-id", "wait": "next-user-message"}})
}

fn translate(events: Vec<serde_json::Value>) -> (Vec<AgentTUIStreamEvent>, TurnState) {
    translate_with(events, false)
}

fn translate_with(
    events: Vec<serde_json::Value>,
    local_hints: bool,
) -> (Vec<AgentTUIStreamEvent>, TurnState) {
    let state: SharedTurnState = Arc::default();
    let mut translator = EveStreamTranslator::new(state.clone(), local_hints);
    let mut out = Vec::new();
    for value in events {
        out.extend(translator.push(&event(value)));
    }
    out.extend(translator.finish());
    let snapshot = state.lock().clone();
    (out, snapshot)
}

fn errors(events: &[AgentTUIStreamEvent]) -> Vec<&AgentTUIStreamEvent> {
    events
        .iter()
        .filter(|event| matches!(event, AgentTUIStreamEvent::Error { .. }))
        .collect()
}

fn completed_texts(events: &[AgentTUIStreamEvent]) -> Vec<String> {
    events
        .iter()
        .filter_map(|event| match event {
            AgentTUIStreamEvent::AssistantComplete {
                text: Some(text), ..
            } => Some(text.clone()),
            _ => None,
        })
        .collect()
}

#[test]
fn renders_one_error_block_for_a_step_turn_session_failure_cascade() {
    let details = json!({
        "errorId": "err-1",
        "message": "model call failed terminally",
        "detail": "Error: model call failed terminally\n    at turn (harness/tool-loop.ts:1:1)",
    });
    let failure = |extra: serde_json::Value| {
        let mut data = json!({
            "code": "MODEL_CALL_FAILED",
            "message": "model call failed terminally",
            "details": details,
        });
        data.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        data
    };
    let (events, state) = translate(vec![
        json!({"type": "step.failed", "data": failure(json!({"sequence": 0, "stepIndex": 0, "turnId": "t0"}))}),
        json!({"type": "turn.failed", "data": failure(json!({"sequence": 0, "turnId": "t0"}))}),
        json!({"type": "session.failed", "data": failure(json!({"sessionId": "s0"}))}),
    ]);
    assert_eq!(
        errors(&events),
        vec![&AgentTUIStreamEvent::Error {
            error_text: "MODEL_CALL_FAILED: model call failed terminally".into(),
            hint: None,
            detail: Some(
                "Error: model call failed terminally\n    at turn (harness/tool-loop.ts:1:1)"
                    .into()
            ),
        }]
    );
    assert!(state.saw_session_failure);
    assert_eq!(state.boundary_event, Some(TurnBoundaryEvent::SessionFailed));
}

#[test]
fn omits_detail_when_the_failure_carries_only_a_curated_summary() {
    let (events, _) = translate(vec![
        json!({"type": "turn.failed", "data": {
            "code": "MODEL_CALL_FAILED",
            "message": "MODEL_CALL_FAILED: bad gateway key",
            "details": {"errorId": "err-2", "message": "bad gateway key", "name": "GatewayError"},
            "sequence": 0, "turnId": "t0",
        }}),
        waiting(),
    ]);
    assert_eq!(
        errors(&events),
        vec![&AgentTUIStreamEvent::Error {
            error_text: "MODEL_CALL_FAILED: bad gateway key".into(),
            hint: None,
            detail: None,
        }]
    );
}

#[test]
fn swaps_the_gateway_hint_for_the_local_model_fix_only_on_local_targets() {
    let failed = || {
        vec![
            json!({"type": "turn.failed", "data": {
                "code": "MODEL_CALL_FAILED",
                "message": "invalid key",
                "details": {"semanticErrorId": "gateway-auth-invalid-api-key", "hint": "Harness hint."},
                "sequence": 0, "turnId": "t0",
            }}),
            waiting(),
        ]
    };
    let hint = |events: Vec<AgentTUIStreamEvent>| match errors(&events)[0] {
        AgentTUIStreamEvent::Error { hint, .. } => hint.clone(),
        _ => unreachable!(),
    };
    assert!(
        hint(translate_with(failed(), true).0)
            .unwrap()
            .starts_with("Run /model to refresh credentials")
    );
    assert_eq!(
        hint(translate_with(failed(), false).0).as_deref(),
        Some("Harness hint.")
    );
}

#[test]
fn renders_a_follow_up_turn_carried_by_the_same_steering_stream() {
    let completed = |turn: &str, sequence: u64, message: &str| {
        json!({"type": "message.completed", "data": {
            "finishReason": "stop", "message": message, "sequence": sequence, "stepIndex": 0, "turnId": turn,
        }})
    };
    let (events, _) = translate(vec![
        json!({"type": "turn.started", "data": {"sequence": 0, "turnId": "turn_0"}}),
        json!({"type": "step.started", "data": {"modelId": "m", "sequence": 0, "stepIndex": 0, "turnId": "turn_0"}}),
        completed("turn_0", 0, "First answer."),
        json!({"type": "turn.completed", "data": {"sequence": 0, "turnId": "turn_0"}}),
        json!({"type": "turn.started", "data": {"sequence": 1, "turnId": "turn_1"}}),
        json!({"type": "step.started", "data": {"modelId": "m", "sequence": 1, "stepIndex": 0, "turnId": "turn_1"}}),
        completed("turn_1", 1, "Follow-up answer."),
        json!({"type": "turn.completed", "data": {"sequence": 1, "turnId": "turn_1"}}),
        waiting(),
    ]);
    assert_eq!(
        completed_texts(&events),
        vec!["First answer.", "Follow-up answer."]
    );
    let starts: Vec<_> = events
        .iter()
        .filter(|event| matches!(event, AgentTUIStreamEvent::TurnStart { .. }))
        .collect();
    assert_eq!(
        starts,
        vec![
            &AgentTUIStreamEvent::TurnStart {
                turn_id: "turn_0".into()
            },
            &AgentTUIStreamEvent::TurnStart {
                turn_id: "turn_1".into()
            },
        ]
    );
}

#[test]
fn renders_the_post_subagent_message_emitted_under_a_reused_step_index() {
    let appended = |delta: &str| json!({"type": "message.appended", "data": {"messageDelta": delta, "sequence": 0, "stepIndex": 0, "turnId": "t0"}});
    let completed = |reason: &str, message: &str| json!({"type": "message.completed", "data": {"finishReason": reason, "message": message, "sequence": 0, "stepIndex": 0, "turnId": "t0"}});
    let started = json!({"type": "step.started", "data": {"modelId": "m", "sequence": 0, "stepIndex": 0, "turnId": "t0"}});
    let (events, _) = translate(vec![
        started.clone(),
        appended("I'll call the subagent."),
        completed("tool-calls", "I'll call the subagent."),
        json!({"type": "step.completed", "data": {"finishReason": "tool-calls", "sequence": 0, "stepIndex": 0, "turnId": "t0", "usage": {}}}),
        started,
        appended("The subagent returned TOKEN-123."),
        completed("stop", "The subagent returned TOKEN-123."),
        json!({"type": "turn.completed", "data": {"sequence": 0, "turnId": "t0"}}),
        waiting(),
    ]);
    let deltas: Vec<(String, String)> = events
        .iter()
        .filter_map(|event| match event {
            AgentTUIStreamEvent::AssistantDelta { id, delta } => Some((id.clone(), delta.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(deltas.len(), 2);
    assert_ne!(deltas[0].0, deltas[1].0);
    assert_eq!(deltas[0].1, "I'll call the subagent.");
    assert_eq!(deltas[1].1, "The subagent returned TOKEN-123.");
    let completes = events
        .iter()
        .filter(|event| matches!(event, AgentTUIStreamEvent::AssistantComplete { .. }))
        .count();
    assert_eq!(completes, 2);
}

#[test]
fn renders_post_provider_tool_text_in_the_same_step_with_deltas_or_completion_only() {
    for completion_only in [false, true] {
        let appended = |text: &str| json!({"type":"message.appended","data":{"messageDelta":text,"sequence":0,"stepIndex":0,"turnId":"turn_0"}});
        let completed = |text: &str| json!({"type":"message.completed","data":{"finishReason":"stop","message":text,"sequence":0,"stepIndex":0,"turnId":"turn_0"}});
        let mut wire = vec![
            json!({"type":"step.started","data":{"modelId":"model","sequence":0,"stepIndex":0,"turnId":"turn_0"}}),
            appended("I will search."),
            completed("I will search."),
            tool_call("provider-search"),
            tool_result("provider-search", "completed", json!({"results":[]})),
        ];
        if !completion_only {
            wire.push(appended("The search found the answer."));
        }
        wire.extend([completed("The search found the answer."), waiting()]);
        let (events, _) = translate(wire);
        let completions: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                AgentTUIStreamEvent::AssistantComplete { id, text } => Some((id, text)),
                _ => None,
            })
            .collect();
        assert_eq!(completions.len(), 2);
        assert_ne!(completions[0].0, completions[1].0);
        assert_eq!(completions[1].0, "text:turn_0:0#1");
        let deltas: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                AgentTUIStreamEvent::AssistantDelta { delta, .. } => Some(delta.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(
            deltas,
            if completion_only {
                vec!["I will search."]
            } else {
                vec!["I will search.", "The search found the answer."]
            }
        );
        if completion_only {
            assert_eq!(
                completions[1].1.as_deref(),
                Some("The search found the answer.")
            );
        }
        let result = events
            .iter()
            .position(|event| matches!(event, AgentTUIStreamEvent::ToolResult { .. }))
            .unwrap();
        let answer=events.iter().position(|event|matches!(event,AgentTUIStreamEvent::AssistantComplete{id,..}|AgentTUIStreamEvent::AssistantDelta{id,..} if id==completions[1].0)).unwrap();
        assert!(result < answer);
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, AgentTUIStreamEvent::StepStart { .. }))
                .count(),
            1
        );
    }
}

#[test]
fn ignored_or_replayed_tool_events_cannot_reopen_a_completed_text_part() {
    for ignored in ["known-call", "unknown-result", "child", "replay"] {
        let call = tool_call("known");
        let mut result = tool_result(
            "known",
            "completed",
            json!({"text":"not text-generation authority"}),
        );
        result["meta"] = json!({"id":"original-result","at":"fixture"});
        let mut wire = vec![
            json!({"type":"step.started","data":{"modelId":"model","sequence":0,"stepIndex":0,"turnId":"turn_0"}}),
            call.clone(),
            result.clone(),
            json!({"type":"message.appended","data":{"messageDelta":"The completed answer.","sequence":0,"stepIndex":0,"turnId":"turn_0"}}),
            json!({"type":"message.completed","data":{"finishReason":"stop","message":"The completed answer.","sequence":0,"stepIndex":0,"turnId":"turn_0"}}),
        ];
        match ignored {
            "known-call" => {
                let mut call = call;
                call["meta"] = json!({"id":"different-emission-same-call","at":"fixture"});
                wire.push(call);
            }
            "unknown-result" => wire.push(tool_result(
                "unannounced",
                "failed",
                json!({"type":"step.started","message":"MODEL_CALL_ATTEMPT_ABANDONED"}),
            )),
            "child" => {
                let mut call = tool_call("child");
                call["data"]["actions"][0]["parentCallId"] = json!("parent");
                let mut result = tool_result("child", "completed", json!({}));
                result["data"]["result"]["parentCallId"] = json!("parent");
                wire.extend([call, result]);
            }
            "replay" => wire.push(result),
            _ => unreachable!(),
        }
        wire.extend([
            json!({"type":"message.appended","data":{"messageDelta":"A stale delta must stay hidden.","sequence":0,"stepIndex":0,"turnId":"turn_0"}}),
            json!({"type":"message.completed","data":{"finishReason":"stop","message":"A stale completion must stay hidden.","sequence":0,"stepIndex":0,"turnId":"turn_0"}}),
            waiting(),
        ]);
        let (events, _) = translate(wire);
        let deltas: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                AgentTUIStreamEvent::AssistantDelta { delta, .. } => Some(delta.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(deltas, ["The completed answer."], "{ignored}");
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, AgentTUIStreamEvent::AssistantComplete { .. }))
                .count(),
            1,
            "{ignored}"
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, AgentTUIStreamEvent::ToolResult { .. }))
                .count(),
            1,
            "{ignored}"
        );
    }
}

#[test]
fn renders_a_re_delivered_chunk_once_even_after_the_next_step_reuses_its_key() {
    let appended = json!({"type": "message.appended", "data": {"messageDelta": "Sunny.", "sequence": 0, "stepIndex": 0, "turnId": "turn_0"}, "meta": {"at": "a", "id": "evt_1"}});
    let (events, _) = translate(vec![
        json!({"type": "step.started", "data": {"modelId": "m", "sequence": 0, "stepIndex": 0, "turnId": "turn_0"}}),
        appended.clone(),
        json!({"type": "message.completed", "data": {"finishReason": "stop", "message": "Sunny.", "sequence": 0, "stepIndex": 0, "turnId": "turn_0"}}),
        json!({"type": "step.started", "data": {"modelId": "m", "sequence": 1, "stepIndex": 0, "turnId": "turn_0"}}),
        appended,
        waiting(),
    ]);
    let deltas: Vec<_> = events
        .iter()
        .filter(|event| matches!(event, AgentTUIStreamEvent::AssistantDelta { .. }))
        .collect();
    assert_eq!(
        deltas,
        vec![&AgentTUIStreamEvent::AssistantDelta {
            id: "text:turn_0:0".into(),
            delta: "Sunny.".into()
        }]
    );
}

fn tool_call(call_id: &str) -> serde_json::Value {
    json!({"type": "actions.requested", "data": {
        "actions": [{"callId": call_id, "input": {"city": "New York"}, "kind": "tool-call", "toolName": "get_weather"}],
        "sequence": 0, "stepIndex": 0, "turnId": "turn_0",
    }})
}

fn tool_result(call_id: &str, status: &str, output: serde_json::Value) -> serde_json::Value {
    json!({"type": "action.result", "data": {
        "result": {"callId": call_id, "kind": "tool-result", "output": output, "toolName": "get_weather"},
        "sequence": 0, "status": status, "stepIndex": 0, "turnId": "turn_0",
    }})
}

#[test]
fn deduplicates_repeated_call_ids_and_replaces_retried_text_with_the_completed_text() {
    let appended = |delta: &str| json!({"type": "message.appended", "data": {"messageDelta": delta, "sequence": 0, "stepIndex": 1, "turnId": "turn_0"}});
    let (events, _) = translate(vec![
        tool_call("call-original"),
        tool_call("call-original"),
        tool_result("call-original", "completed", json!("Sunny in New York")),
        tool_call("call-replay"),
        tool_result("call-replay", "completed", json!("Sunny in New York")),
        appended("Using"),
        appended(" the first"),
        appended(" the retry"),
        appended(" collision"),
        json!({"type": "message.completed", "data": {"finishReason": "stop", "message": "Using the first answer.", "sequence": 0, "stepIndex": 1, "turnId": "turn_0"}}),
        json!({"type": "turn.completed", "data": {"sequence": 0, "turnId": "turn_0"}}),
        tool_call("call-post-turn"),
        waiting(),
    ]);
    let calls: Vec<&str> = events
        .iter()
        .filter_map(|event| match event {
            AgentTUIStreamEvent::ToolCall { tool_call_id, .. } => Some(tool_call_id.as_str()),
            _ => None,
        })
        .collect();
    let results: Vec<&str> = events
        .iter()
        .filter_map(|event| match event {
            AgentTUIStreamEvent::ToolResult { tool_call_id, .. } => Some(tool_call_id.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(calls, vec!["call-original", "call-replay"]);
    assert_eq!(results, vec!["call-original", "call-replay"]);
    let streamed: String = events
        .iter()
        .filter_map(|event| match event {
            AgentTUIStreamEvent::AssistantDelta { delta, .. } => Some(delta.as_str()),
            _ => None,
        })
        .collect();
    assert!(streamed.contains("the retry collision"));
    let completes: Vec<_> = events
        .iter()
        .filter(|event| matches!(event, AgentTUIStreamEvent::AssistantComplete { .. }))
        .collect();
    assert_eq!(
        completes,
        vec![&AgentTUIStreamEvent::AssistantComplete {
            id: "text:turn_0:1".into(),
            text: Some("Using the first answer.".into()),
        }]
    );
    let finishes = events
        .iter()
        .filter(|event| matches!(event, AgentTUIStreamEvent::Finish { .. }))
        .count();
    assert_eq!(finishes, 1);
}

#[test]
fn renders_every_call_in_a_100_way_fan_out_with_identical_input() {
    let mut wire: Vec<_> = (1..=100)
        .map(|index| tool_call(&format!("bash-{index}")))
        .collect();
    wire.push(waiting());
    let (events, _) = translate(wire);
    let calls = events
        .iter()
        .filter(|event| matches!(event, AgentTUIStreamEvent::ToolCall { .. }))
        .count();
    assert_eq!(calls, 100);
}

#[test]
fn renders_a_known_tool_result_that_arrives_after_turn_completed() {
    let output = json!({"exitCode": 0, "stderr": "", "stdout": "/workspace/weather-codes.md\n"});
    let (events, _) = translate(vec![
        tool_call("call-late"),
        json!({"type": "turn.completed", "data": {"sequence": 0, "turnId": "turn_0"}}),
        tool_result("call-late", "completed", output.clone()),
        waiting(),
    ]);
    assert!(events.contains(&AgentTUIStreamEvent::ToolResult {
        tool_call_id: "call-late".into(),
        output,
    }));
}

#[test]
fn preserves_a_rejected_action_result_instead_of_rendering_it_as_success() {
    let mut rejected = tool_result("call-rejected", "rejected", serde_json::Value::Null);
    rejected["data"]["error"] = json!({"code": "USER_REJECTED", "message": "Denied by user."});
    let (events, _) = translate(vec![tool_call("call-rejected"), rejected, waiting()]);
    assert!(
        !events
            .iter()
            .any(|event| matches!(event, AgentTUIStreamEvent::ToolResult { .. }))
    );
    assert!(events.contains(&AgentTUIStreamEvent::ToolRejected {
        tool_call_id: "call-rejected".into(),
        reason: "Denied by user.".into(),
    }));
}

fn approval_request(request_id: &str) -> serde_json::Value {
    json!({"type": "input.requested", "data": {
        "requests": [{
            "action": {"callId": "call-1", "input": {"command": "rm -rf build"}, "kind": "tool-call", "toolName": "bash"},
            "kind": "tool-approval",
            "prompt": "Approve bash?",
            "requestId": request_id,
        }],
        "sequence": 0, "stepIndex": 0, "turnId": "turn_0",
    }})
}

#[test]
fn records_parked_approvals_and_questions_as_turn_state() {
    let question = json!({"type": "input.requested", "data": {
        "requests": [{
            "action": {"callId": "call-2", "input": {}, "kind": "tool-call", "toolName": "ask_question"},
            "kind": "question",
            "prompt": "Which city?",
            "requestId": "req-q",
            "options": [{"id": "nyc", "label": "New York", "style": "primary"}],
            "allowFreeform": true,
        }],
        "sequence": 0, "stepIndex": 0, "turnId": "turn_0",
    }});
    let (events, state) = translate(vec![
        approval_request("req-a"),
        approval_request("req-a"),
        question,
        waiting(),
    ]);
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event, AgentTUIStreamEvent::ToolApprovalRequest { .. }))
            .count(),
        1
    );
    assert_eq!(state.pending.approvals.len(), 1);
    assert_eq!(state.pending.approvals[0].approval_id, "req-a");
    assert_eq!(state.pending.approvals[0].tool_name, "bash");
    assert_eq!(
        state.pending.questions,
        vec![AgentTUIInputQuestion {
            request_id: "req-q".into(),
            prompt: "Which city?".into(),
            display: AgentTUIInputDisplay::Select,
            options: vec![AgentTUIInputOption {
                id: "nyc".into(),
                label: "New York".into(),
                description: None,
                style: AgentTUIInputOptionStyle::Primary,
            }],
            allow_freeform: true,
        }]
    );
    assert_eq!(
        state.boundary_event,
        Some(TurnBoundaryEvent::SessionWaiting)
    );
}

// ---- ClientTurnSource over a scripted server ----------------------------------------------

type Recorded = (Method, String, Option<serde_json::Value>);

/// A scripted eve server: `POST /eve/v1/session` hands out ids from `ids`; each session's
/// `/stream?startIndex=N` returns `streams[(id, N)]`.
struct FakeServer {
    ids: Mutex<Vec<String>>,
    streams: HashMap<(String, i64), Vec<serde_json::Value>>,
    requests: Mutex<Vec<Recorded>>,
    stranded: Mutex<HashSet<String>>,
    reject_reset: Mutex<bool>,
}

impl FakeServer {
    fn respond(&self, request: &TransportRequest) -> ScriptedResponse {
        let body = request
            .body
            .as_ref()
            .and_then(|body| serde_json::from_slice(body).ok());
        self.requests
            .lock()
            .push((request.method, request.url.clone(), body));
        let path = request.url.split('?').next().unwrap_or_default();
        let rest = path
            .split("/eve/v1/session")
            .nth(1)
            .unwrap_or_default()
            .trim_start_matches('/');
        let segments: Vec<&str> = rest.split('/').filter(|s| !s.is_empty()).collect();
        if let Some(id) = segments.first()
            && (segments.as_slice() != [*id, "reset"] || *self.reject_reset.lock())
            && self.stranded.lock().contains(*id)
        {
            return ScriptedResponse::json(
                409,
                json!({
                    "code": "session_stranded", "error": "old deployment unavailable",
                    "eveVersion": "old-release\u{1b}[31m",
                }),
            );
        }
        match segments.as_slice() {
            [] => {
                let mut ids = self.ids.lock();
                if ids.is_empty() {
                    return ScriptedResponse::text(500, "no session ids left");
                }
                let id = ids.remove(0);
                ScriptedResponse::json(
                    202,
                    json!({"sessionId": id, "deliveryId": format!("{id}-d0")}),
                )
            }
            [id] => ScriptedResponse::json(
                202,
                json!({"sessionId": id, "deliveryId": format!("{id}-d")}),
            ),
            [id, "stream"] => {
                let start: i64 = request
                    .url
                    .split("startIndex=")
                    .nth(1)
                    .and_then(|rest| rest.split('&').next())
                    .and_then(|value| value.parse().ok())
                    .unwrap_or(0);
                let lines: Vec<String> = self
                    .streams
                    .get(&((*id).to_string(), start))
                    .cloned()
                    .unwrap_or_default()
                    .into_iter()
                    .enumerate()
                    .map(|(index, mut value)| {
                        // Stamp every event as belonging to whichever delivery this session
                        // accepted (the response stream gates on its own delivery id).
                        if value.get("meta").is_none() {
                            value["meta"] = json!({
                                "at": "t",
                                "id": format!("{id}-{start}-{index}"),
                                "deliveryIds": [format!("{id}-d0"), format!("{id}-d")],
                            });
                        }
                        value.to_string()
                    })
                    .collect();
                ScriptedResponse::ndjson(
                    200,
                    vec![
                        ("x-eve-stream-version".into(), "25".into()),
                        (
                            "x-eve-stream-tail-index".into(),
                            (start + lines.len() as i64 - 1).to_string(),
                        ),
                    ],
                    lines.iter().map(String::as_str).collect(),
                )
            }
            [id, "reset"] => ScriptedResponse::json(
                200,
                json!({"ok": true, "status": "reset", "previousSessionId": id}),
            ),
            [id, "cancel"] => ScriptedResponse::json(
                200,
                json!({"ok": true, "status": "accepted", "sessionId": id}),
            ),
            _ => ScriptedResponse::text(404, "not found"),
        }
    }

    fn posts(&self) -> Vec<(String, Option<serde_json::Value>)> {
        self.requests
            .lock()
            .iter()
            .filter(|(method, _, _)| matches!(method, Method::Post))
            .map(|(_, url, body)| {
                (
                    url.trim_start_matches("https://agent.example.com")
                        .to_string(),
                    body.clone(),
                )
            })
            .collect()
    }
}

fn source(server: Arc<FakeServer>) -> ClientTurnSource {
    let transport = ScriptedTransport::with_handler(move |request| server.respond(request));
    let client = Client::with_transport(
        ClientOptions::new("https://agent.example.com"),
        Arc::new(transport),
        Arc::new(adam_client::clock::TokioSleeper),
    );
    ClientTurnSource::new(client, Arc::new(crate::env::ManualSleeper), true)
}

fn reply_turn(turn: &str, text: &str) -> Vec<serde_json::Value> {
    vec![
        json!({"type": "turn.started", "data": {"sequence": 0, "turnId": turn}}),
        json!({"type": "message.completed", "data": {"finishReason": "stop", "message": text, "sequence": 1, "stepIndex": 0, "turnId": turn}}),
        json!({"type": "turn.completed", "data": {"sequence": 2, "turnId": turn}}),
        waiting(),
    ]
}

type ScriptedStream = ((&'static str, i64), Vec<serde_json::Value>);

fn server(ids: &[&str], streams: Vec<ScriptedStream>) -> Arc<FakeServer> {
    Arc::new(FakeServer {
        ids: Mutex::new(ids.iter().map(|id| (*id).to_string()).collect()),
        streams: streams
            .into_iter()
            .map(|((id, start), events)| ((id.to_string(), start), events))
            .collect(),
        requests: Mutex::new(Vec::new()),
        stranded: Mutex::default(),
        reject_reset: Mutex::default(),
    })
}

// A test's own deadline, so a stream that never reaches its boundary fails instead of hanging.
#[allow(clippy::disallowed_methods)]
async fn bounded(result: AgentTUIStreamResult) -> Vec<AgentTUIStreamEvent> {
    tokio::time::timeout(Duration::from_secs(20), result.events.collect())
        .await
        .expect("the turn reaches its boundary")
}

async fn stream(source: &ClientTurnSource, prompt: &str) -> Vec<AgentTUIStreamEvent> {
    bounded(source.stream_turn(prompt).expect("streams")).await
}

#[tokio::test]
async fn creates_the_session_then_queues_later_prompts_on_it() {
    let server = server(
        &["sess_1"],
        vec![
            (("sess_1", 0), reply_turn("turn_0", "Hello there.")),
            (("sess_1", 4), reply_turn("turn_1", "Again.")),
        ],
    );
    let source = source(server.clone());
    assert_eq!(source.session_id(), None);

    let first = stream(&source, "hi").await;
    assert_eq!(completed_texts(&first), vec!["Hello there."]);
    assert_eq!(source.session_id().as_deref(), Some("sess_1"));
    assert!(source.pending_input().is_empty());

    let second = stream(&source, "again").await;
    assert_eq!(completed_texts(&second), vec!["Again."]);
    let posts = server.posts();
    assert_eq!(posts[0].0, "/eve/v1/session");
    assert_eq!(posts[0].1.as_ref().unwrap()["message"], json!("hi"));
    assert_eq!(posts[1].0, "/eve/v1/session/sess_1");
    assert_eq!(posts[1].1.as_ref().unwrap()["turnPolicy"], json!("queue"));
}

#[tokio::test]
async fn starts_a_fresh_session_after_session_failed() {
    let failed = vec![
        json!({"type": "turn.started", "data": {"sequence": 0, "turnId": "turn_0"}}),
        json!({"type": "session.failed", "data": {"code": "BOOM", "message": "dead", "sessionId": "sess_1"}}),
    ];
    let server = server(
        &["sess_1", "sess_2"],
        vec![
            (("sess_1", 0), failed),
            (("sess_2", 0), reply_turn("turn_0", "Fresh.")),
        ],
    );
    let source = source(server.clone());
    let first = stream(&source, "hi").await;
    assert_eq!(errors(&first).len(), 1);
    // The runner recovers between turns (eve's `#recoverFailedSession`), by identity.
    assert!(source.recover_failed_session());
    assert!(!source.recover_failed_session());
    let second = stream(&source, "hello again").await;
    assert_eq!(completed_texts(&second), vec!["Fresh."]);
    assert_eq!(source.session_id().as_deref(), Some("sess_2"));
    let creates = server
        .posts()
        .into_iter()
        .filter(|(url, _)| url == "/eve/v1/session")
        .count();
    assert_eq!(creates, 2);
}

#[tokio::test]
async fn answers_a_parked_approval_and_streams_the_resumed_turn() {
    let parked = vec![
        json!({"type": "turn.started", "data": {"sequence": 0, "turnId": "turn_0"}}),
        approval_request("req-a"),
        waiting(),
    ];
    let resumed = vec![
        {
            let mut result = tool_result("call-1", "completed", json!("removed"));
            result["data"]["result"]["toolName"] = json!("bash");
            result
        },
        json!({"type": "message.completed", "data": {"finishReason": "stop", "message": "Done.", "sequence": 3, "stepIndex": 1, "turnId": "turn_0"}}),
        waiting(),
    ];
    let server = server(
        &["sess_1"],
        // Current client stops at the actual input pause before consuming session.waiting.
        vec![(("sess_1", 0), parked), (("sess_1", 2), resumed)],
    );
    let source = source(server.clone());
    let first = stream(&source, "clean up").await;
    assert!(first.contains(&AgentTUIStreamEvent::ToolApprovalRequest {
        approval_id: "req-a".into(),
        tool_call_id: "call-1".into(),
    }));
    assert_eq!(source.pending_input().approvals.len(), 1);

    let resumed = bounded(
        source
            .stream_respond(vec![AgentTUIInputResponse {
                request_id: "req-a".into(),
                option_id: Some("approve".into()),
                text: None,
            }])
            .expect("streams"),
    )
    .await;
    assert_eq!(completed_texts(&resumed), vec!["Done."]);
    assert!(source.pending_input().is_empty());
    let posts = server.posts();
    assert_eq!(posts[1].0, "/eve/v1/session/sess_1");
    assert_eq!(
        posts[1].1.as_ref().unwrap()["inputResponses"],
        json!([{"optionId": "approve", "requestId": "req-a"}])
    );
}

#[tokio::test]
async fn surfaces_a_dispatch_failure_inline() {
    // No session ids scripted: the create route answers 500.
    let server = server(&[], Vec::new());
    let source = source(server);
    let events = stream(&source, "hi").await;
    assert_eq!(errors(&events).len(), 1);
    assert!(matches!(
        events.last(),
        Some(AgentTUIStreamEvent::Finish { .. })
    ));
    assert_eq!(source.session_id(), None);
}

#[tokio::test]
async fn reset_retires_the_session_and_the_next_prompt_creates_a_new_one() {
    let server = server(
        &["sess_1", "sess_2"],
        vec![
            (("sess_1", 0), reply_turn("turn_0", "One.")),
            (("sess_2", 0), reply_turn("turn_0", "Two.")),
        ],
    );
    let source = source(server.clone());
    stream(&source, "hi").await;
    source.reset().await.expect("reset");
    assert_eq!(source.session_id(), None);
    let second = stream(&source, "hi").await;
    assert_eq!(completed_texts(&second), vec!["Two."]);
    let urls: Vec<String> = server.posts().into_iter().map(|(url, _)| url).collect();
    assert_eq!(
        urls,
        vec![
            "/eve/v1/session",
            "/eve/v1/session/sess_1/reset",
            "/eve/v1/session"
        ]
    );
}

#[tokio::test]
async fn does_not_call_the_cancel_api_before_a_session_has_started() {
    let server = server(&[], Vec::new());
    let source = source(server.clone());
    source.cancel();
    tokio::task::yield_now().await;
    assert!(server.posts().is_empty());
}

fn cancellation_posts(server: &FakeServer) -> Vec<serde_json::Value> {
    server
        .posts()
        .into_iter()
        .filter(|(url, _)| url.ends_with("/cancel"))
        .map(|(_, body)| body.expect("cancel body"))
        .collect()
}

#[tokio::test]
async fn early_cancellation_waits_for_this_submissions_turn_identity() {
    let server = server(&[], vec![(("sess_1", 0), reply_turn("turn-owned", "done"))]);
    let source = source(server.clone());
    source.resume("sess_1").unwrap();
    let mut result = source.stream_turn("work").unwrap();
    source.cancel();
    assert!(cancellation_posts(&server).is_empty());
    assert!(matches!(
        result.events.next().await,
        Some(AgentTUIStreamEvent::TurnStart { .. })
    ));
    tokio::task::yield_now().await;
    assert_eq!(cancellation_posts(&server)[0]["turnId"], "turn-owned");
    result.events.collect::<Vec<_>>().await;
}

#[tokio::test]
async fn cancellation_settled_before_identity_does_not_reach_the_next_turn() {
    let server = server(
        &[],
        vec![
            (("sess_1", 0), vec![waiting()]),
            (("sess_1", 1), reply_turn("turn-next", "next")),
        ],
    );
    let source = source(server.clone());
    source.resume("sess_1").unwrap();
    let result = source.stream_turn("work").unwrap();
    result.cancel.as_ref().unwrap()();
    result.events.collect::<Vec<_>>().await;
    let next = source.stream_turn("next").unwrap();
    let next_events = next.events.collect::<Vec<_>>().await;
    assert!(next_events.iter().any(|event| matches!(event,
        AgentTUIStreamEvent::TurnStart { turn_id } if turn_id == "turn-next"
    )));
    tokio::task::yield_now().await;
    assert!(cancellation_posts(&server).is_empty());
}

#[tokio::test]
async fn cancellation_before_identity_keeps_the_first_turn_if_a_later_one_is_observed() {
    let server = server(
        &[],
        vec![(
            ("sess_1", 0),
            vec![
                json!({"type":"turn.started","data":{"sequence":0,"turnId":"turn-owned"}}),
                json!({"type":"turn.started","data":{"sequence":1,"turnId":"turn-later"}}),
                waiting(),
            ],
        )],
    );
    let source = source(server.clone());
    source.resume("sess_1").unwrap();
    let mut result = source.stream_turn("work").unwrap();
    result.cancel.as_ref().unwrap()();
    result.events.next().await.unwrap();
    result.events.next().await.unwrap();
    assert_eq!(source.turn_state().turn_id.as_deref(), Some("turn-later"));
    tokio::task::yield_now().await;
    assert_eq!(cancellation_posts(&server)[0]["turnId"], "turn-owned");
    result.events.collect::<Vec<_>>().await;
}

#[tokio::test]
async fn aborting_observation_releases_a_pending_identity_wait_without_cancel() {
    let server = server(&[], vec![(("sess_1", 0), reply_turn("turn-next", "done"))]);
    let source = source(server.clone());
    source.resume("sess_1").unwrap();
    let result = source.stream_turn("work").unwrap();
    result.cancel.as_ref().unwrap()();
    let old_turn = source.state.lock().turn.clone();
    assert!(old_turn.lock().cancel_in_flight);
    result.abort.as_ref().unwrap()();
    tokio::task::yield_now().await;
    assert!(!old_turn.lock().cancel_in_flight);
    assert!(cancellation_posts(&server).is_empty());
}

#[tokio::test]
async fn dropping_an_unpolled_observation_releases_its_identity_wait() {
    let server = server(&[], Vec::new());
    let source = source(server.clone());
    source.resume("sess_1").unwrap();
    let result = source.stream_turn("work").unwrap();
    result.cancel.as_ref().unwrap()();
    let old_turn = source.state.lock().turn.clone();
    drop(result.events);
    tokio::task::yield_now().await;
    assert!(!old_turn.lock().cancel_in_flight);
    assert!(server.posts().is_empty());
}

#[tokio::test(start_paused = true)]
async fn cancellation_retries_keep_the_original_explicit_turn() {
    let server = server(&[], Vec::new());
    let recording = server.clone();
    let transport = ScriptedTransport::with_handler(move |request| {
        let is_cancel = request.url.ends_with("/cancel");
        let response = recording.respond(request);
        if is_cancel {
            ScriptedResponse::json(200, json!({"ok":true,"status":"no_active_turn"}))
        } else {
            response
        }
    });
    let client = Client::with_transport(
        ClientOptions::new("https://agent.example.com"),
        Arc::new(transport),
        Arc::new(adam_client::clock::TokioSleeper),
    );
    let session = client.sessions.attach("sess_1", None).unwrap();
    let state = Arc::new(Mutex::new(TurnState {
        turn_id: Some("turn-owned".into()),
        ..Default::default()
    }));
    let signal = CancelSignal::new();
    spawn_cancellation(
        state.clone(),
        Arc::new(Mutex::new(Some(session))),
        Arc::new(crate::env::TokioSleeper),
        Arc::new(Notify::new()),
        signal.clone(),
        Arc::default(),
        (Arc::default(), Arc::default()),
    );
    assert_eq!(cancellation_posts(&server).len(), 1);
    state.lock().turn_id = Some("turn-later".into());
    tokio::time::advance(TURN_CANCEL_RETRY_DELAY).await;
    tokio::task::yield_now().await;
    let posts = cancellation_posts(&server);
    assert!(posts.len() >= 2);
    assert!(posts.iter().all(|body| body["turnId"] == "turn-owned"));
    signal.cancel();
    tokio::task::yield_now().await;
    assert!(!state.lock().cancel_in_flight);
}

#[tokio::test]
async fn resume_attaches_to_an_existing_session() {
    let server = server(
        &[],
        vec![(("sess_9", 0), reply_turn("turn_5", "Welcome back."))],
    );
    let source = source(server.clone());
    source.resume("sess_9").expect("resume");
    let events = stream(&source, "continue").await;
    assert_eq!(completed_texts(&events), vec!["Welcome back."]);
    assert_eq!(server.posts()[0].0, "/eve/v1/session/sess_9");
}

/// `resolveLocalDevelopmentClientOptions({ interactiveClient: true })`: only a local target's
/// client claims the interactive terminal, and a caller-supplied copy cannot change its value.
#[test]
fn a_local_dev_client_claims_the_interactive_terminal_and_a_remote_one_does_not() {
    let hint = "x-eve-dev-interactive-client";
    let local = development_client_headers(vec![(hint.to_string(), "0".to_string())], true);
    assert_eq!(
        local
            .iter()
            .filter(|(name, _)| name == hint)
            .map(|(_, value)| value.as_str())
            .collect::<Vec<_>>(),
        ["1"]
    );
    assert!(local.iter().any(|(name, _)| name == "user-agent"));
    let remote = development_client_headers(Vec::new(), false);
    assert!(!remote.iter().any(|(name, _)| name == hint));
}

fn header<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(candidate, _)| candidate.eq_ignore_ascii_case(name))
        .map(|(_, value)| value.as_str())
}

/// `passes explicit headers to %s TUI client requests` (remote): the caller's `authorization`
/// and `x-tenant` pass through unchanged, and `adam-tui/<version>` is appended to (not dropped
/// from) the caller's `User-Agent`.
#[test]
fn passes_explicit_headers_to_remote_tui_client_requests() {
    let headers = development_client_headers(
        vec![
            (
                "authorization".to_string(),
                "Basic dGVzdDpzZWNyZXQ=".to_string(),
            ),
            ("User-Agent".to_string(), "caller/1.0".to_string()),
            ("x-tenant".to_string(), "acme".to_string()),
        ],
        false,
    );
    assert_eq!(
        header(&headers, "authorization"),
        Some("Basic dGVzdDpzZWNyZXQ=")
    );
    assert_eq!(header(&headers, "x-tenant"), Some("acme"));
    let user_agent = header(&headers, "user-agent").expect("user-agent header");
    assert!(
        user_agent.starts_with("caller/1.0 adam-tui/"),
        "unexpected user-agent: {user_agent}"
    );
    let hint = adam_protocol::dev_client_address::LOCAL_DEV_INTERACTIVE_CLIENT_HEADER;
    assert!(
        !headers
            .iter()
            .any(|(name, _)| name.eq_ignore_ascii_case(hint))
    );
}

/// `passes explicit headers to %s TUI client requests` (local): same header contract as the
/// remote case, plus the interactive-client hint a local target always gets.
#[test]
fn passes_explicit_headers_to_local_tui_client_requests() {
    let headers = development_client_headers(
        vec![
            (
                "authorization".to_string(),
                "Basic dGVzdDpzZWNyZXQ=".to_string(),
            ),
            ("User-Agent".to_string(), "caller/1.0".to_string()),
            ("x-tenant".to_string(), "acme".to_string()),
        ],
        true,
    );
    assert_eq!(
        header(&headers, "authorization"),
        Some("Basic dGVzdDpzZWNyZXQ=")
    );
    assert_eq!(header(&headers, "x-tenant"), Some("acme"));
    let user_agent = header(&headers, "user-agent").expect("user-agent header");
    assert!(
        user_agent.starts_with("caller/1.0 adam-tui/"),
        "unexpected user-agent: {user_agent}"
    );
    let hint = adam_protocol::dev_client_address::LOCAL_DEV_INTERACTIVE_CLIENT_HEADER;
    assert_eq!(header(&headers, hint), Some("1"));
}

/// `creates a fresh client and defers session creation until the first prompt`: each
/// `ClientTurnSource::for_server` call (what `run_tui` makes per invocation) is an independent
/// client with no session until a turn is dispatched.
#[test]
fn each_for_server_call_builds_an_independent_client_with_no_session() {
    let server = server(&[], Vec::new());
    let first = source(server.clone());
    let second = source(server);
    assert_eq!(first.session_id(), None);
    assert_eq!(second.session_id(), None);
    assert!(!Arc::ptr_eq(&first.sessions, &second.sessions));
}

#[test]
fn child_observations_do_not_replace_or_settle_real_tool_blocks_with_colliding_ids() {
    let events = [
        json!({"type":"actions.requested","data":{"actions":[{"kind":"tool-call","callId":"parent:1","parentCallId":"parent","input":{},"toolName":"child-tool"}],"sequence":0,"stepIndex":0,"turnId":"turn"}}),
        json!({"type":"actions.requested","data":{"actions":[{"kind":"tool-call","callId":"parent:1","input":{},"toolName":"actual-tool"}],"sequence":0,"stepIndex":0,"turnId":"turn"}}),
        json!({"type":"action.result","data":{"result":{"kind":"tool-result","callId":"parent:1","parentCallId":"parent","output":"child-value","toolName":"child-tool"},"status":"completed","sequence":0,"stepIndex":0,"turnId":"turn"}}),
        json!({"type":"action.result","data":{"result":{"kind":"tool-result","callId":"parent:1","output":"actual-value","toolName":"actual-tool"},"status":"completed","sequence":0,"stepIndex":0,"turnId":"turn"}}),
    ];
    let (events, _) = translate(events.into());
    let calls: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            AgentTUIStreamEvent::ToolCall { tool_name, .. } => Some(tool_name.as_str()),
            _ => None,
        })
        .collect();
    let results: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            AgentTUIStreamEvent::ToolResult { output, .. } => Some(output),
            _ => None,
        })
        .collect();
    assert_eq!(calls, vec!["actual-tool"]);
    assert_eq!(results, vec![&json!("actual-value")]);
}

#[tokio::test]
async fn pending_controls_stay_with_their_session_across_resume_reset_and_stale_idle() {
    let parked = |id: &str| vec![approval_request(id), waiting()];
    let server = server(
        &["sess_1", "sess_3"],
        vec![
            (("sess_1", 0), parked("first-request")),
            (
                ("sess_1", 2),
                vec![
                    tool_result("call-1", "completed", json!("old-session")),
                    waiting(),
                ],
            ),
            (("sess_2", 0), parked("second-request")),
            (("sess_3", 0), parked("third-request")),
            (
                ("sess_3", 2),
                vec![json!({"type":"session.failed", "data":{
                    "sessionId":"sess_3", "code":"SESSION_FAILED", "message":"Failed fixture session."
                }})],
            ),
        ],
    );
    let source = source(server.clone());
    stream(&source, "first").await;
    assert_eq!(
        source.pending_input().approvals[0].approval_id,
        "first-request"
    );
    let stale_idle = source
        .follow_idle(CancelSignal::new())
        .expect("attached session");
    let old_response = source
        .stream_respond(vec![AgentTUIInputResponse {
            request_id: "first-request".into(),
            option_id: Some("approve".into()),
            text: None,
        }])
        .expect("response created before session switch");
    source.resume("sess_2").expect("other session");
    assert!(
        source.pending_input().is_empty(),
        "different session cannot inherit an old control"
    );
    bounded(old_response).await;
    assert_eq!(
        server.posts()[1].0,
        "/eve/v1/session/sess_1",
        "dispatch and retained controls use the same captured session"
    );
    assert_eq!(source.session_id().as_deref(), Some("sess_2"));
    assert!(source.pending_input().is_empty());
    stream(&source, "second").await;
    assert_eq!(
        source.pending_input().approvals[0].approval_id,
        "second-request"
    );
    let stale = stale_idle.next_turn();
    bounded(stale.result).await;
    assert_eq!(source.session_id().as_deref(), Some("sess_2"));
    assert_eq!(
        source.pending_input().approvals[0].approval_id,
        "second-request",
        "old idle stream cannot retire another session's same-call control"
    );
    source.reset().await.expect("reset");
    assert!(source.pending_input().is_empty());
    stream(&source, "third").await;
    assert_eq!(
        source.pending_input().approvals[0].approval_id,
        "third-request"
    );
    bounded(source.stream_current().expect("follow attached session")).await;
    assert!(source.recover_failed_session());
    assert_eq!(source.session_id(), None);
    assert!(
        source.pending_input().is_empty(),
        "a recovered session cannot retain failed controls"
    );
}

#[test]
fn reasoning_replay_cannot_reopen_a_completed_part_before_the_next_step() {
    let started = |sequence: u64| {
        json!({"type": "step.started", "data": {
            "modelId": "model", "sequence": sequence, "stepIndex": 0, "turnId": "turn",
        }})
    };
    let appended = |text: &str| {
        json!({"type": "reasoning.appended", "data": {
            "reasoningDelta": text, "sequence": 0, "stepIndex": 0, "turnId": "turn",
        }})
    };
    let completed = |text: &str| {
        json!({"type": "reasoning.completed", "data": {
            "reasoning": text, "sequence": 0, "stepIndex": 0, "turnId": "turn",
        }})
    };
    let (events, state) = translate(vec![
        started(0),
        appended(""),
        appended("First thought."),
        completed("First thought."),
        appended("Stale replay must stay hidden."),
        completed("A stale replacement must stay hidden."),
        completed(""),
        started(1),
        appended(""),
        appended("Second thought."),
        completed("Second thought."),
        started(2),
        completed("Completion-only thought."),
        waiting(),
    ]);
    assert_eq!(
        events,
        vec![
            AgentTUIStreamEvent::StepStart {
                model_id: Some("model".into()),
            },
            AgentTUIStreamEvent::ReasoningDelta {
                id: "reasoning:turn:0".into(),
                delta: "First thought.".into(),
            },
            AgentTUIStreamEvent::ReasoningComplete {
                id: "reasoning:turn:0".into(),
            },
            AgentTUIStreamEvent::StepStart {
                model_id: Some("model".into()),
            },
            AgentTUIStreamEvent::ReasoningDelta {
                id: "reasoning:turn:0#1".into(),
                delta: "Second thought.".into(),
            },
            AgentTUIStreamEvent::ReasoningComplete {
                id: "reasoning:turn:0#1".into(),
            },
            AgentTUIStreamEvent::StepStart {
                model_id: Some("model".into()),
            },
            AgentTUIStreamEvent::ReasoningDelta {
                id: "reasoning:turn:0#2".into(),
                delta: "Completion-only thought.".into(),
            },
            AgentTUIStreamEvent::ReasoningComplete {
                id: "reasoning:turn:0#2".into(),
            },
            AgentTUIStreamEvent::Finish { usage: None },
        ]
    );
    assert_eq!(
        state.boundary_event,
        Some(TurnBoundaryEvent::SessionWaiting)
    );
}

#[test]
fn authoritative_reasoning_completion_replaces_a_partial_trace_without_merging_it() {
    let appended = |step: u64, text: &str| {
        json!({"type": "reasoning.appended", "data": {
            "reasoningDelta": text, "sequence": 0, "stepIndex": step, "turnId": "turn",
        }})
    };
    let completed = |step: u64, text: &str| {
        json!({"type": "reasoning.completed", "data": {
            "reasoning": text, "sequence": 0, "stepIndex": step, "turnId": "turn",
        }})
    };
    let (events, _) = translate(vec![
        completed(0, "A completion-only trace."),
        appended(1, "A superseded partial trace."),
        completed(1, "The authoritative trace."),
        appended(2, "Retain this streamed trace."),
        completed(2, ""),
        waiting(),
    ]);
    assert_eq!(
        events,
        vec![
            AgentTUIStreamEvent::ReasoningDelta {
                id: "reasoning:turn:0".into(),
                delta: "A completion-only trace.".into(),
            },
            AgentTUIStreamEvent::ReasoningComplete {
                id: "reasoning:turn:0".into(),
            },
            AgentTUIStreamEvent::ReasoningDelta {
                id: "reasoning:turn:1".into(),
                delta: "A superseded partial trace.".into(),
            },
            AgentTUIStreamEvent::ReasoningComplete {
                id: "reasoning:turn:1".into(),
            },
            AgentTUIStreamEvent::ReasoningDelta {
                id: "reasoning:turn:1#1".into(),
                delta: "The authoritative trace.".into(),
            },
            AgentTUIStreamEvent::ReasoningComplete {
                id: "reasoning:turn:1#1".into(),
            },
            AgentTUIStreamEvent::ReasoningDelta {
                id: "reasoning:turn:2".into(),
                delta: "Retain this streamed trace.".into(),
            },
            AgentTUIStreamEvent::ReasoningComplete {
                id: "reasoning:turn:2".into(),
            },
            AgentTUIStreamEvent::Finish { usage: None },
        ]
    );
}

#[test]
fn message_completions_preserve_reopened_generation_and_authoritative_text() {
    let started = |sequence: u64| {
        json!({"type": "step.started", "data": {
            "modelId": "model", "sequence": sequence, "stepIndex": 0, "turnId": "turn",
        }})
    };
    let appended = |text: &str| {
        json!({"type": "message.appended", "data": {
            "messageDelta": text, "sequence": 0, "stepIndex": 0, "turnId": "turn",
        }})
    };
    let completed = |text: Option<&str>| {
        json!({"type": "message.completed", "data": {
            "finishReason": "stop", "message": text,
            "sequence": 0, "stepIndex": 0, "turnId": "turn",
        }})
    };
    let (events, _) = translate(vec![
        started(0),
        completed(Some("First answer.")),
        completed(None),
        completed(Some("Stale replacement.")),
        appended("Stale delta."),
        started(1),
        completed(Some("Second answer.")),
        started(2),
        appended(""),
        appended("Third answer."),
        completed(None),
        started(3),
        appended("Final"),
        completed(Some("Final answer.")),
        completed(None),
        waiting(),
    ]);
    assert_eq!(
        events,
        vec![
            AgentTUIStreamEvent::StepStart {
                model_id: Some("model".into()),
            },
            AgentTUIStreamEvent::AssistantComplete {
                id: "text:turn:0".into(),
                text: Some("First answer.".into()),
            },
            AgentTUIStreamEvent::StepStart {
                model_id: Some("model".into()),
            },
            AgentTUIStreamEvent::AssistantComplete {
                id: "text:turn:0#1".into(),
                text: Some("Second answer.".into()),
            },
            AgentTUIStreamEvent::StepStart {
                model_id: Some("model".into()),
            },
            AgentTUIStreamEvent::AssistantDelta {
                id: "text:turn:0#2".into(),
                delta: "Third answer.".into(),
            },
            AgentTUIStreamEvent::AssistantComplete {
                id: "text:turn:0#2".into(),
                text: None,
            },
            AgentTUIStreamEvent::StepStart {
                model_id: Some("model".into()),
            },
            AgentTUIStreamEvent::AssistantDelta {
                id: "text:turn:0#3".into(),
                delta: "Final".into(),
            },
            AgentTUIStreamEvent::AssistantDelta {
                id: "text:turn:0#3".into(),
                delta: " answer.".into(),
            },
            AgentTUIStreamEvent::AssistantComplete {
                id: "text:turn:0#3".into(),
                text: None,
            },
            AgentTUIStreamEvent::Finish { usage: None },
        ]
    );
}

/// A wire resolution retires only its own approval/question; another pending control survives.
#[test]
fn resolving_input_retires_only_the_matched_approval_and_question() {
    let state: SharedTurnState = Arc::default();
    let mut translator = EveStreamTranslator::new(state.clone(), false);
    let requests = event(json!({"type": "input.requested", "data": {
        "requests": [
            {"action": {"callId": "call-approval-a", "input": {"command": "deploy"}, "kind": "tool-call", "toolName": "deploy"},
             "kind": "tool-approval", "prompt": "Deploy?", "requestId": "approval-a"},
            {"action": {"callId": "call-approval-b", "input": {"command": "publish"}, "kind": "tool-call", "toolName": "publish"},
             "kind": "tool-approval", "prompt": "Publish?", "requestId": "approval-b"},
            {"action": {"callId": "call-question-a", "input": {}, "kind": "tool-call", "toolName": "ask_question"},
             "kind": "question", "prompt": "Which city?", "requestId": "question-a", "allowFreeform": true},
            {"action": {"callId": "call-question-b", "input": {}, "kind": "tool-call", "toolName": "ask_question"},
             "kind": "question", "prompt": "Which region?", "requestId": "question-b",
             "options": [{"id": "west", "label": "West"}]}
        ], "sequence": 0, "stepIndex": 0, "turnId": "turn-controls"
    }}));
    let rendered = translator.push(&requests);
    assert_eq!(
        rendered
            .iter()
            .filter(|out| matches!(out, AgentTUIStreamEvent::ToolCall { .. }))
            .count(),
        4
    );
    assert_eq!(
        rendered
            .iter()
            .filter(|out| matches!(out, AgentTUIStreamEvent::ToolApprovalRequest { .. }))
            .count(),
        2
    );
    let before = state.lock().pending.clone();
    assert_eq!(before.approvals.len(), 2);
    assert_eq!(before.questions.len(), 2);
    assert_eq!(before.approvals[0].approval_id, "approval-a");
    assert_eq!(before.approvals[1].approval_id, "approval-b");
    assert_eq!(before.questions[0].request_id, "question-a");
    assert_eq!(before.questions[1].request_id, "question-b");

    let resolved = event(json!({"type": "input.resolved", "data": {
        "resolutions": [
            {"kind": "tool-approval", "outcome": "approved", "requestId": "approval-a"},
            {"kind": "question", "outcome": "answered", "requestId": "question-a"}
        ], "sequence": 0, "stepIndex": 0, "turnId": "turn-controls"
    }}));
    assert!(translator.push(&resolved).is_empty());
    let remaining = state.lock().pending.clone();
    assert_eq!(remaining.approvals, vec![before.approvals[1].clone()]);
    assert_eq!(remaining.questions, vec![before.questions[1].clone()]);

    let unrelated = event(json!({"type": "input.resolved", "data": {
        "resolutions": [{"kind": "question", "outcome": "ignored", "requestId": "not-a-pending-request"}],
        "sequence": 0, "stepIndex": 0, "turnId": "turn-controls"
    }}));
    assert!(translator.push(&unrelated).is_empty());
    assert_eq!(state.lock().pending.approvals, remaining.approvals);
    assert_eq!(state.lock().pending.questions, remaining.questions);
    assert!(
        !translator.finished(),
        "resolving controls does not end the live turn"
    );
}

fn assert_stranded_error(events: &[AgentTUIStreamEvent]) {
    assert_eq!(errors(events), vec![&stranded_event()]);
    assert!(matches!(
        events.last(),
        Some(AgentTUIStreamEvent::Finish { .. })
    ));
}

async fn park_then_strand() -> (Arc<FakeServer>, ClientTurnSource) {
    let server = server(
        &["sess_1", "sess_2"],
        vec![
            (
                ("sess_1", 0),
                vec![
                    json!({"type":"turn.started", "data":{"sequence":0,"turnId":"turn_0"}}),
                    approval_request("req-a"),
                    waiting(),
                ],
            ),
            (("sess_2", 0), reply_turn("turn_0", "Fresh.")),
        ],
    );
    let source = source(server.clone());
    stream(&source, "clean up").await;
    assert_eq!(source.pending_input().approvals.len(), 1);
    server.stranded.lock().insert("sess_1".into());
    (server, source)
}

#[tokio::test]
async fn stranded_dispatch_preserves_identity_and_inputs_until_explicit_reset() {
    for answer in [false, true] {
        let (server, source) = park_then_strand().await;
        let events = if answer {
            bounded(
                source
                    .stream_respond(vec![AgentTUIInputResponse {
                        request_id: "req-a".into(),
                        option_id: Some("approve".into()),
                        text: None,
                    }])
                    .expect("response stream"),
            )
            .await
        } else {
            stream(&source, "next prompt").await
        };
        assert_stranded_error(&events);
        assert!(!source.recover_failed_session());
        assert_eq!(source.session_id().as_deref(), Some("sess_1"));
        assert_eq!(source.pending_input().approvals[0].approval_id, "req-a");
        let requests = server.requests.lock().len();
        assert_stranded_error(&stream(&source, "must stay local").await);
        assert_eq!(server.requests.lock().len(), requests);
        assert!(source.follow_idle(CancelSignal::new()).is_none());
        assert!(!source.recover_failed_session());
        source.reset().await.expect("explicit reset");
        assert!(source.pending_input().is_empty());
        let fresh = stream(&source, "fresh message").await;
        assert_eq!(completed_texts(&fresh), vec!["Fresh."]);
        assert_eq!(source.session_id().as_deref(), Some("sess_2"));
        assert!(server.posts().iter().all(|(path, body)| {
            path != "/eve/v1/session" || body.as_ref().unwrap().get("inputResponses").is_none()
        }));
        assert_eq!(
            server
                .posts()
                .iter()
                .filter(|(path, _)| path == "/eve/v1/session")
                .count(),
            2
        );
    }
}

#[tokio::test]
async fn stranded_live_and_idle_streams_show_guidance_without_replacing_pending_owner() {
    for idle in [false, true] {
        let (server, source) = park_then_strand().await;
        let events = if idle {
            let follow = source
                .follow_idle(CancelSignal::new())
                .expect("idle source");
            let turn = follow.next_turn();
            let events = bounded(turn.result).await;
            assert!((turn.outcome)().consumed);
            assert!((turn.outcome)().parked);
            events
        } else {
            bounded(source.stream_current().expect("follow stream")).await
        };
        assert_stranded_error(&events);
        assert!(!source.recover_failed_session());
        assert_eq!(source.session_id().as_deref(), Some("sess_1"));
        assert_eq!(source.pending_input().approvals[0].approval_id, "req-a");
        assert_eq!(
            server
                .requests
                .lock()
                .iter()
                .filter(|(_, path, _)| path.contains("/stream"))
                .count(),
            2
        );
        assert!(source.follow_idle(CancelSignal::new()).is_none());
    }
}

#[tokio::test]
async fn late_stranded_stream_cannot_latch_an_explicitly_replaced_same_id_handle() {
    let (server, source) = park_then_strand().await;
    let follow = source
        .follow_idle(CancelSignal::new())
        .expect("idle source");
    let turn = follow.next_turn();
    source.start_new_session();
    source.resume("sess_1").expect("explicit attachment");
    assert!(bounded(turn.result).await.is_empty());
    assert!(source.state.lock().stranded_session.is_none());
    assert!(source.pending_input().is_empty());
    assert_eq!(source.session_id().as_deref(), Some("sess_1"));
    assert_eq!(server.posts().len(), 1);
}

#[test]
fn only_the_exact_remote_stranded_disposition_prevents_automatic_recovery() {
    let server = server(&[], vec![]);
    let source = source(server);
    source.resume("sess_1").unwrap();
    let observation = SessionObservation {
        state: source.state.clone(),
        session_id: "sess_1".into(),
        pending: source.state.lock().pending_requests.clone(),
        stream_failed: Arc::default(),
    };
    for (status, code) in [
        (400, "session_stranded"),
        (409, "other"),
        (503, "session_stranded"),
    ] {
        let error = ClientError::new(status, json!({"code":code}).to_string(), vec![]);
        assert!(!observation.record(&error));
    }
    source.state.lock().failed_session = Some("sess_1".into());
    assert!(source.recover_failed_session());
}

#[tokio::test]
async fn stranded_session_commands_keep_inputs_and_a_failed_explicit_reset_keeps_the_owner() {
    for command in ["clear", "compact", "cancel"] {
        let (server, source) = park_then_strand().await;
        let result = match command {
            "clear" => source.clear().await,
            "compact" => source.compact().await,
            _ => source.cancel_session().await,
        };
        let error = result.expect_err("stranded command").to_string();
        assert!(error.contains(STRANDED_MESSAGE));
        assert!(error.contains(STRANDED_HINT));
        assert!(!error.contains("old-release"));
        assert!(!source.recover_failed_session());
        assert_eq!(source.pending_input().approvals[0].approval_id, "req-a");
        let requests = server.requests.lock().len();
        assert!(source.clear().await.is_err());
        assert!(source.compact().await.is_err());
        assert!(source.cancel_session().await.is_err());
        assert_eq!(server.requests.lock().len(), requests);
        *server.reject_reset.lock() = true;
        assert!(
            source
                .reset()
                .await
                .expect_err("retirement rejected")
                .to_string()
                .contains(STRANDED_HINT)
        );
        assert_eq!(source.session_id().as_deref(), Some("sess_1"));
        assert_eq!(source.pending_input().approvals[0].approval_id, "req-a");
        *server.reject_reset.lock() = false;
        source
            .reset()
            .await
            .expect("explicit retirement now accepted");
        assert_eq!(source.session_id(), None);
        assert!(source.pending_input().is_empty());
    }
}

#[tokio::test]
async fn cooperative_cancel_stops_on_stranding_without_retry_or_implicit_replacement() {
    let (server, source) = park_then_strand().await;
    let turn: SharedTurnState = Arc::default();
    turn.lock().turn_id = Some("turn_0".into());
    let session = source.state.lock().session.clone();
    let pending = source.state.lock().pending_requests.clone();
    spawn_cancellation(
        turn.clone(),
        Arc::new(Mutex::new(session)),
        Arc::new(crate::env::ManualSleeper),
        Arc::new(Notify::new()),
        CancelSignal::new(),
        Arc::default(),
        (source.state.clone(), pending),
    );
    for _ in 0..20 {
        tokio::task::yield_now().await;
        if !turn.lock().cancel_in_flight {
            break;
        }
    }
    assert!(!turn.lock().cancel_in_flight);
    assert!(!source.recover_failed_session());
    assert_eq!(source.session_id().as_deref(), Some("sess_1"));
    assert_eq!(source.pending_input().approvals[0].approval_id, "req-a");
    assert_eq!(
        server
            .posts()
            .iter()
            .filter(|(path, _)| path.ends_with("/cancel"))
            .count(),
        1
    );
    assert!(source.state.lock().stranded_session.is_some());
}

#[tokio::test]
async fn stranded_runner_returns_to_the_command_prompt_without_reasking_old_approvals() {
    use crate::runner::harness::{FakeRenderer, options, run};
    let (server, source) = park_then_strand().await;
    assert_stranded_error(&stream(&source, "observe rejection").await);
    let source = Arc::new(source);
    let renderer = FakeRenderer::submitting(&["must stay here", "/new", "fresh message"]);
    run(options(&renderer, source.clone(), "Agent"))
        .await
        .expect("runner exits");
    let log = renderer.log.lock();
    assert!(log.approvals.is_empty());
    assert!(log.questions.is_empty());
    assert!(log.stream_events.contains(&stranded_event()));
    assert_eq!(completed_texts(&log.stream_events), vec!["Fresh."]);
    assert!(
        !log.notices
            .iter()
            .any(|notice| notice.contains("Lost the event stream"))
    );
    assert_eq!(
        server
            .posts()
            .iter()
            .filter(|(path, _)| path == "/eve/v1/session")
            .count(),
        2
    );
    assert_eq!(source.session_id().as_deref(), Some("sess_2"));
}
