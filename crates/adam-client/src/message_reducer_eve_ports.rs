//! 1:1 ports of eve's `client/message-reducer.test.ts`.
//!
//! Events are written as eve's wire JSON (the shape eve's `create*Event` helpers produce) and the
//! projected messages are compared as eve's UIMessage JSON, with `undefined` fields omitted the
//! way vitest's `toEqual` ignores them.

use adam_protocol::action_types::RuntimeActionResult;
use adam_protocol::message::{
    EventMeta, StreamEvent, StreamEventBody, create_action_result_event, stamp_test_events,
};
use serde_json::{Map, Value, json};

use super::default_message_reducer;
use crate::message_reducer_types::{
    AuthorizationPartState, EveMessage, EveMessageData, EveMessagePart, EveMessageToolMetadata,
    MessageRole, MessageStatus, RunState, ToolApproval, ToolMetadataKind, ToolPartState,
};
use crate::reducer::{
    ClientInputRespondedEvent, ClientMessageSubmittedEvent, EveAgentReducer, EveAgentReducerEvent,
};

/// Builds one unstamped event the way eve's `create*Event` helpers do.
fn ev(kind: &str, data: Value) -> StreamEventBody {
    match kind {
        "action.result" => {
            let result: RuntimeActionResult =
                serde_json::from_value(data["result"].clone()).expect("action result");
            create_action_result_event(
                None,
                false,
                result,
                data["sequence"].as_u64().unwrap(),
                data["stepIndex"].as_u64().unwrap(),
                data["turnId"].as_str().unwrap(),
            )
        }
        _ => {
            let mut data = data;
            if kind == "message.completed" && data.get("finishReason").is_none() {
                data["finishReason"] = json!("stop");
            }
            serde_json::from_value(json!({ "type": kind, "data": data }))
                .unwrap_or_else(|error| panic!("{kind}: {error}"))
        }
    }
}

fn reduce_server_events(data: EveMessageData, events: Vec<StreamEventBody>) -> EveMessageData {
    let reducer = default_message_reducer();
    stamp_test_events(events)
        .into_iter()
        .fold(data, |data, event| {
            reducer.reduce(data, &EveAgentReducerEvent::Server(event))
        })
}

fn initial() -> EveMessageData {
    default_message_reducer().initial()
}

fn responded(responses: Value) -> EveAgentReducerEvent {
    EveAgentReducerEvent::ClientInputResponded(ClientInputRespondedEvent {
        created_at: 1,
        responses: serde_json::from_value(responses).unwrap(),
    })
}

fn insert(map: &mut Map<String, Value>, key: &str, value: Option<Value>) {
    if let Some(value) = value {
        map.insert(key.to_string(), value);
    }
}

fn run_state(state: Option<RunState>) -> Option<Value> {
    state.map(|s| {
        json!(match s {
            RunState::Done => "done",
            RunState::Streaming => "streaming",
        })
    })
}

fn approval_json(approval: &ToolApproval) -> Value {
    let mut map = Map::new();
    map.insert("id".into(), json!(approval.id));
    insert(&mut map, "approved", approval.approved.map(Value::from));
    insert(&mut map, "reason", approval.reason.clone().map(Value::from));
    insert(
        &mut map,
        "isAutomatic",
        approval.is_automatic.map(Value::from),
    );
    Value::Object(map)
}

fn tool_metadata_json(metadata: &EveMessageToolMetadata) -> Value {
    let Some(eve) = &metadata.eve else {
        return json!({});
    };
    let mut inner = Map::new();
    if let Some(request) = &eve.input_request {
        let mut r = Map::new();
        insert(
            &mut r,
            "allowFreeform",
            request.allow_freeform.map(Value::from),
        );
        insert(&mut r, "display", request.display.clone().map(Value::from));
        r.insert("kind".into(), serde_json::to_value(request.kind).unwrap());
        insert(
            &mut r,
            "options",
            request.options.as_ref().map(|options| {
                options
                    .iter()
                    .map(|o| {
                        let mut m = Map::new();
                        insert(
                            &mut m,
                            "description",
                            o.description.clone().map(Value::from),
                        );
                        m.insert("id".into(), json!(o.id));
                        m.insert("label".into(), json!(o.label));
                        insert(&mut m, "style", o.style.clone().map(Value::from));
                        Value::Object(m)
                    })
                    .collect()
            }),
        );
        r.insert("prompt".into(), json!(request.prompt));
        r.insert("requestId".into(), json!(request.request_id));
        inner.insert("inputRequest".into(), Value::Object(r));
    }
    insert(
        &mut inner,
        "inputResponse",
        eve.input_response
            .as_ref()
            .map(|r| serde_json::to_value(r).unwrap()),
    );
    inner.insert(
        "kind".into(),
        json!(match eve.kind {
            ToolMetadataKind::LoadSkill => "load-skill",
            ToolMetadataKind::SubagentCall => "subagent-call",
            ToolMetadataKind::ToolCall => "tool-call",
            ToolMetadataKind::Unknown => "unknown",
        }),
    );
    inner.insert("name".into(), json!(eve.name));
    json!({ "eve": inner })
}

/// Projects one part into eve's UIMessage part JSON.
fn part_json(part: &EveMessagePart) -> Value {
    let mut map = Map::new();
    match part {
        EveMessagePart::Text {
            text,
            state,
            step_index,
        }
        | EveMessagePart::Reasoning {
            text,
            state,
            step_index,
        } => {
            insert(&mut map, "state", run_state(*state));
            insert(&mut map, "stepIndex", step_index.map(Value::from));
            map.insert("text".into(), json!(text));
            let kind = if matches!(part, EveMessagePart::Text { .. }) {
                "text"
            } else {
                "reasoning"
            };
            map.insert("type".into(), json!(kind));
        }
        EveMessagePart::File {
            filename,
            media_type,
            size,
            url,
            step_index,
        } => {
            insert(&mut map, "filename", filename.clone().map(Value::from));
            map.insert("mediaType".into(), json!(media_type));
            insert(&mut map, "size", size.map(Value::from));
            insert(&mut map, "stepIndex", step_index.map(Value::from));
            map.insert("type".into(), json!("file"));
            insert(&mut map, "url", url.clone().map(Value::from));
        }
        EveMessagePart::StepStart => {
            map.insert("type".into(), json!("step-start"));
        }
        EveMessagePart::Authorization(a) => {
            if let Some(challenge) = &a.authorization {
                let mut c = Map::new();
                insert(
                    &mut c,
                    "displayName",
                    challenge.display_name.clone().map(Value::from),
                );
                insert(
                    &mut c,
                    "expiresAt",
                    challenge.expires_at.clone().map(Value::from),
                );
                insert(
                    &mut c,
                    "instructions",
                    challenge.instructions.clone().map(Value::from),
                );
                insert(&mut c, "url", challenge.url.clone().map(Value::from));
                insert(
                    &mut c,
                    "userCode",
                    challenge.user_code.clone().map(Value::from),
                );
                map.insert("authorization".into(), Value::Object(c));
            }
            map.insert("description".into(), json!(a.description));
            map.insert("displayName".into(), json!(a.display_name));
            map.insert("name".into(), json!(a.name));
            match &a.state {
                AuthorizationPartState::Required => {
                    map.insert("state".into(), json!("required"));
                }
                AuthorizationPartState::Completed { outcome, reason } => {
                    map.insert("outcome".into(), serde_json::to_value(outcome).unwrap());
                    insert(&mut map, "reason", reason.clone().map(Value::from));
                    map.insert("state".into(), json!("completed"));
                }
            }
            map.insert("stepIndex".into(), json!(a.step_index));
            map.insert("turnId".into(), json!(a.turn_id));
            map.insert("type".into(), json!("authorization"));
        }
        EveMessagePart::DynamicTool(t) => {
            let (state, input_text, output, error_text, partial) = match &t.state {
                ToolPartState::InputStreaming { input_text } => {
                    ("input-streaming", Some(input_text), None, None, false)
                }
                ToolPartState::InputAvailable { .. } => {
                    ("input-available", None, None, None, false)
                }
                ToolPartState::ApprovalRequested { .. } => {
                    ("approval-requested", None, None, None, false)
                }
                ToolPartState::ApprovalResponded { .. } => {
                    ("approval-responded", None, None, None, false)
                }
                ToolPartState::OutputAvailable {
                    output, partial, ..
                } => ("output-available", None, Some(output), None, *partial),
                ToolPartState::OutputError { error_text, .. } => {
                    ("output-error", None, None, Some(error_text), false)
                }
                ToolPartState::OutputDenied { .. } => ("output-denied", None, None, None, false),
            };
            insert(&mut map, "approval", t.approval().map(approval_json));
            insert(&mut map, "errorText", error_text.map(|e| json!(e)));
            insert(&mut map, "input", t.input().cloned());
            insert(&mut map, "inputText", input_text.map(|i| json!(i)));
            insert(&mut map, "output", output.cloned());
            if partial {
                map.insert("partial".into(), json!(true));
            }
            map.insert("state".into(), json!(state));
            insert(&mut map, "stepIndex", t.step_index.map(Value::from));
            map.insert("toolCallId".into(), json!(t.tool_call_id));
            insert(
                &mut map,
                "toolMetadata",
                t.tool_metadata.as_ref().map(tool_metadata_json),
            );
            map.insert("toolName".into(), json!(t.tool_name));
            map.insert("type".into(), json!("dynamic-tool"));
        }
    }
    Value::Object(map)
}

fn message_json(message: &EveMessage) -> Value {
    let mut metadata = Map::new();
    if message.metadata.optimistic {
        metadata.insert("optimistic".into(), json!(true));
    }
    insert(&mut metadata, "result", message.metadata.result.clone());
    insert(
        &mut metadata,
        "status",
        message.metadata.status.map(|s| {
            json!(match s {
                MessageStatus::Submitted => "submitted",
                MessageStatus::Streaming => "streaming",
                MessageStatus::Complete => "complete",
                MessageStatus::Failed => "failed",
                #[allow(unreachable_patterns)]
                _ => "unknown",
            })
        }),
    );
    insert(
        &mut metadata,
        "turnId",
        message.metadata.turn_id.clone().map(Value::from),
    );
    json!({
        "id": message.id,
        "metadata": metadata,
        "parts": message.parts.iter().map(part_json).collect::<Vec<_>>(),
        "role": match message.role {
            MessageRole::User => "user",
            MessageRole::Assistant => "assistant",
            #[allow(unreachable_patterns)]
            _ => "system",
        },
    })
}

fn messages_json(data: &EveMessageData) -> Value {
    Value::Array(data.messages.iter().map(message_json).collect())
}

fn first_parts(data: &EveMessageData) -> Value {
    messages_json(data)[0]["parts"].clone()
}

fn find_tool_part(data: &EveMessageData, tool_call_id: &str) -> Value {
    data.messages
        .iter()
        .flat_map(|m| &m.parts)
        .find(|p| matches!(p, EveMessagePart::DynamicTool(t) if t.tool_call_id == tool_call_id))
        .map(part_json)
        .unwrap_or(Value::Null)
}

/// vitest `toMatchObject`: every key in `expected` must match recursively.
fn assert_match(actual: &Value, expected: &Value) {
    fn matches(actual: &Value, expected: &Value) -> bool {
        match (actual, expected) {
            (Value::Object(a), Value::Object(e)) => e
                .iter()
                .all(|(k, v)| a.get(k).is_some_and(|av| matches(av, v))),
            (Value::Array(a), Value::Array(e)) => {
                a.len() == e.len() && a.iter().zip(e).all(|(x, y)| matches(x, y))
            }
            _ => actual == expected,
        }
    }
    assert!(
        matches(actual, expected),
        "expected {actual:#} to match {expected:#}"
    );
}

fn assert_contains(parts: &Value, expected: &Value) {
    let parts = parts.as_array().expect("parts array");
    assert!(
        parts.contains(expected),
        "expected {parts:#?} to contain {expected:#}"
    );
}

fn approval_request(call_id: &str, deny_id: &str, turn_id: &str) -> StreamEventBody {
    ev(
        "input.requested",
        json!({
            "requests": [{
                "action": { "callId": call_id, "input": { "command": "pwd" }, "kind": "tool-call", "toolName": "bash" },
                "display": "confirmation",
                "kind": "tool-approval",
                "options": [
                    { "id": "approve", "label": "Yes", "style": "primary" },
                    { "id": deny_id, "label": "No", "style": "danger" }
                ],
                "prompt": "Approve tool call: bash",
                "requestId": "approval_1"
            }],
            "sequence": 0, "stepIndex": 0, "turnId": turn_id
        }),
    )
}

fn approval_tool_metadata(deny_id: &str) -> Value {
    json!({
        "eve": {
            "inputRequest": {
                "display": "confirmation",
                "kind": "tool-approval",
                "options": [
                    { "id": "approve", "label": "Yes", "style": "primary" },
                    { "id": deny_id, "label": "No", "style": "danger" }
                ],
                "prompt": "Approve tool call: bash",
                "requestId": "approval_1"
            },
            "kind": "tool-call",
            "name": "bash"
        }
    })
}

#[test]
fn accumulates_message_and_reasoning_deltas_without_a_start_marker() {
    let delta = |kind: &str, field: &str, text: &str| {
        ev(
            kind,
            json!({ field: text, "sequence": 0, "stepIndex": 0, "turnId": "turn_1" }),
        )
    };
    let data = reduce_server_events(
        initial(),
        vec![
            delta("reasoning.appended", "reasoningDelta", "I"),
            delta("reasoning.appended", "reasoningDelta", " can"),
            delta("message.appended", "messageDelta", "Hel"),
            delta("message.appended", "messageDelta", "lo"),
        ],
    );
    assert_eq!(
        first_parts(&data),
        json!([
            { "type": "step-start" },
            { "state": "streaming", "stepIndex": 0, "text": "I can", "type": "reasoning" },
            { "state": "streaming", "stepIndex": 0, "text": "Hello", "type": "text" },
        ])
    );
}

#[test]
fn uses_the_canonical_completion_after_an_interrupted_attempt() {
    let append = |text: &str| {
        ev(
            "message.appended",
            json!({ "messageDelta": text, "sequence": 0, "stepIndex": 0, "turnId": "turn_1" }),
        )
    };
    let data = reduce_server_events(
        initial(),
        vec![
            append("abandoned"),
            append("replacement"),
            append(" complete"),
        ],
    );
    assert_contains(
        &first_parts(&data),
        &json!({ "state": "streaming", "stepIndex": 0, "text": "abandonedreplacement complete", "type": "text" }),
    );
    let data = reduce_server_events(
        data,
        vec![ev(
            "message.completed",
            json!({ "message": "replacement complete", "sequence": 0, "stepIndex": 0, "turnId": "turn_1" }),
        )],
    );
    assert_contains(
        &first_parts(&data),
        &json!({ "state": "done", "stepIndex": 0, "text": "replacement complete", "type": "text" }),
    );
}

#[test]
fn projects_streamed_tool_input_and_upgrades_it_to_the_validated_request() {
    let input = |delta: &str| {
        ev(
            "action.input.appended",
            json!({ "callId": "call_render", "inputTextDelta": delta, "sequence": 1, "stepIndex": 0, "toolName": "render", "turnId": "turn_1" }),
        )
    };
    let data = reduce_server_events(initial(), vec![input(""), input(r#"{"title":"Hel"#)]);
    assert_contains(
        &first_parts(&data),
        &json!({
            "inputText": r#"{"title":"Hel"#,
            "state": "input-streaming",
            "stepIndex": 0,
            "toolCallId": "call_render",
            "toolMetadata": { "eve": { "kind": "unknown", "name": "render" } },
            "toolName": "render",
            "type": "dynamic-tool",
        }),
    );

    let data = reduce_server_events(data, vec![input(r#"lo"}"#)]);
    assert_eq!(
        find_tool_part(&data, "call_render")["inputText"],
        json!(r#"{"title":"Hello"}"#)
    );

    let data = reduce_server_events(
        data,
        vec![ev(
            "actions.requested",
            json!({
                "actions": [{ "callId": "call_render", "input": { "title": "Hello" }, "kind": "tool-call", "toolName": "render" }],
                "sequence": 1, "stepIndex": 0, "turnId": "turn_1"
            }),
        )],
    );
    assert_contains(
        &first_parts(&data),
        &json!({
            "input": { "title": "Hello" },
            "state": "input-available",
            "stepIndex": 0,
            "toolCallId": "call_render",
            "toolMetadata": { "eve": { "kind": "tool-call", "name": "render" } },
            "toolName": "render",
            "type": "dynamic-tool",
        }),
    );

    let settled = data.clone();
    let data = reduce_server_events(data, vec![input("late")]);
    assert_eq!(data, settled);
}

#[test]
fn projects_workflow_tool_requests_as_named_tool_parts() {
    let data = reduce_server_events(
        initial(),
        vec![ev(
            "actions.requested",
            json!({
                "actions": [{
                    "callId": "call_publish", "input": { "report": "weekly" },
                    "kind": "workflow-tool-call", "toolName": "publish", "workflowId": "publish-workflow"
                }],
                "sequence": 1, "stepIndex": 0, "turnId": "turn_1"
            }),
        )],
    );
    assert_contains(
        &first_parts(&data),
        &json!({
            "input": { "report": "weekly" },
            "state": "input-available",
            "stepIndex": 0,
            "toolCallId": "call_publish",
            "toolMetadata": { "eve": { "kind": "tool-call", "name": "publish" } },
            "toolName": "publish",
            "type": "dynamic-tool",
        }),
    );
}

#[test]
fn removes_an_unfinished_streamed_tool_input_when_the_turn_is_cancelled() {
    let data = reduce_server_events(
        initial(),
        vec![
            ev(
                "action.input.appended",
                json!({ "callId": "call_render", "inputTextDelta": "{", "sequence": 1, "stepIndex": 0, "toolName": "render", "turnId": "turn_1" }),
            ),
            ev(
                "turn.cancelled",
                json!({ "sequence": 1, "turnId": "turn_1" }),
            ),
        ],
    );
    assert_eq!(first_parts(&data), json!([{ "type": "step-start" }]));
}

#[test]
fn does_not_create_an_assistant_message_when_a_turn_fails_before_streaming() {
    let data = reduce_server_events(
        initial(),
        vec![ev(
            "turn.failed",
            json!({ "code": "MODEL_FAILED", "message": "model failed", "sequence": 1, "turnId": "turn_1" }),
        )],
    );
    assert!(data.messages.is_empty());
}

#[test]
fn replaces_tool_generator_snapshots_and_ignores_a_late_partial_after_the_terminal_result() {
    let partial = |phase: &str, sequence: u64| {
        ev(
            "action.partial",
            json!({
                "result": { "callId": "call_1", "kind": "tool-result", "output": { "phase": phase }, "toolName": "build_report" },
                "sequence": sequence, "stepIndex": 0, "turnId": "turn_1"
            }),
        )
    };
    let data = reduce_server_events(
        initial(),
        vec![
            ev(
                "actions.requested",
                json!({
                    "actions": [{ "callId": "call_1", "input": { "project": "eve" }, "kind": "tool-call", "toolName": "build_report" }],
                    "sequence": 1, "stepIndex": 0, "turnId": "turn_1"
                }),
            ),
            partial("collecting", 2),
            partial("writing", 3),
        ],
    );
    assert_match(
        &find_tool_part(&data, "call_1"),
        &json!({ "output": { "phase": "writing" }, "partial": true, "state": "output-available" }),
    );

    let data = reduce_server_events(
        data,
        vec![
            ev(
                "action.result",
                json!({
                    "result": { "callId": "call_1", "kind": "tool-result", "output": { "phase": "complete" }, "toolName": "build_report" },
                    "sequence": 4, "stepIndex": 0, "turnId": "turn_1"
                }),
            ),
            partial("stale", 5),
        ],
    );
    let terminal = find_tool_part(&data, "call_1");
    assert_match(
        &terminal,
        &json!({ "output": { "phase": "complete" }, "state": "output-available" }),
    );
    assert!(terminal.get("partial").is_none());
}

#[test]
fn projects_messages_reasoning_and_actions_into_uimessage_compatible_parts() {
    let reducer = default_message_reducer();
    let data = reducer.reduce(
        initial(),
        &EveAgentReducerEvent::ClientMessageSubmitted(ClientMessageSubmittedEvent {
            created_at: 1,
            message: "Weather in Vienna?".into(),
            submission_id: "submission_1".into(),
        }),
    );
    let data = reduce_server_events(
        data,
        vec![
            ev(
                "reasoning.completed",
                json!({ "reasoning": "Need the weather tool.", "sequence": 1, "stepIndex": 0, "turnId": "turn_1" }),
            ),
            ev(
                "actions.requested",
                json!({
                    "actions": [{ "callId": "call_1", "input": { "city": "Vienna" }, "kind": "tool-call", "toolName": "get_weather" }],
                    "sequence": 2, "stepIndex": 0, "turnId": "turn_1"
                }),
            ),
            ev(
                "action.result",
                json!({
                    "result": { "callId": "call_1", "kind": "tool-result", "output": { "forecast": "sunny" }, "toolName": "get_weather" },
                    "sequence": 3, "stepIndex": 0, "turnId": "turn_1"
                }),
            ),
        ],
    );
    assert_eq!(
        messages_json(&data),
        json!([
            {
                "id": "optimistic:submission_1:user",
                "metadata": { "optimistic": true, "status": "submitted" },
                "parts": [{ "text": "Weather in Vienna?", "type": "text" }],
                "role": "user",
            },
            {
                "id": "turn_1:assistant",
                "metadata": { "status": "streaming", "turnId": "turn_1" },
                "parts": [
                    { "type": "step-start" },
                    { "state": "done", "stepIndex": 0, "text": "Need the weather tool.", "type": "reasoning" },
                    {
                        "input": { "city": "Vienna" },
                        "output": { "forecast": "sunny" },
                        "state": "output-available",
                        "stepIndex": 0,
                        "toolCallId": "call_1",
                        "toolMetadata": { "eve": { "kind": "tool-call", "name": "get_weather" } },
                        "toolName": "get_weather",
                        "type": "dynamic-tool",
                    },
                ],
                "role": "assistant",
            },
        ])
    );
}

#[test]
fn projects_an_action_result_without_a_preceding_action_request() {
    let data = reduce_server_events(
        initial(),
        vec![ev(
            "action.result",
            json!({
                "result": {
                    "callId": "call_1",
                    "kind": "subagent-result",
                    "origin": "child",
                    "outcome": {
                        "kind": "terminal",
                        "result": { "kind": "succeeded", "output": { "summary": "done" } },
                        "usageDelta": { "cacheReadTokens": 0, "cacheWriteTokens": 0, "inputTokens": 0, "outputTokens": 0 },
                    },
                    "output": { "summary": "done" },
                    "subagentName": "research",
                },
                "sequence": 0, "stepIndex": 0, "turnId": "turn_1"
            }),
        )],
    );
    assert_eq!(
        messages_json(&data),
        json!([{
            "id": "turn_1:assistant",
            "metadata": { "status": "streaming", "turnId": "turn_1" },
            "parts": [
                { "type": "step-start" },
                {
                    "output": { "summary": "done" },
                    "state": "output-available",
                    "stepIndex": 0,
                    "toolCallId": "call_1",
                    "toolMetadata": { "eve": { "kind": "subagent-call", "name": "research" } },
                    "toolName": "eve:subagent:research",
                    "type": "dynamic-tool",
                },
            ],
            "role": "assistant",
        }])
    );
}

#[test]
fn projects_denied_tool_output_distinctly_from_generic_failures() {
    let output =
        json!({ "code": "TOOL_EXECUTION_DENIED", "message": "Tool execution was denied." })
            .to_string();
    let data = reduce_server_events(
        initial(),
        vec![ev(
            "action.result",
            json!({
                "result": { "callId": "call_1", "kind": "tool-result", "output": output, "toolName": "bash" },
                "sequence": 0, "stepIndex": 0, "turnId": "turn_1"
            }),
        )],
    );
    // eve's `input: undefined` on a denied part is a missing key under `toEqual`; adam's
    // `OutputDenied` carries a JSON `null` input for the same case.
    let mut parts = first_parts(&data);
    if parts[1]["input"].is_null() {
        parts[1].as_object_mut().unwrap().remove("input");
    }
    assert_eq!(
        parts,
        json!([
            { "type": "step-start" },
            {
                "approval": { "approved": false, "id": "call_1", "reason": "Tool execution was denied." },
                "state": "output-denied",
                "stepIndex": 0,
                "toolCallId": "call_1",
                "toolMetadata": { "eve": { "kind": "tool-call", "name": "bash" } },
                "toolName": "bash",
                "type": "dynamic-tool",
            },
        ])
    );
    assert_eq!(
        messages_json(&data)[0]["metadata"],
        json!({ "status": "streaming", "turnId": "turn_1" })
    );
}

#[test]
fn stores_completed_structured_results_on_assistant_metadata() {
    let data = reduce_server_events(
        initial(),
        vec![ev(
            "result.completed",
            json!({ "result": { "title": "Done" }, "sequence": 0, "stepIndex": 0, "turnId": "turn_1" }),
        )],
    );
    assert_eq!(
        messages_json(&data),
        json!([{
            "id": "turn_1:assistant",
            "metadata": { "result": { "title": "Done" }, "status": "streaming", "turnId": "turn_1" },
            "parts": [],
            "role": "assistant",
        }])
    );
}

#[test]
fn projects_authorization_prompts_into_assistant_message_parts() {
    let data = reduce_server_events(
        initial(),
        vec![ev(
            "authorization.required",
            json!({
                "authorization": {
                    "expiresAt": "2026-06-26T12:00:00.000Z",
                    "instructions": "Sign in to Notion to continue.",
                    "url": "https://connect.example.com/authorize/sca_123",
                    "userCode": "ABCD-EFGH",
                },
                "description": "Authorization required for notion",
                "name": "notion",
                "sequence": 0, "stepIndex": 0, "turnId": "turn_1",
                "webhookUrl": "https://agent.example.com/eve/v1/connections/notion/callback/hook",
            }),
        )],
    );
    assert_eq!(
        messages_json(&data),
        json!([{
            "id": "turn_1:assistant",
            "metadata": { "status": "streaming", "turnId": "turn_1" },
            "parts": [
                { "type": "step-start" },
                {
                    "authorization": {
                        "expiresAt": "2026-06-26T12:00:00.000Z",
                        "instructions": "Sign in to Notion to continue.",
                        "url": "https://connect.example.com/authorize/sca_123",
                        "userCode": "ABCD-EFGH",
                    },
                    "description": "Authorization required for Notion",
                    "displayName": "Notion",
                    "name": "notion",
                    "state": "required",
                    "stepIndex": 0,
                    "turnId": "turn_1",
                    "type": "authorization",
                },
            ],
            "role": "assistant",
        }])
    );
}

#[test]
fn updates_the_pending_authorization_part_when_authorization_completes() {
    // Native completion retains the original request publication coordinates.
    let data = reduce_server_events(
        initial(),
        vec![
            ev(
                "authorization.required",
                json!({
                    "authorization": {
                        "displayName": "Notion",
                        "instructions": "Sign in to Notion to continue.",
                        "url": "https://connect.example.com/authorize/sca_123",
                    },
                    "description": "Sign in to Notion to continue.",
                    "name": "notion",
                    "sequence": 0, "stepIndex": 0, "turnId": "turn_1",
                    "webhookUrl": "https://agent.example.com/eve/v1/connections/notion/callback/hook",
                }),
            ),
            ev(
                "authorization.completed",
                json!({
                    "authorization": { "displayName": "Notion", "url": "https://connect.example.com/authorize/sca_123" },
                    "name": "notion",
                    "outcome": "authorized",
                    "sequence": 0, "stepIndex": 0, "turnId": "turn_1",
                }),
            ),
        ],
    );
    assert_eq!(
        messages_json(&data),
        json!([{
            "id": "turn_1:assistant",
            "metadata": { "status": "streaming", "turnId": "turn_1" },
            "parts": [
                { "type": "step-start" },
                {
                    "authorization": {
                        "displayName": "Notion",
                        "instructions": "Sign in to Notion to continue.",
                        "url": "https://connect.example.com/authorize/sca_123",
                    },
                    "description": "Sign in to Notion to continue.",
                    "displayName": "Notion",
                    "name": "notion",
                    "outcome": "authorized",
                    "state": "completed",
                    "stepIndex": 0,
                    "turnId": "turn_1",
                    "type": "authorization",
                },
            ],
            "role": "assistant",
        }])
    );
}

#[test]
fn projects_input_requests_onto_tool_approval_parts() {
    let data = reduce_server_events(
        initial(),
        vec![approval_request("call_1", "deny", "turn_1")],
    );
    assert_eq!(
        messages_json(&data),
        json!([{
            "id": "turn_1:assistant",
            "metadata": { "status": "streaming", "turnId": "turn_1" },
            "parts": [
                { "type": "step-start" },
                {
                    "approval": { "id": "approval_1" },
                    "input": { "command": "pwd" },
                    "state": "approval-requested",
                    "stepIndex": 0,
                    "toolCallId": "call_1",
                    "toolMetadata": approval_tool_metadata("deny"),
                    "toolName": "bash",
                    "type": "dynamic-tool",
                },
            ],
            "role": "assistant",
        }])
    );
}

#[test]
fn keeps_an_older_approval_answerable_after_a_later_turn() {
    let data = reduce_server_events(
        initial(),
        vec![
            approval_request("call_1", "cancel", "turn_1"),
            ev(
                "message.received",
                json!({ "message": "What time is it?", "sequence": 0, "turnId": "turn_2" }),
            ),
            ev(
                "message.completed",
                json!({ "message": "It is noon.", "sequence": 0, "stepIndex": 0, "turnId": "turn_2" }),
            ),
        ],
    );
    assert_eq!(data.messages.last().unwrap().id, "turn_2:assistant");
    assert_match(
        &find_tool_part(&data, "call_1"),
        &json!({ "state": "approval-requested" }),
    );

    let before_submission = messages_json(&data);
    let data = default_message_reducer().reduce(
        data,
        &responded(json!([{ "optionId": "approve", "requestId": "approval_1" }])),
    );
    assert_eq!(messages_json(&data), before_submission);
    let data = reduce_server_events(
        data,
        vec![ev(
            "input.resolved",
            json!({
                "resolutions": [{"kind":"tool-approval", "outcome":"approved", "requestId":"approval_1",
                    "response":{"optionId":"approve", "requestId":"approval_1"}}],
                "sequence":0, "stepIndex":0, "turnId":"turn_1"
            }),
        )],
    );
    assert_eq!(data.messages.last().unwrap().id, "turn_2:assistant");
    assert_match(
        &find_tool_part(&data, "call_1"),
        &json!({ "state": "approval-responded" }),
    );
}

#[test]
fn projects_authoritative_input_resolutions_from_replayed_server_events() {
    let data = reduce_server_events(
        initial(),
        vec![
            approval_request("call_1", "cancel", "turn_1"),
            ev(
                "input.resolved",
                json!({
                    "resolutions": [{
                        "kind": "tool-approval", "outcome": "approved", "requestId": "approval_1",
                        "response": { "optionId": "approve", "requestId": "approval_1" }
                    }],
                    "sequence": 0, "stepIndex": 0, "turnId": "turn_1"
                }),
            ),
        ],
    );
    assert_match(
        &find_tool_part(&data, "call_1"),
        &json!({
            "state": "approval-responded",
            "toolMetadata": { "eve": { "inputResponse": { "optionId": "approve", "requestId": "approval_1" } } },
        }),
    );
}

#[test]
fn closes_replayed_input_requests_that_resolve_without_a_response() {
    let question = |id: &str, prompt: &str| {
        json!({
            "action": { "callId": id, "input": { "prompt": prompt }, "kind": "tool-call", "toolName": "ask_question" },
            "allowFreeform": true,
            "display": "text",
            "kind": "question",
            "prompt": prompt,
            "requestId": id,
        })
    };
    let data = reduce_server_events(
        initial(),
        vec![
            ev(
                "input.requested",
                json!({
                    "requests": [question("question_1", "Which environment?"), question("question_2", "Which region?")],
                    "sequence": 0, "stepIndex": 0, "turnId": "turn_1"
                }),
            ),
            ev(
                "input.resolved",
                json!({
                    "resolutions": [{ "kind": "question", "outcome": "ignored", "requestId": "question_1" }],
                    "sequence": 0, "stepIndex": 0, "turnId": "turn_1"
                }),
            ),
        ],
    );
    assert_match(
        &find_tool_part(&data, "question_1"),
        &json!({ "output": { "status": "ignored" }, "state": "output-available" }),
    );
    assert_match(
        &find_tool_part(&data, "question_2"),
        &json!({ "state": "approval-requested" }),
    );
}

#[test]
fn marks_input_requests_as_responded_only_after_authoritative_resolution() {
    let data = reduce_server_events(
        initial(),
        vec![approval_request("call_1", "deny", "turn_1")],
    );
    let before_submission = messages_json(&data);
    let data = default_message_reducer().reduce(
        data,
        &responded(json!([{ "optionId": "deny", "requestId": "approval_1" }])),
    );
    assert_eq!(messages_json(&data), before_submission);
    let data = reduce_server_events(
        data,
        vec![ev(
            "input.resolved",
            json!({
                "resolutions": [{"kind":"tool-approval", "outcome":"denied", "requestId":"approval_1",
                    "response":{"optionId":"deny", "requestId":"approval_1"}}],
                "sequence":0, "stepIndex":0, "turnId":"turn_1"
            }),
        )],
    );
    let mut metadata = approval_tool_metadata("deny");
    metadata["eve"]["inputResponse"] = json!({ "optionId": "deny", "requestId": "approval_1" });
    assert_eq!(
        messages_json(&data),
        json!([{
            "id": "turn_1:assistant",
            "metadata": { "status": "streaming", "turnId": "turn_1" },
            "parts": [
                { "type": "step-start" },
                {
                    "approval": { "id": "approval_1" },
                    "input": { "command": "pwd" },
                    "state": "approval-responded",
                    "stepIndex": 0,
                    "toolCallId": "call_1",
                    "toolMetadata": metadata,
                    "toolName": "bash",
                    "type": "dynamic-tool",
                },
            ],
            "role": "assistant",
        }])
    );
}

#[test]
fn merges_resumed_approval_results_back_into_the_requested_tool_part() {
    let request = ev(
        "input.requested",
        json!({
            "requests": [{
                "action": { "callId": "call_1", "input": { "command": "echo 1" }, "kind": "tool-call", "toolName": "bash" },
                "display": "confirmation",
                "kind": "tool-approval",
                "options": [
                    { "id": "approve", "label": "Yes", "style": "primary" },
                    { "id": "deny", "label": "No", "style": "danger" }
                ],
                "prompt": "Approve tool call: bash",
                "requestId": "approval_1"
            }],
            "sequence": 0, "stepIndex": 0, "turnId": "turn_0"
        }),
    );
    let data = reduce_server_events(initial(), vec![request]);
    let data = default_message_reducer().reduce(
        data,
        &responded(json!([{ "optionId": "approve", "requestId": "approval_1" }])),
    );
    let data = reduce_server_events(
        data,
        vec![
            ev(
                "step.started",
                json!({ "modelId": "openai/gpt-5.5", "sequence": 1, "stepIndex": 0, "turnId": "turn_1" }),
            ),
            ev(
                "action.result",
                json!({
                    "result": { "callId": "call_1", "kind": "tool-result", "output": "1", "toolName": "bash" },
                    "sequence": 1, "stepIndex": 0, "turnId": "turn_1"
                }),
            ),
        ],
    );
    let shape: Vec<Value> = messages_json(&data)
        .as_array()
        .unwrap()
        .iter()
        .map(|m| {
            json!([
                m["id"],
                m["parts"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|p| p["type"].clone())
                    .collect::<Vec<_>>()
            ])
        })
        .collect();
    assert_eq!(
        Value::Array(shape),
        json!([
            ["turn_0:assistant", ["step-start", "dynamic-tool"]],
            ["turn_1:assistant", ["step-start"]],
        ])
    );
    let tool_parts: Vec<Value> = data
        .messages
        .iter()
        .flat_map(|m| &m.parts)
        .filter(|p| matches!(p, EveMessagePart::DynamicTool(_)))
        .map(part_json)
        .collect();
    assert_eq!(tool_parts.len(), 1);
    assert_match(
        &tool_parts[0],
        &json!({
            "approval": { "approved": true, "id": "approval_1" },
            "input": { "command": "echo 1" },
            "output": "1",
            "state": "output-available",
            "toolCallId": "call_1",
            "toolMetadata": {
                "eve": {
                    "inputRequest": { "prompt": "Approve tool call: bash", "requestId": "approval_1" },
                    "kind": "tool-call",
                    "name": "bash",
                },
            },
            "toolName": "bash",
            "type": "dynamic-tool",
        }),
    );
    assert!(
        tool_parts[0]["toolMetadata"]["eve"]
            .get("inputResponse")
            .is_none()
    );
}

#[test]
fn keeps_text_from_separate_steps_as_separate_parts() {
    let data = reduce_server_events(
        initial(),
        vec![
            ev(
                "message.completed",
                json!({ "message": "First step.", "sequence": 0, "stepIndex": 0, "turnId": "turn_1" }),
            ),
            ev(
                "message.completed",
                json!({ "message": "Second step.", "sequence": 1, "stepIndex": 1, "turnId": "turn_1" }),
            ),
        ],
    );
    assert_eq!(
        messages_json(&data),
        json!([{
            "id": "turn_1:assistant",
            "metadata": { "status": "complete", "turnId": "turn_1" },
            "parts": [
                { "type": "step-start" },
                { "state": "done", "stepIndex": 0, "text": "First step.", "type": "text" },
                { "type": "step-start" },
                { "state": "done", "stepIndex": 1, "text": "Second step.", "type": "text" },
            ],
            "role": "assistant",
        }])
    );
}

#[test]
fn keeps_multiple_text_runs_within_a_single_step_as_separate_parts() {
    let data = reduce_server_events(
        initial(),
        vec![
            ev(
                "message.appended",
                json!({ "messageDelta": "Checking Vienna", "sequence": 0, "stepIndex": 0, "turnId": "turn_0" }),
            ),
            ev(
                "message.completed",
                json!({ "finishReason": "tool-calls", "message": "Checking Vienna first.", "sequence": 1, "stepIndex": 0, "turnId": "turn_0" }),
            ),
            ev(
                "actions.requested",
                json!({
                    "actions": [{ "callId": "call_1", "input": { "city": "Vienna" }, "kind": "tool-call", "toolName": "get_weather" }],
                    "sequence": 2, "stepIndex": 0, "turnId": "turn_0"
                }),
            ),
            ev(
                "message.appended",
                json!({ "messageDelta": "Now Berlin", "sequence": 3, "stepIndex": 0, "turnId": "turn_0" }),
            ),
            ev(
                "message.completed",
                json!({ "message": "Now checking Berlin.", "sequence": 4, "stepIndex": 0, "turnId": "turn_0" }),
            ),
        ],
    );
    let assistant = data
        .messages
        .iter()
        .find(|m| m.id == "turn_0:assistant")
        .unwrap();
    let runs: Vec<String> = assistant
        .parts
        .iter()
        .filter_map(|p| match p {
            EveMessagePart::Text { text, .. } => Some(text.clone()),
            EveMessagePart::DynamicTool(t) => Some(format!("tool:{}", t.tool_call_id)),
            _ => None,
        })
        .collect();
    assert_eq!(
        runs,
        [
            "Checking Vienna first.",
            "tool:call_1",
            "Now checking Berlin."
        ]
    );
}

#[test]
fn finalizes_partial_streamed_message_and_reasoning_when_the_turn_is_cancelled() {
    let data = reduce_server_events(
        initial(),
        vec![
            ev(
                "reasoning.appended",
                json!({ "reasoningDelta": "Thinking", "sequence": 0, "stepIndex": 0, "turnId": "turn_1" }),
            ),
            ev(
                "message.appended",
                json!({ "messageDelta": "Partial", "sequence": 1, "stepIndex": 0, "turnId": "turn_1" }),
            ),
            ev(
                "turn.cancelled",
                json!({ "sequence": 2, "turnId": "turn_1" }),
            ),
        ],
    );
    assert_eq!(
        messages_json(&data),
        json!([{
            "id": "turn_1:assistant",
            "metadata": { "status": "complete", "turnId": "turn_1" },
            "parts": [
                { "type": "step-start" },
                { "state": "done", "stepIndex": 0, "text": "Thinking", "type": "reasoning" },
                { "state": "done", "stepIndex": 0, "text": "Partial", "type": "text" },
            ],
            "role": "assistant",
        }])
    );
}

#[test]
fn removes_streamed_text_for_a_null_message_completion() {
    let data = reduce_server_events(
        initial(),
        vec![
            ev(
                "message.completed",
                json!({ "message": "Earlier step.", "sequence": 0, "stepIndex": 0, "turnId": "turn_1" }),
            ),
            ev(
                "message.appended",
                json!({ "messageDelta": "<eve-empty-delivery/>", "sequence": 1, "stepIndex": 1, "turnId": "turn_1" }),
            ),
            ev(
                "message.completed",
                json!({ "message": null, "sequence": 1, "stepIndex": 1, "turnId": "turn_1" }),
            ),
        ],
    );
    assert_eq!(
        first_parts(&data),
        json!([
            { "type": "step-start" },
            { "state": "done", "stepIndex": 0, "text": "Earlier step.", "type": "text" },
            { "type": "step-start" },
        ])
    );
}

fn with_delivery_ids(mut event: StreamEvent, ids: &[&str]) -> StreamEvent {
    if let Some(meta) = event.meta.as_mut() {
        meta.delivery_ids = Some(ids.iter().map(|id| id.to_string()).collect());
    }
    event
}

#[test]
fn preserves_separate_participant_messages_received_within_one_turn() {
    let reducer = default_message_reducer();
    let events: Vec<StreamEvent> = stamp_test_events(vec![
        ev(
            "message.received",
            json!({ "message": "test message", "sequence": 0, "turnId": "turn_1" }),
        ),
        ev(
            "message.received",
            json!({ "message": "a", "sequence": 1, "turnId": "turn_1" }),
        ),
    ])
    .into_iter()
    .enumerate()
    .map(|(index, event)| with_delivery_ids(event, &[&format!("delivery_{index}")]))
    .collect();
    let reduce = || {
        events.iter().fold(reducer.initial(), |data, event| {
            reducer.reduce(data, &EveAgentReducerEvent::Server(event.clone()))
        })
    };
    let data = reduce();
    let ids: Vec<String> = data.messages.iter().map(|m| m.id.clone()).collect();
    let expected: Vec<String> = events
        .iter()
        .map(|e| format!("{}:user", e.id().unwrap()))
        .collect();
    assert_eq!(ids, expected);
    let parts: Vec<Value> = messages_json(&data)
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["parts"].clone())
        .collect();
    assert_eq!(
        parts,
        vec![
            json!([{ "state": "done", "text": "test message", "type": "text" }]),
            json!([{ "state": "done", "text": "a", "type": "text" }]),
        ]
    );
    let again: Vec<String> = reduce().messages.iter().map(|m| m.id.clone()).collect();
    assert_eq!(again, ids);
}

#[test]
fn projects_one_bubble_for_one_coalesced_participant_event() {
    let reducer = default_message_reducer();
    let event = with_delivery_ids(
        stamp_test_events(vec![ev(
            "message.received",
            json!({ "message": "first\n\nsecond", "sequence": 0, "turnId": "turn_1" }),
        )])
        .remove(0),
        &["delivery_1", "delivery_2"],
    );
    let data = reducer.reduce(reducer.initial(), &EveAgentReducerEvent::Server(event));
    assert_eq!(data.messages.len(), 1);
    assert_eq!(
        first_parts(&data),
        json!([{ "state": "done", "text": "first\n\nsecond", "type": "text" }])
    );
}

#[test]
fn uses_a_stable_fallback_id_for_legacy_received_events() {
    let reducer = default_message_reducer();
    let event = StreamEvent {
        body: ev(
            "message.received",
            json!({ "message": "legacy", "sequence": 2, "turnId": "turn_1" }),
        ),
        meta: Some(EventMeta {
            at: "2026-07-27T18:04:11.912Z".into(),
            id: None,
            delivery_ids: None,
        }),
    };
    let data = reducer.reduce(reducer.initial(), &EveAgentReducerEvent::Server(event));
    assert_eq!(data.messages[0].id, "turn_1:2:user");
}

#[test]
fn does_not_project_framework_authored_task_input() {
    let reducer = default_message_reducer();
    let event = stamp_test_events(vec![ev(
        "message.received",
        json!({ "kind": "execution.background_task", "message": "Task completed", "sequence": 1, "turnId": "turn_1" }),
    )])
    .remove(0);
    let data = reducer.reduce(reducer.initial(), &EveAgentReducerEvent::Server(event));
    assert!(data.messages.is_empty());
}

#[test]
fn projects_structured_file_parts_from_message_received_onto_the_user_message() {
    let data = reduce_server_events(
        initial(),
        vec![ev(
            "message.received",
            json!({
                "message": "describe this\n[file: report.pdf (application/pdf)]",
                "parts": [
                    { "text": "describe this", "type": "text" },
                    { "filename": "report.pdf", "mediaType": "application/pdf", "size": 4, "type": "file", "url": "https://files.example.com/report.pdf" },
                ],
                "sequence": 1,
                "turnId": "turn_1",
            }),
        )],
    );
    let user = messages_json(&data)
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["role"] == "user")
        .cloned()
        .unwrap();
    assert_eq!(
        user["parts"],
        json!([
            { "state": "done", "text": "describe this", "type": "text" },
            { "filename": "report.pdf", "mediaType": "application/pdf", "size": 4, "type": "file", "url": "https://files.example.com/report.pdf" },
        ])
    );
}

#[test]
fn falls_back_to_a_single_text_part_when_message_received_omits_parts() {
    let data = reduce_server_events(
        initial(),
        vec![ev(
            "message.received",
            json!({ "message": "hello there", "sequence": 1, "turnId": "turn_1" }),
        )],
    );
    let user = messages_json(&data)
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["role"] == "user")
        .cloned()
        .unwrap();
    assert_eq!(
        user["parts"],
        json!([{ "state": "done", "text": "hello there", "type": "text" }])
    );
}

// Eve #3762 contrasts with the retained pre-port submission-acceptance tests above.
fn response_lifecycle_request(kind: &str, request_id: &str, call_id: &str) -> StreamEventBody {
    ev(
        "input.requested",
        json!({
            "requests":[{
                "action":{"callId":call_id,"input":{},"kind":"tool-call","toolName":if kind == "tool-approval" {"bash"} else {"ask_question"}},
                "kind":kind,"prompt":"Choose an option","requestId":request_id,
                "options":[{"id":"approve","label":"Approve"},{"id":"cancel","label":"Cancel"}],
                "allowFreeform":true
            }],"sequence":0,"stepIndex":0,"turnId":"turn-response-lifecycle"
        }),
    )
}

#[test]
fn eve_3762_submitting_an_answer_does_not_accept_an_approval_question_or_session_limit() {
    for kind in ["tool-approval", "question", "session-limit"] {
        let before = reduce_server_events(
            initial(),
            vec![response_lifecycle_request(
                kind,
                "request-3762",
                "call-3762",
            )],
        );
        let submitted = default_message_reducer().reduce(
            before.clone(),
            &responded(json!([{
                "requestId":"request-3762","optionId":"approve","text":"first answer"
            }])),
        );
        assert_eq!(
            submitted, before,
            "{kind}: submission is not authoritative acceptance"
        );
        let part = find_tool_part(&submitted, "call-3762");
        assert_eq!(
            part["state"], "approval-requested",
            "{kind} remains actionable"
        );
        assert!(
            part["toolMetadata"]["eve"].get("inputResponse").is_none(),
            "{kind} has no server-accepted answer yet"
        );
        let response =
            json!({"requestId":"request-3762","optionId":"approve","text":"first answer"});
        let accepted = ev(
            "input.resolved",
            json!({"resolutions":[{
            "kind":kind,"outcome":if kind == "tool-approval" { "approved" } else { "answered" },
            "requestId":"request-3762","response":response
        }],"sequence":0,"stepIndex":0,"turnId":"turn-response-lifecycle"}),
        );
        let confirmed = reduce_server_events(submitted, vec![accepted.clone()]);
        let part = find_tool_part(&confirmed, "call-3762");
        assert_eq!(
            part["state"], "approval-responded",
            "{kind} accepts only the server decision"
        );
        assert_eq!(part["toolMetadata"]["eve"]["inputResponse"], response);
        assert_eq!(
            confirmed,
            reduce_server_events(
                initial(),
                vec![
                    response_lifecycle_request(kind, "request-3762", "call-3762"),
                    accepted
                ]
            ),
            "{kind} live and replayed acceptance agree"
        );
    }
}

#[test]
fn eve_3762_a_refused_candidate_keeps_the_submitted_approval_answerable() {
    for outcome in ["rejected", "failed", "timed-out", "stale"] {
        let before = reduce_server_events(
            initial(),
            vec![response_lifecycle_request(
                "tool-approval",
                "request-3762",
                "call-3762",
            )],
        );
        let submitted = default_message_reducer().reduce(
            before.clone(),
            &responded(json!([{
                "requestId":"request-3762","optionId":"approve"
            }])),
        );
        let refused = reduce_server_events(
            submitted,
            vec![ev(
                "approval.candidate",
                json!({
                    "candidateId":"candidate-3762","outcome":outcome,"requestId":"request-3762",
                    "responderPrincipalId":"alice","reason":"Please try again.","sequence":0,"stepIndex":0,"turnId":"turn-response-lifecycle"
                }),
            )],
        );
        assert_eq!(
            refused, before,
            "{outcome} cannot finalize the approval card"
        );
        let accepted = reduce_server_events(
            refused,
            vec![ev(
                "approval.settled",
                json!({
                    "outcome":"approved","requestId":"request-3762","responderPrincipalId":"alice",
                    "sequence":0,"stepIndex":0,"turnId":"turn-response-lifecycle"
                }),
            )],
        );
        assert_eq!(
            find_tool_part(&accepted, "call-3762")["state"],
            "approval-responded"
        );
    }
}

#[test]
fn eve_3762_authoritative_response_settlement_retires_only_its_matching_request() {
    for terminal in ["input.resolved", "approval.settled"] {
        let pending = vec![
            response_lifecycle_request("tool-approval", "request-3762", "call-3762"),
            response_lifecycle_request("tool-approval", "other-request", "other-call"),
        ];
        let before = reduce_server_events(initial(), pending.clone());
        let accepted = if terminal == "input.resolved" {
            ev(
                terminal,
                json!({"resolutions":[{
                "kind":"tool-approval","outcome":"approved","requestId":"request-3762",
                "response":{"requestId":"request-3762","optionId":"approve"}
            }],"sequence":0,"stepIndex":0,"turnId":"turn-response-lifecycle"}),
            )
        } else {
            ev(
                terminal,
                json!({"outcome":"approved","requestId":"request-3762",
                "responderPrincipalId":"alice","sequence":0,"stepIndex":0,"turnId":"turn-response-lifecycle"}),
            )
        };
        let mut replay_events = pending;
        replay_events.push(accepted.clone());
        let live = reduce_server_events(before, vec![accepted]);
        assert_eq!(
            find_tool_part(&live, "call-3762")["state"],
            "approval-responded",
            "{terminal} accepts the matching answer"
        );
        assert_eq!(
            find_tool_part(&live, "other-call")["state"],
            "approval-requested",
            "{terminal} preserves a sibling request"
        );
        assert_eq!(
            live,
            reduce_server_events(initial(), replay_events),
            "{terminal} replay and live projection agree"
        );
    }
}
