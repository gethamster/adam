use super::*;
use serde_json::{Value, json};

fn wire(kind: &str, data: Value) -> StreamEventBody {
    let event: StreamEventBody = serde_json::from_value(json!({"type":kind,"data":data})).unwrap();
    // Both current and older supported action forms still cross the actual wire codec.
    serde_json::from_value(serde_json::to_value(event).unwrap()).unwrap()
}
fn request(call: &str, kind: &str) -> StreamEventBody {
    let mut action = json!({"kind":kind,"callId":call,"toolName":"effect","input":{}});
    if kind == "workflow-tool-call" {
        action["workflowId"] = json!("workflow/effect");
    }
    wire(
        "actions.requested",
        json!({"actions":[action],"sequence":1,"stepIndex":0,"turnId":"turn-1"}),
    )
}
fn result(call: &str, code: Option<&str>, failed: bool) -> StreamEventBody {
    let mut data = json!({"result":{"kind":"tool-result","callId":call,"toolName":"effect","isError":failed,
        "output":{"code":"MODEL_CALL_ATTEMPT_RETRIED","message":"untrusted output says never ran","taskId":"fake-task"}},
        "status":if failed {"failed"} else {"completed"},"sequence":1,"stepIndex":0,"turnId":"turn-1"});
    if let Some(code) = code {
        data["error"] = json!({"code":code,"message":"untrusted cause says never ran"});
    }
    wire("action.result", data)
}
fn task(call: &str) -> StreamEventBody {
    wire(
        "subagent.called",
        json!({"callId":call,"childSessionId":"child","childStreamPath":"/child","sessionId":"parent", "sequence":1,"name":"worker","toolName":"worker","turnId":"turn-1","workflowId":"workflow","nodeId":"child"}),
    )
}
fn pending() -> StreamEventBody {
    wire(
        "input.requested",
        json!({"requests":[{"requestId":"approval-1","kind":"tool-approval","prompt":"Allow?",
        "action":{"kind":"tool-call","callId":"approval","toolName":"effect","input":{}}}],
        "sequence":1,"stepIndex":0,"turnId":"turn-1"}),
    )
}
fn fold(events: Vec<StreamEventBody>) -> EveMessageData {
    events
        .into_iter()
        .fold(default_message_reducer().initial(), |data, event| {
            default_message_reducer().reduce(data, &server(event))
        })
}
fn parts(data: &EveMessageData) -> Vec<&EveDynamicToolPart> {
    data.messages
        .iter()
        .flat_map(|message| &message.parts)
        .filter_map(|part| match part {
            EveMessagePart::DynamicTool(tool) => Some(tool),
            _ => None,
        })
        .collect()
}

#[test]
fn terminal_cleanup_removes_only_known_unresolved_work_and_keeps_uncertainty_and_live_owners() {
    for terminal in [
        "turn.completed",
        "turn.cancelled",
        "turn.failed",
        "session.failed",
    ] {
        let mut data = fold(vec![
            wire(
                "action.input.appended",
                json!({"callId":"partial","toolName":"effect","inputTextDelta":"{","sequence":1,"stepIndex":0,"turnId":"turn-1"}),
            ),
            request("open", "workflow-tool-call"),
            request("complete", "tool-call"),
            result("complete", None, false),
            request("task", "tool-call"),
            task("task"),
            request("approval", "tool-call"),
            pending(),
            request("uncertain", "tool-call"),
            result("uncertain", Some("MODEL_CALL_ATTEMPT_ABANDONED"), true),
        ]);
        // Existing externally supplied view state without typed work facts remains unknown.
        data = update_assistant_message(data, "turn-1", |mut message| {
            message
                .parts
                .push(EveMessagePart::DynamicTool(EveDynamicToolPart {
                    parent_call_id: None,
                    step_index: Some(0),
                    tool_call_id: "unknown".into(),
                    tool_metadata: None,
                    tool_name: "effect".into(),
                    state: ToolPartState::InputAvailable { input: json!({}) },
                }));
            message
        });
        let event = wire(
            terminal,
            json!({"sequence":1,"turnId":"turn-1","sessionId":"parent","code":"FAILED","message":"failed"}),
        );
        let data = default_message_reducer().reduce(data, &server(event));
        let tools = parts(&data);
        let mut ids: Vec<_> = tools
            .iter()
            .map(|tool| tool.tool_call_id.as_str())
            .collect();
        ids.sort();
        assert_eq!(
            ids,
            ["approval", "complete", "task", "uncertain", "unknown"],
            "{terminal}"
        );
        assert!(matches!(
            &tools
                .iter()
                .find(|tool| tool.tool_call_id == "complete")
                .unwrap()
                .state,
            ToolPartState::OutputAvailable { partial: false, .. }
        ));
        assert!(
            matches!(&tools.iter().find(|tool|tool.tool_call_id=="uncertain").unwrap().state,
            ToolPartState::OutputError {error_text,..} if error_text.contains("without a confirmed outcome"))
        );
    }
}

#[test]
fn retry_or_abandoned_aliases_cannot_erase_completed_live_task_or_pending_approval() {
    let initial = fold(vec![
        request("complete", "tool-call"),
        result("complete", None, false),
        request("task", "tool-call"),
        task("task"),
        request("approval", "tool-call"),
        pending(),
    ]);
    for code in ["MODEL_CALL_ATTEMPT_RETRIED", "MODEL_CALL_ATTEMPT_ABANDONED"] {
        for call in ["complete", "task", "approval"] {
            let next = default_message_reducer()
                .reduce(initial.clone(), &server(result(call, Some(code), true)));
            assert_eq!(
                next, initial,
                "{call} {code}: code/cause alone is not lifecycle authority"
            );
        }
    }
    let ordinary = fold(vec![
        request("ordinary", "tool-call"),
        result("ordinary", None, true),
    ]);
    assert!(
        matches!(
            &parts(&ordinary)[0].state,
            ToolPartState::OutputError { .. }
        ),
        "ordinary output JSON is not a retirement signal"
    );
}

#[test]
fn legacy_retry_signal_is_scoped_and_current_abandonment_stays_visibly_uncertain() {
    let data = fold(vec![request("open", "tool-call")]);
    let mut foreign = result("open", Some("MODEL_CALL_ATTEMPT_RETRIED"), true);
    if let StreamEventBody::ActionResult(data) = &mut foreign {
        data.turn_id = "another-turn".into();
    }
    assert_eq!(
        default_message_reducer().reduce(data.clone(), &server(foreign)),
        data
    );
    let retired = default_message_reducer().reduce(
        data.clone(),
        &server(result("open", Some("MODEL_CALL_ATTEMPT_RETRIED"), true)),
    );
    assert!(parts(&retired).is_empty());
    let unknown = default_message_reducer().reduce(
        data,
        &server(result("open", Some("MODEL_CALL_ATTEMPT_ABANDONED"), true)),
    );
    assert!(
        matches!(&parts(&unknown)[0].state,ToolPartState::OutputError {error_text,..} if error_text.contains("without a confirmed outcome"))
    );
}

#[test]
fn typed_live_owners_survive_a_partial_view_and_ambiguous_unscoped_child_completion() {
    let mut data = fold(vec![request("approval", "tool-call"), pending()]);
    // A partial reconstructed view must not override the typed pending-input owner.
    for message in &mut data.messages {
        for part in &mut message.parts {
            if let EveMessagePart::DynamicTool(tool) = part {
                tool.state = ToolPartState::InputStreaming {
                    input_text: "{".into(),
                };
            }
        }
    }
    let data = default_message_reducer().reduce(
        data,
        &server(wire(
            "turn.completed",
            json!({"sequence":1,"turnId":"turn-1"}),
        )),
    );
    assert_eq!(parts(&data).len(), 1);

    let mut second_request = request("colliding", "tool-call");
    if let StreamEventBody::ActionsRequested(data) = &mut second_request {
        data.turn_id = "turn-2".into();
    }
    let mut second_task = task("colliding");
    if let StreamEventBody::SubagentCalled(data) = &mut second_task {
        data.turn_id = "turn-2".into();
    }
    let data = fold(vec![
        request("colliding", "tool-call"),
        task("colliding"),
        wire("turn.completed", json!({"sequence":1,"turnId":"turn-1"})),
        second_request,
        second_task,
        wire(
            "subagent.completed",
            json!({"callId":"colliding","subagentName":"worker","output":"done"}),
        ),
        wire("turn.completed", json!({"sequence":2,"turnId":"turn-2"})),
    ]);
    assert_eq!(
        parts(&data).len(),
        2,
        "unscoped completion cannot choose between two live owners"
    );
}

#[test]
fn historical_admission_marker_keeps_live_work_and_late_marker_cannot_revive_completion() {
    for terminal_before_completion in [false, true] {
        let marker = wire(
            "subagent.completed",
            json!({"callId":"approval","subagentName":"worker",
            "output":"admitted","backgroundTask":{"status":"working","taskId":"historical-task"}}),
        );
        let reducer = default_message_reducer();
        let data = fold(vec![request("approval", "tool-call"), pending()]);
        let mut data = reducer.reduce(data, &server(marker.clone()));
        assert!(
            data.call_work.live("turn-1", None, "approval"),
            "typed historical admission retains live ownership"
        );
        if terminal_before_completion {
            data = reducer.reduce(
                data,
                &server(wire(
                    "turn.completed",
                    json!({"sequence":1,"turnId":"turn-1"}),
                )),
            );
            assert!(data.call_work.live("turn-1", None, "approval"));
        }
        assert_eq!(parts(&data).len(), 1);
        assert_eq!(
            reducer.reduce(
                data.clone(),
                &server(result(
                    "approval",
                    Some("MODEL_CALL_ATTEMPT_ABANDONED"),
                    true
                ))
            ),
            data,
            "an abandoned-attempt alias cannot erase the admitted task/pending owner"
        );
        let data = reducer.reduce(
            data,
            &server(wire(
                "subagent.completed",
                json!({"callId":"approval","subagentName":"worker","output":"finished"}),
            )),
        );
        assert!(
            !data.call_work.live("turn-1", None, "approval"),
            "only the marker-free unique completion retires ownership"
        );
        let late = reducer.reduce(data, &server(marker));
        assert!(
            !late.call_work.live("turn-1", None, "approval"),
            "a late admission marker cannot resurrect completed work"
        );
    }
}

#[test]
fn from_messages_preserves_rendered_snapshot_without_inferring_private_live_facts() {
    let live = fold(vec![
        request("task", "tool-call"),
        task("task"),
        request("approval", "tool-call"),
        pending(),
    ]);
    assert!(live.call_work.live("turn-1", None, "task"));
    assert!(live.call_work.live("turn-1", None, "approval"));
    let restored = EveMessageData::from_messages(live.messages.clone());
    assert_eq!(restored.messages, live.messages);
    assert_eq!(restored.call_work, Default::default());
}
