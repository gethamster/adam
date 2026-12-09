use super::*;
use adam_protocol::{JsonValue, UserMessageKind};
use serde_json::json;

fn call(id: &str) -> JsonValue {
    json!({"type":"tool-call","toolCallId":id,"toolName":"work","input":{}})
}
fn result(id: &str) -> JsonValue {
    json!({"type":"tool-result","toolCallId":id,"toolName":"work","output":{"type":"json","value":{"actual":true}}})
}
fn messages(parts: Vec<JsonValue>) -> Vec<ModelMessage> {
    serde_json::from_value(json!([
        {"role":"assistant","content":parts},
        {"role":"user","kind":"user","content":"What happened?"}
    ]))
    .unwrap()
}
fn request() -> adam_protocol::InputRequest {
    serde_json::from_value(
        json!({"requestId":"request-1","kind":"tool-approval","prompt":"Allow?",
        "action":{"kind":"tool-call","callId":"pending","toolName":"work","input":{}}}),
    )
    .unwrap()
}

#[test]
fn missing_and_partial_local_calls_are_repaired_once_without_mutating_actual_results() {
    for partial in [false, true] {
        let mut history = messages(vec![call("missing"), call("sibling")]);
        if partial {
            history.insert(
                1,
                serde_json::from_value(json!({"role":"tool","content":[result("sibling")]}))
                    .unwrap(),
            );
        }
        let before = history.clone();
        let repaired = repair_local_calls(&SessionHistory::from(&history), &HashSet::new());
        assert_eq!(history, before);
        let value = serde_json::to_value(&repaired.messages).unwrap();
        let results = value[1]["content"].as_array().unwrap();
        assert_eq!(results.len(), 2);
        let unknown: Vec<_> = results
            .iter()
            .filter(|part| part["output"]["type"] == "error-text")
            .collect();
        assert_eq!(unknown.len(), if partial { 1 } else { 2 });
        assert!(
            unknown
                .iter()
                .all(|part| part["output"]["value"] == UNKNOWN_OUTCOME)
        );
        assert_eq!(repaired.insertions, if partial { vec![] } else { vec![1] });
        assert_eq!(
            repair_local_calls(&repaired.messages, &HashSet::new()).messages,
            repaired.messages
        );
    }
}

#[test]
fn any_result_provider_marker_approval_or_repeated_id_protects_the_original_history() {
    for kind in [
        "provider",
        "inline",
        "approval",
        "duplicate",
        "earlier",
        "late",
    ] {
        let mut parts = vec![call("protected")];
        match kind {
            "provider" => parts[0]["providerExecuted"] = json!(true),
            "inline" => parts.push(result("protected")),
            "approval" => parts.push(json!({
                "type":"tool-approval-request", "toolCallId":"protected", "approvalId":"approval-1"
            })),
            "duplicate" => parts.push(call("protected")),
            _ => {}
        }
        let mut history = messages(parts);
        if matches!(kind, "earlier" | "late") {
            let actual =
                serde_json::from_value(json!({"role":"tool","content":[result("protected")]}))
                    .unwrap();
            if kind == "earlier" {
                history.insert(0, actual);
            } else {
                history.push(actual);
            }
        }
        let repaired = repair_local_calls(&SessionHistory::from(&history), &HashSet::new());
        assert_eq!(repaired.messages, history, "{kind}");
        assert!(repaired.insertions.is_empty());
    }
}

#[test]
fn native_pending_resolved_workflow_and_agent_owners_are_protected_and_malformed_state_fails_closed()
 {
    use crate::handles::store::{AgentIdentity, AgentOperation, AgentStartTarget, write_handles};
    use adam_tasks::workflow_tool_runs::{
        BlockingWorkflowToolRun, WorkflowToolRunAddress, WorkflowToolRunOrigin,
        register_workflow_tool_run,
    };
    let mut session = HarnessSession::default();
    session = session.with_state_entry(
        PENDING_INPUT_BATCHES_KEY,
        json!([{"requests":[request()],"responseMessages":[]}]),
    );
    let state = register_workflow_tool_run(
        session.state.as_ref(),
        BlockingWorkflowToolRun {
            call_id: "workflow".into(),
            tool_name: "work".into(),
            origin: WorkflowToolRunOrigin {
                turn_id: "turn-1".into(),
                step_index: 0,
                extra: Default::default(),
            },
            address: WorkflowToolRunAddress {
                run_id: "run-workflow".into(),
                hook_token: "workflow-hook".into(),
                extra: Default::default(),
            },
            extra: Default::default(),
        }
        .into(),
    )
    .unwrap();
    session = session.with_state(state);
    session = write_handles(
        &session,
        vec![AgentHandle::Starting {
            identity: AgentIdentity {
                id: "ag_worker:operation".into(),
                name: "worker".into(),
                node_id: "worker".into(),
            },
            operation: AgentOperation::Start {
                id: "operation".into(),
                call_id: "agent".into(),
                parent_turn_id: "turn-1".into(),
            },
            target: AgentStartTarget::Local {
                continuation_token: "child-token".into(),
            },
        }],
    )
    .unwrap();
    let mut resolved = crate::input_request_resolution::build_resolved_input_batch(
        Some(&crate::pending_input_batches::PendingInputBatchEvent {
            sequence: 1,
            step_index: 0,
            turn_id: "turn-1".into(),
        }),
        &[request()],
        &[],
    )
    .unwrap();
    resolved.inputs[0].request.action.call_id = "resolved".into();
    let owners = protected_owner_calls(&session, &[resolved]).unwrap();
    for id in ["pending", "workflow", "agent", "resolved"] {
        assert!(owners.contains(id));
    }
    let history = messages(
        ["pending", "workflow", "agent", "resolved"]
            .map(call)
            .to_vec(),
    );
    assert_eq!(
        repair_local_calls(&SessionHistory::from(&history), &owners).messages,
        history
    );
    let legacy = HarnessSession::default().with_state_entry(
        LEGACY_PENDING_INPUT_BATCH_KEY,
        json!({"requests":[request()],"responseMessages":[]}),
    );
    assert!(
        protected_owner_calls(&legacy, &[])
            .unwrap()
            .contains("pending")
    );
    let invalid_legacy = legacy.with_state_entry(LEGACY_PENDING_INPUT_BATCH_KEY, json!([]));
    assert!(repair_tool_history(&history, false, &invalid_legacy, &[]).is_err());

    for raw in [
        JsonValue::Null,
        json!({}),
        json!([null]),
        json!([{"requests":[]}]),
    ] {
        let invalid = session.with_state_entry(PENDING_INPUT_BATCHES_KEY, raw);
        assert!(repair_tool_history(&history, false, &invalid, &[]).is_err());
    }
    for key in [
        crate::handles::store::AGENT_HANDLES_STATE_KEY,
        adam_tasks::workflow_tool_runs::WORKFLOW_TOOL_RUNS_STATE_KEY,
    ] {
        let invalid = HarnessSession::default().with_state_entry(key, json!({"invalid":true}));
        assert!(repair_tool_history(&history, false, &invalid, &[]).is_err());
    }
}

#[test]
fn composed_provider_then_local_insertions_preserve_private_admitted_input_positions() {
    let mut server = call("server");
    server["providerExecuted"] = json!(true);
    let history: Vec<ModelMessage> = serde_json::from_value(json!([
        {"role":"assistant","content":[call("orphan")]},
        {"role":"user","kind":"user","content":"Old question"},
        {"role":"assistant","content":[server,call("second-orphan")]},
        {"role":"user","kind":"user","content":"Sensitive current request"}
    ]))
    .unwrap();
    let session = HarnessSession {
        history: history.clone().into(),
        ..Default::default()
    };
    let session = crate::turn_input::admit(&session, "turn-1", 3, &history[3..]);
    let repaired = repair_tool_history(&history, false, &session, &[]).unwrap();
    assert_eq!(
        repaired.insertions,
        vec![3, 1],
        "chronological operations, not sorted original indices"
    );
    let session =
        crate::turn_input::inserted(&session, &repaired.insertions).with_history(repaired.messages);
    let restored: HarnessSession =
        serde_json::from_value(serde_json::to_value(session).unwrap()).unwrap();
    let refused = crate::turn_input::without_refused_input(&restored, "turn-1");
    let text = serde_json::to_string(&refused.history).unwrap();
    assert!(!text.contains("Sensitive current request"));
    assert!(text.contains("Old question"));
    assert_eq!(text.matches("execution outcome is unknown").count(), 3);
    assert!(refused.history.iter().any(|message| matches!(
        message,
        ModelMessage::User {
            kind: Some(UserMessageKind::ContextInstruction),
            ..
        }
    )));
}
