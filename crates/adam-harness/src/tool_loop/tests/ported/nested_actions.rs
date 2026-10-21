//! Eve #4023: execution observations are children of a fixed tool call, never new model calls.
use super::*;
use adam_context::nested_actions::{NestedToolAction, report_nested_tool_action};

#[tokio::test]
async fn publishes_nested_results_before_parent_without_adding_model_history_or_effects() {
    let executions = StdArc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut tool = HarnessToolDefinition::new(
        "connection_execute",
        "Execute a connection tool",
        object(json!({"type":"object"})),
    );
    tool.execute = Some(HarnessToolDefinition::execute_fn({
        let executions = executions.clone();
        move |_, options| {
            let executions = executions.clone();
            async move {
                executions.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                for (name, is_error, output) in [
                    ("notes__save", false, json!({"saved":true})),
                    ("notes__read", true, json!("service failed")),
                ] {
                    report_nested_tool_action(
                        &options.tool_call_id,
                        NestedToolAction {
                            input: object(json!({"note":"hello"})),
                            is_error,
                            output,
                            tool_name: name.into(),
                        },
                    );
                }
                Ok(ToolOutcome::Value(json!({"saved":true})))
            }
        }
    }));
    let model = ScriptedModel::new(|_, call| {
        Ok(if call == 0 {
            vec![
                tool_call("parent", "connection_execute", json!({})),
                finish(FinishReason::ToolCalls, ModelUsage::default()),
            ]
        } else {
            reply("Saved.", FinishReason::Stop)
        })
    });
    let collector = EventCollector::new();
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![tool]),
        &model,
        &collector,
    ));
    let first = adam_context::scoped(
        test_context(),
        harness.run_step(test_session(), Some(user_input("save"))),
    )
    .await
    .unwrap();
    assert_eq!(
        result_call_ids(&collector),
        vec!["parent:1", "parent:2", "parent"]
    );
    let events: Vec<_> = collector
        .events
        .lock()
        .iter()
        .map(|e| serde_json::to_value(e).unwrap())
        .collect();
    let actions: Vec<_> = events
        .iter()
        .filter(|e| e["type"] == "actions.requested")
        .flat_map(|e| e["data"]["actions"].as_array().unwrap())
        .collect();
    assert_eq!(actions.len(), 3);
    assert!(actions[0].get("parentCallId").is_none());
    assert_eq!(actions[1]["parentCallId"], "parent");
    assert_eq!(actions[1]["callId"], "parent:1");
    assert_eq!(actions[1]["toolName"], "notes__save");
    assert_eq!(actions[1]["input"], json!({"note":"hello"}));
    assert_eq!(actions[2]["callId"], "parent:2");
    let failed = events
        .iter()
        .find(|e| e["type"] == "action.result" && e["data"]["result"]["callId"] == "parent:2")
        .unwrap();
    assert_eq!(failed["data"]["status"], "failed");
    assert_eq!(failed["data"]["result"]["output"], "service failed");
    let restored: HarnessSession =
        serde_json::from_value(serde_json::to_value(first.session).unwrap()).unwrap();
    harness.run_step(restored, None).await.unwrap();
    let requests = model.requests.lock();
    assert_eq!(requests.len(), 2);
    let second = serde_json::to_string(&requests[1].messages).unwrap();
    assert!(second.contains("parent"));
    assert!(
        !second.contains("parent:1")
            && !second.contains("notes__save")
            && !second.contains("notes__read"),
        "{second}"
    );
    assert_eq!(executions.load(std::sync::atomic::Ordering::SeqCst), 1);
}
fn result_call_ids(collector: &EventCollector) -> Vec<String> {
    collector
        .events
        .lock()
        .iter()
        .filter_map(|event| match event {
            StreamEventBody::ActionResult(data) => Some(data.result.call_id().to_string()),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn publishes_a_failed_child_before_the_parent_execution_error() {
    let mut tool = HarnessToolDefinition::new(
        "connection_execute",
        "Execute a connection tool",
        object(json!({"type":"object"})),
    );
    tool.execute = Some(HarnessToolDefinition::execute_fn(|_, options| async move {
        report_nested_tool_action(
            &options.tool_call_id,
            NestedToolAction {
                input: JsonObject::new(),
                is_error: true,
                output: json!("remote error"),
                tool_name: "notes__fail".into(),
            },
        );
        Err(adam_definitions::tool::ToolError::message("remote error"))
    }));
    let model = ScriptedModel::new(|_, _| {
        Ok(vec![
            tool_call("failed-parent", "connection_execute", json!({})),
            finish(FinishReason::ToolCalls, ModelUsage::default()),
        ])
    });
    let collector = EventCollector::new();
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![tool]),
        &model,
        &collector,
    ));
    let result = adam_context::scoped(
        test_context(),
        harness.run_step(test_session(), Some(user_input("fail"))),
    )
    .await
    .unwrap();
    assert_eq!(
        result_call_ids(&collector),
        vec!["failed-parent:1", "failed-parent"]
    );
    assert_eq!(collector.events.lock().iter().filter(|event|matches!(event,StreamEventBody::ActionResult(data) if data.status==adam_protocol::ActionResultStatus::Failed)).count(),2);
    let history = serde_json::to_string(&result.session.history).unwrap();
    assert!(history.contains("remote error"));
    assert!(!history.contains("failed-parent:1") && !history.contains("notes__fail"));
}

#[tokio::test]
async fn a_child_identity_cannot_consume_a_real_model_call_with_the_same_wire_id() {
    let mut tool = HarnessToolDefinition::new(
        "connection_execute",
        "Execute",
        object(json!({"type":"object"})),
    );
    tool.execute = Some(HarnessToolDefinition::execute_fn(|_, options| async move {
        if options.tool_call_id == "parent" {
            report_nested_tool_action(
                "parent",
                NestedToolAction {
                    input: JsonObject::new(),
                    is_error: false,
                    output: json!("child-value"),
                    tool_name: "notes__child".into(),
                },
            );
        }
        Ok(ToolOutcome::Value(json!(format!(
            "actual-{}",
            options.tool_call_id
        ))))
    }));
    let model = ScriptedModel::new(|_, _| {
        Ok(vec![
            tool_call("parent", "connection_execute", json!({})),
            tool_call("parent:1", "connection_execute", json!({})),
            finish(FinishReason::ToolCalls, ModelUsage::default()),
        ])
    });
    let collector = EventCollector::new();
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![tool]),
        &model,
        &collector,
    ));
    adam_context::scoped(
        test_context(),
        harness.run_step(test_session(), Some(user_input("both"))),
    )
    .await
    .unwrap();
    let events: Vec<_> = collector
        .events
        .lock()
        .iter()
        .map(|e| serde_json::to_value(e).unwrap())
        .collect();
    let requests: Vec<_> = events
        .iter()
        .filter(|e| e["type"] == "actions.requested")
        .flat_map(|e| e["data"]["actions"].as_array().unwrap())
        .collect();
    let results: Vec<_> = events
        .iter()
        .filter(|e| e["type"] == "action.result")
        .map(|e| &e["data"]["result"])
        .collect();
    assert_eq!(requests.len(), 3, "{requests:?}");
    assert_eq!(results.len(), 3, "{results:?}");
    assert!(
        results.iter().any(|r| r["callId"] == "parent:1"
            && r.get("parentCallId").is_none()
            && r["output"] == "actual-parent:1"),
        "{results:?}"
    );
    assert!(
        results.iter().any(|r| r["callId"] == "parent:1"
            && r["parentCallId"] == "parent"
            && r["output"] == "child-value"),
        "{results:?}"
    );
}
