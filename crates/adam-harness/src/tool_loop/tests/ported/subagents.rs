//! `harness/tool-loop.test.ts` declared-subagent cases: a delegation tool is a workflow-backed
//! tool (`workflowId`, no `execute`) that the harness turns into a pending workflow task instead
//! of running inline. eve's `createDelegationToolMap` is [`delegation_tool_map`].

use super::*;
use crate::coordination::get_pending_coordination_batch;

/// eve's `createDelegationToolMap`: an inline `add` and a declared `delegate` subagent tool.
fn delegation_tool_map() -> HarnessToolMap {
    let mut add = inline_tool("add", json!("42"));
    add.description = "Adds numbers".into();
    add.input_schema = object(json!({ "type": "object" }));
    let mut delegate = HarnessToolDefinition::new(
        "delegate",
        "Delegate to a subagent.",
        object(json!({ "type": "object" })),
    );
    delegate.workflow_id = Some("workflow//./agent/subagents/researcher//execute".into());
    tool_map(vec![add, delegate])
}

fn delegated_session() -> HarnessSession {
    let mut session = test_session();
    session.root_session_id = Some("root-session".into());
    session
}

#[tokio::test]
async fn keeps_declared_subagent_tools_visible_in_delegated_sessions() {
    let model = ScriptedModel::new(|_, _| Ok(reply("Hello!", FinishReason::Stop)));
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        delegation_tool_map(),
        &model,
        &EventCollector::new(),
    ));

    harness
        .run_step(delegated_session(), Some(user_input("Hi")))
        .await
        .unwrap();

    let requests = model.requests.lock();
    let names: Vec<&str> = requests[0].tools.iter().map(|tool| tool.name()).collect();
    assert!(names.contains(&"add"), "{names:?}");
    assert!(names.contains(&"delegate"), "{names:?}");
}

#[tokio::test]
async fn publishes_declared_subagent_calls_from_nested_sessions() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, _| {
        Ok(vec![
            tool_call(
                "call-1",
                "delegate",
                json!({ "message": "delegate from child" }),
            ),
            finish(FinishReason::ToolCalls, usage(1, 1)),
        ])
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        delegation_tool_map(),
        &model,
        &collector,
    ));

    let result = harness
        .run_step(delegated_session(), Some(user_input("Hi")))
        .await
        .unwrap();

    let requested = event_json(&collector, "actions.requested");
    let actions = requested["data"]["actions"].as_array().unwrap();
    assert_eq!(actions.len(), 1, "{actions:?}");
    assert_eq!(actions[0]["callId"], json!("call-1"));
    assert_eq!(
        actions[0]["input"],
        json!({ "message": "delegate from child" })
    );
    assert_eq!(actions[0]["kind"], json!("tool-call"));
    assert_eq!(actions[0]["toolName"], json!("delegate"));

    let batch = get_pending_coordination_batch(result.session.state.as_ref())
        .expect("a pending coordination batch");
    assert_eq!(batch.tasks.len(), 1);
    let task = serde_json::to_value(&batch.tasks[0]).unwrap();
    assert_eq!(task["callId"], json!("call-1"));
    assert_eq!(task["input"], json!({ "message": "delegate from child" }));
    assert_eq!(task["kind"], json!("workflow-task"));
    assert_eq!(task["toolName"], json!("delegate"));
}
