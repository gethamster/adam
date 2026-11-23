//! `harness/tool-loop.test.ts` cases about what the model call is handed and the conversation
//! structured-output result: eve reads the options `ToolLoopAgent` was constructed with; here the
//! scripted model records the [`ModelRequest`] it was sent.

use super::*;
use adam_definitions::agent::Reasoning;

#[tokio::test]
async fn forwards_the_agent_reasoning_effort_to_the_model_call() {
    let model = ScriptedModel::new(|_, _| Ok(reply("Hello!", FinishReason::Stop)));
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &EventCollector::new(),
    ));
    let mut session = test_session();
    session.agent.system = "You are a test assistant.".into();
    session.agent.reasoning = Some(Reasoning::High);

    harness
        .run_step(session, Some(user_input("Think carefully")))
        .await
        .unwrap();

    assert_eq!(model.requests.lock()[0].reasoning, Some(Reasoning::High));
}

/// eve's mock hands the SDK's own `approval-1` id; adam's approval gate mints
/// `approval_<callId>`, so the request id is the one adapted value.
#[tokio::test]
async fn preserves_turn_ids_across_recreated_harness_instances_during_tool_continuation() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, index| {
        Ok(match index {
            0 => {
                let mut parts = text_parts("Let me calculate that first.");
                parts.push(tool_call("call-1", "add", json!({ "a": 1, "b": 2 })));
                parts.push(finish(FinishReason::ToolCalls, usage(1, 1)));
                parts
            }
            _ => {
                let mut parts = text_parts("Need approval before I can continue.");
                parts.push(tool_call(
                    "call-2",
                    "bash",
                    json!({ "command": "echo blocked" }),
                ));
                parts.push(finish(FinishReason::ToolCalls, usage(1, 1)));
                parts
            }
        })
    });
    let mut bash = inline_tool("bash", json!("ok"));
    bash.approval = Some(Approval::always());
    let tools = || tool_map(vec![inline_tool("add", json!("42")), bash.clone()]);
    let mut session = test_session();
    session.agent.system = "You are a test assistant.".into();

    let ctx = test_context();
    let first = adam_context::scoped(
        ctx.clone(),
        ToolLoopHarness::new(scripted_config(
            RunMode::Conversation,
            tools(),
            &model,
            &collector,
        ))
        .run_step(
            session,
            Some(user_input("Add 1 and 2, then maybe use bash.")),
        ),
    )
    .await
    .unwrap();
    assert!(first.next.is_continue(), "{:?}", first.next);

    let second = adam_context::scoped(
        ctx,
        ToolLoopHarness::new(scripted_config(
            RunMode::Conversation,
            tools(),
            &model,
            &collector,
        ))
        .run_step(first.session, None),
    )
    .await
    .unwrap();

    assert!(second.next.is_park(), "{:?}", second.next);
    let requested: Vec<JsonValue> = collector
        .events
        .lock()
        .iter()
        .filter(|event| event.event_type() == "input.requested")
        .map(|event| serde_json::to_value(event).unwrap())
        .collect();
    assert_eq!(
        requested.last().unwrap(),
        &json!({
            "data": {
                "requests": [{
                    "action": {
                        "callId": "call-2",
                        "input": { "command": "echo blocked" },
                        "kind": "tool-call",
                        "toolName": "bash",
                    },
                    "allowFreeform": false,
                    "display": "confirmation",
                    "kind": "tool-approval",
                    "options": [
                        { "id": "approve", "label": "Approve" },
                        { "id": "cancel", "label": "Cancel" },
                    ],
                    "prompt": "Approve tool call: bash",
                    "requestId": "approval_call-2",
                }],
                "sequence": 0,
                "stepIndex": 1,
                "turnId": "turn_0",
            },
            "type": "input.requested",
        })
    );
    let completed: Vec<JsonValue> = collector
        .events
        .lock()
        .iter()
        .filter(|event| event.event_type() == "turn.completed")
        .map(|event| serde_json::to_value(event).unwrap())
        .collect();
    assert!(completed.is_empty(), "the approval is still holding turn_0");
    assert_eq!(
        crate::prompt_selection::current_approval_hold(&second.session)
            .unwrap()
            .unwrap()
            .turn_id,
        "turn_0"
    );
}

#[tokio::test]
async fn emits_result_completed_when_a_run_output_schema_is_requested() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, _| {
        let mut parts = text_parts("Here is the summary.");
        parts.push(tool_call(
            "final-output-1",
            "final_output",
            json!({ "title": "Done" }),
        ));
        parts.push(finish(FinishReason::ToolCalls, ModelUsage::default()));
        Ok(parts)
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));
    let mut session = test_session();
    session.output_schema = Some(object(json!({
        "properties": { "title": { "type": "string" } },
        "required": ["title"],
        "type": "object",
    })));

    let result = harness
        .run_step(session, Some(user_input("Hi")))
        .await
        .unwrap();

    assert!(result.next.is_park(), "{:?}", result.next);
    let settled = result.settled_turn.as_ref().expect("a settled turn");
    assert_eq!(settled.output, json!({ "title": "Done" }));
    assert_eq!(settled.is_error, None);
    assert_eq!(
        collector.compatibility_types(),
        vec![
            "session.started",
            "turn.started",
            "message.received",
            "step.started",
            "message.completed",
            "step.completed",
            "result.completed",
            "turn.completed",
            "session.waiting",
        ]
    );
    assert_eq!(
        event_json(&collector, "result.completed")["data"]["result"],
        json!({ "title": "Done" })
    );
    assert_eq!(
        history_json(&result.session),
        json!([
            { "content": "Hi", "kind": "user", "role": "user" },
            { "content": "{\"title\":\"Done\"}", "role": "assistant" },
        ])
    );
    assert_eq!(result.session.output_schema, None);
    let requests = model.requests.lock();
    assert!(
        requests[0]
            .tools
            .iter()
            .any(|tool| tool.name() == "final_output")
    );
}
