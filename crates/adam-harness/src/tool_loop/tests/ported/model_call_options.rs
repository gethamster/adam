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
