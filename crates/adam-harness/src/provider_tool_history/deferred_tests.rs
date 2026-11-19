//! #4891/#4892 history framing is data-only and never settles an action or executes a tool.
use super::*;
use serde_json::json;

fn mixed() -> Vec<ModelMessage> {
    serde_json::from_value(json!([
        {"role":"user","kind":"user","content":"Search and read"},
        {"role":"assistant","content":[
            {"type":"tool-call","toolCallId":"server","toolName":"web_search","input":{"query":"current"},"providerExecuted":true,"providerOptions":{"fixture":{"keep":true}}},
            {"type":"tool-call","toolCallId":"local","toolName":"read_file","input":{}}
        ]},
        {"role":"tool","content":[{"type":"tool-result","toolCallId":"local","toolName":"read_file","output":{"type":"text","value":"File body"}}]}
    ])).unwrap()
}
fn answer(id: &str) -> ModelMessage {
    serde_json::from_value(json!({"role":"assistant","content":[{"type":"tool-result","toolCallId":id,"toolName":"web_search","output":{"type":"json","value":{"actual":true}},"providerExecuted":true}]})).unwrap()
}

#[test]
fn detects_only_native_unanswered_calls_at_a_tool_tail() {
    let messages = mixed();
    assert_eq!(
        awaited_provider_tool_call_ids(&messages),
        HashSet::from(["server".into()])
    );
    let mut repeated_tool_tail = messages.clone();
    repeated_tool_tail.push(messages[2].clone());
    assert!(awaits_provider_tool_result(&repeated_tool_tail));
    for message in [
        answer("server"),
        ModelMessage::assistant_text("A response without the result"),
        ModelMessage::user_text("New input"),
    ] {
        let mut after = messages.clone();
        after.push(message);
        assert!(!awaits_provider_tool_result(&after));
    }
    let mut unmarked = serde_json::to_value(&messages).unwrap();
    unmarked[1]["content"][0]["providerExecuted"] = json!(false);
    assert!(!awaits_provider_tool_result(
        &serde_json::from_value::<Vec<ModelMessage>>(unmarked).unwrap()
    ));
    assert!(!awaits_provider_tool_result(&messages[..2]));
}

#[test]
fn preserves_the_awaited_tail_but_repairs_a_historical_call_once_with_unknown_effects() {
    let messages = mixed();
    assert_eq!(
        repair_deferred_provider_calls(&messages, true).messages,
        messages
    );
    let repaired = repair_deferred_provider_calls(&messages, false);
    assert!(
        repaired.insertions.is_empty(),
        "Use the existing adjacent local result message"
    );
    let value = serde_json::to_value(&repaired.messages).unwrap();
    assert_eq!(value[1]["content"][0]["providerExecuted"], false);
    assert_eq!(
        value[1]["content"][0]["providerOptions"],
        json!({"fixture":{"keep":true}})
    );
    assert_eq!(value[2]["content"][0]["toolCallId"], "local");
    assert_eq!(value[2]["content"][1]["toolCallId"], "server");
    assert!(
        value[2]["content"][1]["output"]["value"]
            .as_str()
            .unwrap()
            .contains("execution outcome is unknown")
    );
    assert_eq!(
        repair_deferred_provider_calls(&repaired.messages, false).messages,
        repaired.messages
    );
}

#[test]
fn retains_actual_provider_results_pending_approvals_and_answered_programmatic_parents() {
    let messages = mixed();
    let mut actual = messages.clone();
    actual.push(answer("server"));
    assert_eq!(
        repair_deferred_provider_calls(&actual, false).messages,
        actual
    );
    let mut asked = serde_json::to_value(&messages).unwrap();
    asked[1]["content"].as_array_mut().unwrap().push(
        json!({"type":"tool-approval-request","toolCallId":"server","approvalId":"native-owner"}),
    );
    let asked: Vec<ModelMessage> = serde_json::from_value(asked).unwrap();
    assert_eq!(
        repair_deferred_provider_calls(&asked, false).messages,
        asked
    );
    let mut programmatic = serde_json::to_value(&messages).unwrap();
    programmatic[1]["content"][0]["providerOptions"] =
        json!({"anthropic":{"caller":{"type":"code_execution_20260120","toolId":"parent"}}});
    let mut programmatic: Vec<ModelMessage> = serde_json::from_value(programmatic).unwrap();
    programmatic.push(answer("parent"));
    assert_eq!(
        repair_deferred_provider_calls(&programmatic, false).messages,
        programmatic
    );
    let mut repeated = messages.clone();
    repeated.push(messages[1].clone());
    assert_eq!(
        repair_deferred_provider_calls(&repeated, false).messages,
        repeated
    );
    let mut provider_only = messages;
    if let ModelMessage::Assistant {
        content: AssistantMessageContent::Parts(parts),
        ..
    } = &mut provider_only[1]
    {
        parts.pop();
    }
    assert_eq!(
        repair_deferred_provider_calls(&provider_only, false).messages,
        provider_only
    );
}

#[test]
fn reports_only_actual_message_insertions_for_existing_input_owners() {
    let mut messages = mixed();
    messages.remove(2);
    messages.push(ModelMessage::user_text("New turn"));
    let repaired = repair_deferred_provider_calls(&messages, false);
    assert_eq!(repaired.insertions, vec![2]);
    assert_eq!(repaired.messages[3], messages[2]);
    assert!(matches!(&repaired.messages[2], ModelMessage::Tool {content,..} if content.len()==1));
}
