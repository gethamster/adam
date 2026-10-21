//! Serialized observation replay must not replace a real call with the same raw call ID.
use adam_client::{
    message_reducer::default_message_reducer,
    message_reducer_types::{EveMessagePart, ToolPartState},
    reducer::{EveAgentReducer, EveAgentReducerEvent},
};
use adam_protocol::{StreamEvent, StreamEventBody};
use serde_json::json;

#[test]
fn repeated_serialized_child_pairs_and_actual_calls_keep_separate_outputs() {
    let reducer = default_message_reducer();
    let mut data = reducer.initial();
    let mut events = Vec::new();
    for (parent, name, value) in [
        (None, "actual-tool", "actual-value"),
        (Some("parent"), "child-tool", "child-value"),
    ] {
        let mut action =
            json!({"kind":"tool-call","callId":"parent:1","input":{"source":name},"toolName":name});
        let mut result =
            json!({"kind":"tool-result","callId":"parent:1","output":value,"toolName":name});
        if let Some(parent) = parent {
            action["parentCallId"] = json!(parent);
            result["parentCallId"] = json!(parent);
        }
        events.push(json!({"type":"actions.requested","data":{"actions":[action],"sequence":0,"stepIndex":0,"turnId":"turn"}}));
        if parent.is_some() {
            let mut partial = result.clone();
            partial["output"] = json!("child-partial");
            events.push(json!({"type":"action.partial","data":{"result":partial,"sequence":0,"stepIndex":0,"turnId":"turn"}}));
        }
        events.push(json!({"type":"action.result","data":{"result":result,"status":"completed","sequence":0,"stepIndex":0,"turnId":"turn"}}));
    }
    for _ in 0..2 {
        let restored: Vec<serde_json::Value> =
            serde_json::from_slice(&serde_json::to_vec(&events).unwrap()).unwrap();
        for value in restored {
            let event: StreamEvent = serde_json::from_value(value).unwrap();
            assert!(matches!(
                &event.body,
                StreamEventBody::ActionsRequested(_)
                    | StreamEventBody::ActionResult(_)
                    | StreamEventBody::ActionPartial(_)
            ));
            data = reducer.reduce(data, &EveAgentReducerEvent::Server(event));
        }
    }
    let tools: Vec<_> = data
        .messages
        .iter()
        .flat_map(|message| &message.parts)
        .filter_map(|part| match part {
            EveMessagePart::DynamicTool(tool) => Some(tool),
            _ => None,
        })
        .collect();
    assert_eq!(tools.len(), 2, "{tools:?}");
    for (name, value) in [
        ("actual-tool", "actual-value"),
        ("child-tool", "child-value"),
    ] {
        let tool = tools.iter().find(|tool| tool.tool_name == name).unwrap();
        assert_eq!(tool.tool_call_id, "parent:1");
        let ToolPartState::OutputAvailable { output, input, .. } = &tool.state else {
            panic!("{tool:?}")
        };
        assert_eq!(output, &json!(value));
        assert_eq!(input, &Some(json!({"source":name})));
    }
}

#[test]
fn child_partial_cannot_overwrite_an_unsettled_actual_call_with_the_same_id() {
    let reducer = default_message_reducer();
    let mut data = reducer.initial();
    for value in [
        json!({"type":"actions.requested","data":{"actions":[{"kind":"tool-call","callId":"same","input":{"source":"actual"},"toolName":"actual"}],"sequence":0,"stepIndex":0,"turnId":"turn"}}),
        json!({"type":"actions.requested","data":{"actions":[{"kind":"tool-call","callId":"same","parentCallId":"parent","input":{"source":"child"},"toolName":"child"}],"sequence":0,"stepIndex":0,"turnId":"turn"}}),
        json!({"type":"action.partial","data":{"result":{"kind":"tool-result","callId":"same","parentCallId":"parent","output":"partial-child","toolName":"child"},"sequence":0,"stepIndex":0,"turnId":"turn"}}),
    ] {
        let event: StreamEvent = serde_json::from_value(value).unwrap();
        data = reducer.reduce(data, &EveAgentReducerEvent::Server(event));
    }
    let tools: Vec<_> = data
        .messages
        .iter()
        .flat_map(|m| &m.parts)
        .filter_map(|part| match part {
            EveMessagePart::DynamicTool(tool) => Some(tool),
            _ => None,
        })
        .collect();
    let actual = tools
        .iter()
        .find(|tool| tool.tool_name == "actual")
        .unwrap();
    assert!(
        matches!(actual.state, ToolPartState::InputAvailable { .. }),
        "{actual:?}"
    );
    let child = tools.iter().find(|tool| tool.tool_name == "child").unwrap();
    assert!(
        matches!(&child.state,ToolPartState::OutputAvailable {output,partial:true,..} if output==&json!("partial-child")),
        "{child:?}"
    );
}
