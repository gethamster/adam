//! Native equivalents of AI #15889/#22214/#23123/#21353 and their reviewed backports.
#![allow(clippy::result_large_err)]
use adam_model::providers::{OpenAiResponsesModel, openai_responses};
use adam_model::{FinishReason, ModelRequest, ModelStreamPart, ToolSpec};
use adam_protocol::ModelMessage;
use futures::StreamExt;
use serde_json::json;

#[test]
fn responses_function_tools_default_to_non_strict_schemas() {
    let mut request = ModelRequest::new(vec![ModelMessage::user_text("Call tool")]);
    request.tools = vec![ToolSpec::function(
        "weather",
        None,
        json!({"type":"object","properties":{"city":{"type":"string"}}})
            .as_object()
            .unwrap()
            .clone(),
    )];
    let body = OpenAiResponsesModel::new("gpt-5.6", "fixture")
        .build_body(&request)
        .unwrap();
    assert_eq!(body["tools"][0]["strict"], false);
    assert!(body["tools"][0]["parameters"].get("required").is_none());
}

#[test]
fn multipart_stored_text_is_replayed_inline_without_duplicate_or_orphan_references() {
    let assistant: ModelMessage = serde_json::from_value(json!({"role":"assistant","content":[
        {"type":"text","text":"First.","providerOptions":{"openai":{"itemId":"msg_stored"}}},
        {"type":"text","text":"Second.","providerOptions":{"openai":{"itemId":"msg_stored"}}}
    ]}))
    .unwrap();
    let mut request = ModelRequest::new(vec![
        ModelMessage::user_text("Before"),
        assistant,
        ModelMessage::user_text("After"),
    ]);
    request.provider_options = json!({"openai":{"store":true}}).as_object().cloned();
    let body = OpenAiResponsesModel::new("gpt-5.6", "fixture")
        .build_body(&request)
        .unwrap();
    let input = body["input"].as_array().unwrap();
    assert_eq!(input[0]["content"][0]["text"], "Before");
    assert_eq!(input[1]["content"][0]["text"], "First.");
    assert_eq!(input[2]["content"][0]["text"], "Second.");
    assert_eq!(input[3]["content"][0]["text"], "After");
    assert!(
        input
            .iter()
            .all(|item| item["type"] != "item_reference" && item.get("id").is_none())
    );
}

#[test]
fn pruned_reasoning_keeps_text_and_client_calls_inline_without_orphan_item_ids() {
    for model in ["gpt-5.1", "gpt-5.5", "gpt-6-sol"] {
        for store in [false, true] {
            let messages=serde_json::from_value(json!([
                {"role":"assistant","content":[
                    {"type":"tool-call","toolCallId":"call_123","toolName":"weather","input":{"location":"Berlin"},"providerOptions":{"openai":{"itemId":"fc_123"}}},
                    {"type":"text","text":"Hello","providerOptions":{"openai":{"itemId":"msg_123"}}}
                ]}
            ])).unwrap();
            let mut request = ModelRequest::new(messages);
            request.provider_options = json!({"openai":{"store":store}}).as_object().cloned();
            let body = OpenAiResponsesModel::new(model, "fixture")
                .build_body(&request)
                .unwrap();
            let input = body["input"].as_array().unwrap();
            assert_eq!(input.len(), 2);
            assert_eq!(input[0]["type"], "function_call");
            assert_eq!(input[0]["call_id"], "call_123");
            assert_eq!(input[0]["arguments"], "{\"location\":\"Berlin\"}");
            assert_eq!(input[1]["content"][0]["text"], "Hello");
            assert!(
                input
                    .iter()
                    .all(|item| item["type"] != "item_reference" && item.get("id").is_none())
            );
        }
    }
}

#[tokio::test]
async fn incomplete_function_calls_keep_partial_arguments_and_finish_with_length() {
    let partial = "{\"location\":\"Ro";
    let events=[
        json!({"type":"response.output_item.added","output_index":0,"item":{"type":"function_call","id":"fc_1","call_id":"call_1","name":"weather","arguments":"","status":"in_progress"}}),
        json!({"type":"response.function_call_arguments.delta","item_id":"fc_1","output_index":0,"delta":partial}),
        json!({"type":"response.output_item.done","output_index":0,"item":{"type":"function_call","id":"fc_1","call_id":"call_1","name":"weather","arguments":partial,"status":"incomplete"}}),
        json!({"type":"response.incomplete","response":{"status":"incomplete","incomplete_details":{"reason":"max_output_tokens"},"usage":{"input_tokens":10,"output_tokens":20,"total_tokens":30}}})
    ].into_iter().map(|value|Ok(adam_model::sse::SseEvent{event:None,data:value.to_string(),id:None}));
    let parts = openai_responses::parse_responses_stream(futures::stream::iter(events), None)
        .collect::<Vec<_>>()
        .await;
    assert!(parts.iter().all(Result::is_ok));
    assert!(parts.iter().any(|part|matches!(part,Ok(ModelStreamPart::ToolCall{tool_call_id,raw_input,invalid,..}) if tool_call_id=="call_1" && raw_input==partial && invalid.is_some())));
    assert!(matches!(
        parts.last(),
        Some(Ok(ModelStreamPart::Finish {
            finish_reason: FinishReason::Length,
            ..
        }))
    ));
}
