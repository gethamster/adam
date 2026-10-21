//! Behavioral ports of vercel/ai#22209 and #21362; successful outputs remain unchanged.
#![allow(clippy::result_large_err)]

use adam_model::providers::{OpenAiChatModel, OpenAiResponsesModel};
use adam_model::{ModelRequest, ModelStreamPart};
use adam_protocol::{ModelMessage, ToolContentPart, ToolResultOutput};
use futures::StreamExt;
use serde_json::{Value, json};

fn request(output: ToolResultOutput) -> ModelRequest {
    ModelRequest::new(vec![ModelMessage::Tool {
        content: vec![ToolContentPart::ToolResult {
            tool_call_id: "call-1".into(),
            tool_name: "lookup".into(),
            output,
            provider_options: None,
        }],
        provider_options: None,
    }])
}

#[test]
fn failed_tool_outputs_retain_error_semantics_in_both_openai_apis() {
    for (output, expected) in [
        (
            ToolResultOutput::ErrorText {
                value: "lookup failed".into(),
            },
            json!({"error":"lookup failed"}),
        ),
        (
            ToolResultOutput::ErrorJson {
                value: json!({"code":"not_found"}),
            },
            json!({"error":{"code":"not_found"}}),
        ),
    ] {
        let request = request(output);
        let chat = OpenAiChatModel::new("fixture", "fixture")
            .build_body(&request)
            .unwrap();
        let responses = OpenAiResponsesModel::new("fixture", "fixture")
            .build_body(&request)
            .unwrap();
        for value in [
            &chat["messages"][0]["content"],
            &responses["input"][0]["output"],
        ] {
            assert_eq!(
                serde_json::from_str::<Value>(value.as_str().unwrap()).unwrap(),
                expected
            );
        }
    }
}

#[test]
fn successful_tool_outputs_are_not_wrapped_as_failures() {
    for (output, expected) in [
        (ToolResultOutput::Text { value: "ok".into() }, "ok"),
        (
            ToolResultOutput::Json {
                value: json!({"value":42}),
            },
            "{\"value\":42}",
        ),
    ] {
        let request = request(output);
        let chat = OpenAiChatModel::new("fixture", "fixture")
            .build_body(&request)
            .unwrap();
        let responses = OpenAiResponsesModel::new("fixture", "fixture")
            .build_body(&request)
            .unwrap();
        assert_eq!(chat["messages"][0]["content"], expected);
        assert_eq!(responses["input"][0]["output"], expected);
    }
}

#[tokio::test]
async fn responses_nested_null_error_codes_before_output_are_retryable() {
    use adam_model::providers::openai_responses::parse_responses_stream;
    use adam_model::sse::SseEvent;
    let event = SseEvent {
        data: json!({"type":"error","sequence_number":2,"error":{
            "type":"server_error","code":null,"message":"Sorry, something went wrong.","param":null
        }})
        .to_string(),
        ..Default::default()
    };
    let parts = parse_responses_stream(futures::stream::iter([Ok(event)]), None)
        .collect::<Vec<_>>()
        .await;
    assert!(matches!(&parts[0], Ok(ModelStreamPart::StreamStart { .. })));
    let error = parts
        .into_iter()
        .find_map(Result::err)
        .expect("stream must fail");
    assert_eq!(error.status_code(), Some(500));
    assert!(error.is_retryable());
    assert!(error.to_string().contains("Sorry, something went wrong."));
}

#[tokio::test]
async fn responses_do_not_retry_errors_after_output_or_exhausted_quota() {
    use adam_model::providers::openai_responses::parse_responses_stream;
    use adam_model::sse::SseEvent;
    let output = json!({"type":"response.output_item.added", "item":{
        "id":"msg-1", "type":"message"
    }});
    for (frames, status) in [
        (
            vec![
                output.clone(),
                json!({"type":"error","error":{"type":"server_error","code":null,"message":"failure"}}),
            ],
            None,
        ),
        (
            vec![
                output,
                json!({"type":"response.output_item.done","item":{"id":"msg-1","type":"message"}}),
                json!({"type":"error","error":{"type":"server_error","code":null,"message":"failure"}}),
            ],
            None,
        ),
        (
            vec![
                json!({"type":"error","error":{"type":"insufficient_quota","message":"quota exhausted"}}),
            ],
            Some(429),
        ),
    ] {
        let parts = parse_responses_stream(
            futures::stream::iter(frames.into_iter().map(|frame| {
                Ok(SseEvent {
                    data: frame.to_string(),
                    ..Default::default()
                })
            })),
            None,
        )
        .collect::<Vec<_>>()
        .await;
        let error = parts
            .into_iter()
            .find_map(Result::err)
            .expect("stream must fail");
        assert_eq!(error.status_code(), status);
        assert!(!error.is_retryable());
    }
}
