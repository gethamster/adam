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

/// The immutable #21348 helper accepts integer-valued JSON numbers and exactly
/// three ASCII digits, then applies ordered discriminator and quota rules.
#[tokio::test]
async fn early_stream_status_and_retryability_match_frozen_openai_classifier() {
    use adam_model::providers::openai_responses::parse_responses_stream;
    use adam_model::sse::SseEvent;
    let mut cases = Vec::new();
    for status in 400_u16..=599 {
        let retryable = matches!(status, 408 | 409 | 429) || status >= 500;
        for code in [
            json!(status),
            json!(f64::from(status)),
            json!(status.to_string()),
        ] {
            cases.push((
                json!({"type":"error","error":{"message":"fixture","code":code}}),
                status,
                retryable,
            ));
        }
    }
    for code in [
        json!(399),
        json!(600),
        json!(400.5),
        json!("0400"),
        json!("+400"),
        json!(" 400"),
        json!("400 "),
        json!("400.0"),
        json!("4e2"),
        json!("４００"),
        json!(null),
        json!(true),
        json!({}),
        json!([]),
    ] {
        cases.push((
            json!({"type":"error","error":{"message":"fixture","code":code}}),
            500,
            true,
        ));
    }
    for (discriminator, status) in [
        ("insufficient_quota", 429),
        ("rate_limit", 429),
        ("AUTHENTICATION", 401),
        ("permission", 403),
        ("not_found", 404),
        ("invalid", 400),
        ("bad_request", 400),
        ("context_length", 400),
        ("overload", 503),
        ("timeout", 504),
        ("rate_limit authentication", 429),
        ("permission timeout", 403),
        ("other", 500),
    ] {
        for key in ["code", "type"] {
            let mut error = json!({"message":"fixture"});
            error[key] = json!(discriminator);
            cases.push((
                json!({"type":"error","error":error}),
                status,
                discriminator != "insufficient_quota"
                    && (matches!(status, 408 | 409 | 429) || status >= 500),
            ));
        }
    }
    // Exact quota equality is case-sensitive; status discriminator matching is not.
    cases.extend([
        (json!({"type":"error","error":{"message":"fixture","code":"INSUFFICIENT_QUOTA"}}),429,true),
        (json!({"type":"error","error":{"message":"fixture","code":"prefix_insufficient_quota_suffix"}}),429,true),
        (json!({"type":"error","error":{"message":"fixture","code":503,"type":"insufficient_quota"}}),503,false),
        (json!({"type":"error","message":"fixture","code":409}),409,true),
        (json!({"type":"error","error":null,"message":"fixture","code":401}),401,false),
        // response.failed intentionally replaces the nested type discriminator.
        (json!({"type":"response.failed","response":{"error":{"message":"fixture","type":"authentication"}}}),500,true),
        (json!({"type":"response.failed","response":{"error":{"message":"fixture","type":"insufficient_quota"}}}),500,true),
        (json!({"type":"response.failed","response":{"error":{"message":"fixture","code":"insufficient_quota"}}}),429,false),
        (json!({"type":"response.failed","response":{"error":{"message":"fixture","code":400.0}}}),400,false),
        (json!({"type":"response.failed","response":{"error":{"message":"fixture","code":"0400"}}}),500,true),
        // An unparseable error has the helper's fallback 500 / retryable=true.
        (json!({"type":"error","error":{"code":"insufficient_quota"}}),500,true),
        (json!({"type":"error","error":{"message":42,"code":401}}),500,true),
        (json!({"type":"response.failed","response":{"error":{"code":"insufficient_quota"}}}),500,true),
    ]);
    cases.extend([
        (
            json!({"type":"error","message":"fixture","code":401,"error":[]}),
            500,
            true,
        ),
        (
            json!({"type":"error","error":{"message":"x".repeat(1100),"code":503}}),
            503,
            true,
        ),
    ]);
    for (frame, status, retryable) in cases {
        let parts = parse_responses_stream(
            futures::stream::iter([Ok(SseEvent {
                data: frame.to_string(),
                ..Default::default()
            })]),
            None,
        )
        .collect::<Vec<_>>()
        .await;
        let error = parts
            .into_iter()
            .find_map(Result::err)
            .expect("early stream must fail");
        assert_eq!(error.status_code(), Some(status), "{frame}");
        assert_eq!(error.is_retryable(), retryable, "{frame}");
        let adam_model::ModelError::ApiCall { data, body, .. } = error else {
            unreachable!()
        };
        assert_eq!(data.as_ref(), Some(&frame));
        assert_eq!(
            body,
            frame.to_string().chars().take(1000).collect::<String>()
        );
    }
    // The stream-only 409 rule must not change ordinary HTTP retry decisions.
    let error = adam_model::ModelError::ApiCall {
        retryable: None,
        provider: "fixture".into(),
        status: 409,
        message: "fixture".into(),
        body: String::new(),
        data: Some(json!({"error":{"code":409}})),
    };
    assert!(!error.is_retryable());
}

#[test]
fn malformed_stream_like_http_errors_keep_status_retryability() {
    for status in [400, 401, 403, 409, 429, 500] {
        for frame in [
            json!({"type":"error","error":{"message":null}}),
            json!({"type":"error","error":{"message":42}}),
            json!({"type":"response.failed","response":{"error":{"message":null}}}),
        ] {
            let error = adam_model::ModelError::ApiCall {
                retryable: None,
                provider: "fixture".into(),
                status,
                message: "HTTP failure".into(),
                body: frame.to_string(),
                data: Some(frame.clone()),
            };
            assert_eq!(error.status_code(), Some(status));
            assert_eq!(
                error.is_retryable(),
                matches!(status, 409 | 429 | 500),
                "HTTP{status}: {frame}"
            );
        }
    }
}
