// Exercise the public model error type without changing the provider API.
#![allow(clippy::result_large_err)]
use adam_model::providers::{
    anthropic::{AnthropicModel, parse_stream},
    gateway::GatewayModel,
    openai_chat::{OpenAiChatModel, parse_chat_stream},
};
use adam_model::sse::SseEvent;
use adam_model::{LanguageModel, ModelStreamPart};
use futures::StreamExt;
use serde_json::{Value, json};

async fn anthropic(events: Vec<Value>) -> Vec<ModelStreamPart> {
    parse_stream(
        futures::stream::iter(events.into_iter().map(|value| {
            Ok(SseEvent {
                data: value.to_string(),
                ..Default::default()
            })
        })),
        None,
    )
    .filter_map(|v| async { v.ok() })
    .collect()
    .await
}
async fn chat(events: Vec<String>) -> Vec<ModelStreamPart> {
    parse_chat_stream(
        "openai.chat",
        futures::stream::iter(events.into_iter().map(|data| {
            Ok(SseEvent {
                data,
                ..Default::default()
            })
        })),
        None,
    )
    .filter_map(|v| async { v.ok() })
    .collect()
    .await
}
#[tokio::test]
async fn anthropic_requires_valid_start_delta_and_terminal_stop() {
    let model = AnthropicModel::new("fixture", "fixture");
    let start = json!({"type":"message_start","message":{"usage":{"input_tokens":10,"cache_read_input_tokens":2,"cache_creation_input_tokens":1}}});
    let delta = json!({"type":"message_delta","usage":{"output_tokens":4},"delta":{"stop_reason":"end_turn"}});
    let stop = json!({"type":"message_stop"});
    let valid = anthropic(vec![start.clone(), delta.clone(), stop.clone()]).await;
    let usage = valid
        .iter()
        .find_map(|part| model.verified_terminal_usage(part))
        .expect("validated provider receipt");
    assert_eq!(
        (
            usage.input_tokens,
            usage.cache_read_tokens,
            usage.cache_write_tokens,
            usage.output_tokens
        ),
        (10, 2, 1, 4)
    );
    for events in [
        vec![start.clone(), delta.clone()],
        vec![start.clone(), stop.clone()],
        vec![delta.clone(), stop.clone()],
        vec![
            json!({"type":"message_start","message":{"usage":{"input_tokens":10,"cache_read_input_tokens":-1}}}),
            delta.clone(),
            stop.clone(),
        ],
        vec![
            start.clone(),
            json!({"type":"message_delta","usage":{"output_tokens":"4"}}),
            stop.clone(),
        ],
        vec![
            start,
            delta,
            json!({"type":"message_delta","usage":{"input_tokens":-1}}),
            stop,
        ],
    ] {
        assert!(
            anthropic(events)
                .await
                .iter()
                .all(|part| model.verified_terminal_usage(part).is_none())
        );
    }
}
#[tokio::test]
async fn chat_and_gateway_require_valid_usage_finish_and_done() {
    let model = OpenAiChatModel::new("fixture", "fixture");
    let gateway = GatewayModel::vercel("fixture", "fixture");
    let finish = json!({"choices":[{"delta":{},"finish_reason":"stop"}]}).to_string();
    let usage=json!({"choices":[],"usage":{"prompt_tokens":10,"completion_tokens":4,"prompt_tokens_details":{"cached_tokens":2},"completion_tokens_details":{"reasoning_tokens":1}}}).to_string();
    let valid = chat(vec![finish.clone(), usage.clone(), "[DONE]".into()]).await;
    let receipt = valid
        .iter()
        .find_map(|part| model.verified_terminal_usage(part))
        .expect("validated provider receipt");
    assert_eq!(
        (
            receipt.input_tokens,
            receipt.cache_read_tokens,
            receipt.output_tokens
        ),
        (8, 2, 4)
    );
    assert_eq!(
        valid
            .iter()
            .find_map(|part| gateway.verified_terminal_usage(part)),
        Some(receipt)
    );
    for events in [vec![finish.clone(),usage.clone()],vec![finish.clone(),"[DONE]".into()],vec![usage,"[DONE]".into()],vec![finish.clone(),json!({"usage":{"prompt_tokens":10,"completion_tokens":4,"prompt_tokens_details":{"cached_tokens":11}}}).to_string(),"[DONE]".into()],vec![finish,json!({"usage":{"prompt_tokens":10,"completion_tokens":-1}}).to_string(),"[DONE]".into()]]{
        let parts=chat(events).await;
        assert!(parts.iter().all(|part|model.verified_terminal_usage(part).is_none()));
        assert!(parts.iter().all(|part|gateway.verified_terminal_usage(part).is_none()));
    }
}
