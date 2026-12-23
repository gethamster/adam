//! A request that does not fit the model's context is reported as that, never as a refusal.
//!
//! The model refused nothing: Adam did not send the request, or the server measured it and
//! stopped. A person who reads "the model refused this request" looks for the wrong fault.

use adam_model::http::api_error;
use adam_protocol::{FailureEffect, JsonValue};
use serde_json::json;

use crate::error::HarnessError;
use crate::model_call_error::{ModelCallRecovery, describe_model_call_failure};

/// The bodies the servers answer an overflow with, each as its server sends it.
fn overflows() -> Vec<(&'static str, HarnessError)> {
    let answered = |provider: &str, status: u16, body: JsonValue| {
        HarnessError::from(api_error(provider, status, &body.to_string()))
    };
    vec![
        (
            "OpenAI",
            answered(
                "openai",
                400,
                json!({"error":{"message":"Your input exceeds the context window of this model. Please adjust your input and try again.","type":"invalid_request_error","param":"input","code":"context_length_exceeded"}}),
            ),
        ),
        (
            "Anthropic",
            answered(
                "anthropic",
                400,
                json!({"type":"error","error":{"type":"invalid_request_error","message":"prompt is too long: 208310 tokens > 200000 maximum"}}),
            ),
        ),
        (
            "llama.cpp",
            answered(
                "openai-compatible",
                400,
                json!({"error":{"code":400,"message":"request (33012 tokens) exceeds the available context size (32768 tokens), try increasing it","type":"exceed_context_size_error","n_prompt_tokens":33012,"n_ctx":32768}}),
            ),
        ),
        (
            "llama.cpp without context shift",
            answered(
                "openai-compatible",
                400,
                json!({"error":{"code":400,"message":"input (33012 tokens) is larger than the max context size (32768 tokens). skipping","type":"exceed_context_size_error"}}),
            ),
        ),
        (
            "vLLM",
            answered(
                "openai-compatible",
                400,
                json!({"error":{"message":"This model's maximum context length is 32768 tokens. However, your request has 33012 input tokens.","type":"BadRequestError","param":"input_tokens","code":400}}),
            ),
        ),
        (
            "vLLM engine",
            answered(
                "openai-compatible",
                400,
                json!({"error":{"message":"The decoder prompt (length 33012) is longer than the maximum model length of 32768. Make sure that `max_model_len` is no smaller than the number of text tokens.","type":"BadRequestError","param":null,"code":400}}),
            ),
        ),
        (
            "Ollama",
            answered(
                "openai-compatible",
                400,
                json!({"error":{"message":"the input length exceeds the context length","type":"invalid_request_error","param":null,"code":null}}),
            ),
        ),
        (
            "Adam's own size check",
            HarnessError::CompactionOverLimit {
                message: "no room".into(),
            },
        ),
    ]
}

#[test]
fn a_request_that_does_not_fit_has_its_own_code_on_every_connection() {
    for (case, error) in overflows() {
        let failure = describe_model_call_failure(&error);
        assert_eq!(failure.effect, FailureEffect::None, "{case}");
        assert!(!failure.retryable, "{case}");
        assert_eq!(failure.recovery, ModelCallRecovery::Stop, "{case}");
        let envelope = serde_json::to_value(failure.envelope()).unwrap();
        assert_eq!(envelope["code"], json!("conversation_too_long"), "{case}");
        assert_eq!(
            envelope["reason"],
            json!("This conversation does not fit in the model's context."),
            "{case}"
        );
        assert_eq!(
            envelope["next"],
            json!(
                "Start a new conversation with a short message, or select a model with a larger context."
            ),
            "{case}"
        );
        assert!(envelope.get("upstreamStatus").is_none(), "{case}");
    }
}
