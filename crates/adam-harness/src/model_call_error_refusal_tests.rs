//! Only a provider's own content or policy refusal is reported as `model_request_refused`.
//!
//! Foundry, 15 Dec: a sandbox relay answered a bare `403` with an empty body and the turn
//! failed as "the model refused", which pointed the investigation at the model.

use adam_model::http::api_error;
use adam_protocol::{FailureCode, FailureEffect, JsonValue};
use serde_json::json;

use crate::error::HarnessError;
use crate::model_call_error::{ModelCallRecovery, describe_model_call_failure};

fn answered(provider: &str, status: u16, body: &str) -> HarnessError {
    HarnessError::from(api_error(provider, status, body))
}

fn envelope_json(error: &HarnessError) -> JsonValue {
    serde_json::to_value(describe_model_call_failure(error).envelope()).unwrap()
}

#[test]
fn a_bare_403_with_an_empty_body_is_not_reported_as_refused() {
    let error = answered("openai-compatible", 403, "");
    let failure = describe_model_call_failure(&error);

    assert_ne!(failure.code, FailureCode::ModelRequestRefused);
    assert_eq!(failure.effect, FailureEffect::None);
    assert!(!failure.retryable);
    assert_eq!(failure.recovery, ModelCallRecovery::Stop);

    let envelope = envelope_json(&error);
    assert_eq!(envelope["code"], json!("model_call_rejected"), "{envelope}");
    assert_eq!(envelope["upstreamStatus"], json!(403), "{envelope}");
    assert_eq!(
        envelope["reason"],
        json!("Model call failed: HTTP 403 Forbidden from the model route."),
        "{envelope}"
    );
}

#[test]
fn an_unexplained_client_error_names_its_status_and_is_never_refused() {
    for (status, body, phrase) in [
        (400, "", "Bad Request"),
        (
            404,
            r#"{"error":{"message":"No endpoints found"}}"#,
            "Not Found",
        ),
        (422, "<html>nope</html>", "Unprocessable Entity"),
    ] {
        let error = answered("openai", status, body);
        let failure = describe_model_call_failure(&error);
        assert_ne!(failure.code, FailureCode::ModelRequestRefused, "{status}");
        assert!(!failure.retryable, "{status}");
        assert_eq!(failure.recovery, ModelCallRecovery::Stop, "{status}");
        let envelope = envelope_json(&error);
        assert_eq!(
            envelope["reason"],
            json!(format!(
                "Model call failed: HTTP {status} {phrase} from the model route."
            )),
            "{envelope}"
        );
    }
}

/// The refusal bodies the providers send, each as its provider sends it.
fn provider_refusals() -> Vec<(&'static str, HarnessError)> {
    vec![
        (
            "OpenAI cyber policy",
            answered(
                "openai",
                400,
                r#"{"error":{"message":"This request was flagged for possible cybersecurity risk.","type":"invalid_request_error","code":"cyber_policy"}}"#,
            ),
        ),
        (
            "OpenAI usage-policy flag",
            answered(
                "openai",
                400,
                r#"{"error":{"message":"Invalid prompt: your prompt was flagged as potentially violating our usage policy. Please try again with a different prompt.","type":"invalid_request_error","param":null,"code":"invalid_prompt"}}"#,
            ),
        ),
        (
            "OpenAI content policy violation",
            answered(
                "openai",
                400,
                r#"{"error":{"message":"Your request was rejected as a result of our safety system.","type":"invalid_request_error","code":"content_policy_violation"}}"#,
            ),
        ),
        (
            "Azure OpenAI content filter",
            answered(
                "azure",
                400,
                r#"{"error":{"message":"The response was filtered due to the prompt triggering Azure OpenAI's content management policy.","type":null,"param":"prompt","code":"content_filter","status":400,"innererror":{"code":"ResponsibleAIPolicyViolation"}}}"#,
            ),
        ),
        (
            "Anthropic output content filter",
            answered(
                "anthropic",
                400,
                r#"{"type":"error","error":{"type":"invalid_request_error","message":"Output blocked by content filtering policy"}}"#,
            ),
        ),
        (
            "OpenRouter moderation",
            answered(
                "openrouter",
                403,
                r#"{"error":{"code":403,"message":"openai/gpt-4o requires moderation on OpenRouter. Your input was flagged for \"violence\". No credits were charged.","metadata":{"reasons":["violence"],"flagged_input":"...","provider_name":"OpenAI","model_slug":"openai/gpt-4o"}}}"#,
            ),
        ),
    ]
}

#[test]
fn a_provider_refusal_is_still_reported_as_refused() {
    for (case, error) in provider_refusals() {
        let failure = describe_model_call_failure(&error);
        assert_eq!(failure.code, FailureCode::ModelRequestRefused, "{case}");
        assert_eq!(failure.effect, FailureEffect::None, "{case}");
        assert!(!failure.retryable, "{case}");
        assert_eq!(failure.recovery, ModelCallRecovery::Stop, "{case}");
        let envelope = envelope_json(&error);
        assert_eq!(
            envelope["reason"],
            json!("The model refused the request."),
            "{case}"
        );
        assert!(
            envelope.get("upstreamStatus").is_none(),
            "{case} {envelope}"
        );
    }
}

#[test]
fn an_unauthorized_call_still_stops_without_a_retry() {
    let error = answered(
        "openai",
        401,
        r#"{"error":{"message":"Incorrect API key provided.","type":"invalid_request_error","code":"invalid_api_key"}}"#,
    );
    let failure = describe_model_call_failure(&error);
    assert_ne!(failure.code, FailureCode::ModelRequestRefused);
    assert_eq!(failure.effect, FailureEffect::None);
    assert!(!failure.retryable);
    assert_eq!(failure.recovery, ModelCallRecovery::Stop);
    let envelope = envelope_json(&error);
    assert_eq!(envelope["upstreamStatus"], json!(401), "{envelope}");
    assert_eq!(
        envelope["reason"],
        json!("Model call failed: HTTP 401 Unauthorized from the model route."),
        "{envelope}"
    );
}

#[test]
fn a_gateway_authentication_failure_is_still_a_configuration_failure() {
    let error = answered(
        "gateway",
        401,
        r#"{"error":{"message":"AI Gateway authentication failed: Invalid API key.","type":"authentication_error"}}"#,
    );
    let failure = describe_model_call_failure(&error);
    assert_eq!(failure.code, FailureCode::ModelConfigurationInvalid);
    assert!(!failure.retryable);
    assert_eq!(failure.recovery, ModelCallRecovery::Stop);
}

#[test]
fn a_throttled_call_is_still_reissued() {
    for body in [
        "",
        r#"{"error":{"message":"Rate limit reached","type":"requests","code":"rate_limit_exceeded"}}"#,
    ] {
        let failure = describe_model_call_failure(&answered("openai", 429, body));
        assert_eq!(failure.code, FailureCode::ModelCallUnavailable, "{body}");
        assert_eq!(failure.effect, FailureEffect::None);
        assert!(failure.retryable);
        assert_eq!(failure.recovery, ModelCallRecovery::Reissue);
    }
}
