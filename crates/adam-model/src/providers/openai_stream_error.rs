//! OpenAI error-frame classification, including nullable codes (vercel/ai#21362).
use adam_protocol::JsonValue;

use crate::error::ModelError;

pub(super) fn before_output(provider: &str, frame: &JsonValue) -> ModelError {
    let error = if frame["type"] == "response.failed" {
        &frame["response"]["error"]
    } else {
        frame
            .get("error")
            .filter(|e| e.is_object())
            .unwrap_or(frame)
    };
    let message = error["message"]
        .as_str()
        .unwrap_or("OpenAI stream error")
        .to_string();
    ModelError::ApiCall {
        provider: provider.to_string(),
        status: status(error),
        message,
        body: frame.to_string().chars().take(1000).collect(),
        data: Some(frame.clone()),
    }
}

fn status(error: &JsonValue) -> u16 {
    let explicit = error["code"]
        .as_u64()
        .or_else(|| error["code"].as_str()?.parse().ok());
    if let Some(value) = explicit.filter(|n| (400..=599).contains(n)) {
        return value as u16;
    }
    let discriminator = format!(
        "{} {}",
        error["code"].as_str().unwrap_or(""),
        error["type"].as_str().unwrap_or("")
    )
    .to_ascii_lowercase();
    for (needles, status) in [
        (&["insufficient_quota", "rate_limit"][..], 429),
        (&["authentication"][..], 401),
        (&["permission"][..], 403),
        (&["not_found"][..], 404),
        (&["invalid", "bad_request", "context_length"][..], 400),
        (&["overload"][..], 503),
        (&["timeout"][..], 504),
    ] {
        if needles.iter().any(|needle| discriminator.contains(needle)) {
            return status;
        }
    }
    500
}
