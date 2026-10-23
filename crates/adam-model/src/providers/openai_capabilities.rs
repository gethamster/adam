//! Native request projection of pinned OpenAI model-family capabilities.
use super::openai_reasoning as reasoning;
use crate::{ModelError, ModelResult};
use adam_protocol::{JsonObject, JsonValue};
use serde_json::json;

pub(super) fn reasoning_enabled(id: &str, body: &mut JsonObject) -> ModelResult<bool> {
    match body.remove("forceReasoning") {
        None | Some(JsonValue::Null) => Ok(reasoning::is_reasoning_model(id)),
        Some(JsonValue::Bool(value)) => Ok(value),
        _ => Err(ModelError::config(
            "OpenAI forceReasoning must be a boolean.",
        )),
    }
}
pub(super) fn validate_effort(
    id: &str,
    value: &JsonValue,
    warnings: &mut Vec<String>,
) -> ModelResult<bool> {
    let text = value
        .as_str()
        .filter(|s| ["none", "minimal", "low", "medium", "high", "xhigh", "max"].contains(s))
        .ok_or_else(|| {
            ModelError::config("OpenAI reasoning effort must be a supported effort string.")
        })?;
    let supported = !reasoning::supports_updates(id)
        || (text != "minimal" && (text != "none" || matches!(id, "gpt-6-sol" | "gpt-6-luna")));
    if !supported {
        warnings.push(format!("reasoningEffort {text} is unsupported by {id}."));
    }
    Ok(supported)
}
pub(super) fn common(
    id: &str,
    body: &mut JsonObject,
    enabled: bool,
    key: &str,
) -> ModelResult<Vec<String>> {
    let mut warnings = Vec::new();
    let mode = match body.remove("systemMessageMode") {
        None | Some(JsonValue::Null) => if enabled || reasoning::is_reasoning_model(id) {
            "developer"
        } else {
            "system"
        }
        .to_string(),
        Some(JsonValue::String(value))
            if ["developer", "system", "remove"].contains(&value.as_str()) =>
        {
            value
        }
        _ => return Err(ModelError::config("Invalid OpenAI systemMessageMode.")),
    };
    if let Some(messages) = body.get_mut(key).and_then(JsonValue::as_array_mut) {
        if mode == "remove" {
            messages.retain(|message| {
                if message["role"] == "system" {
                    warnings.push("system messages are removed for this model.".into());
                    false
                } else {
                    true
                }
            });
        } else {
            for message in messages {
                if message["role"] == "system" {
                    message["role"] = json!(mode);
                }
            }
        }
    }
    if let Some(value) = body.remove("serviceTier")
        && !value.is_null()
    {
        body.insert("service_tier".into(), value);
    }
    if let Some(tier) = body.get("service_tier").filter(|v| !v.is_null()) {
        let tier = tier
            .as_str()
            .filter(|t| ["auto", "default", "flex", "priority", "fast", "ultrafast"].contains(t))
            .ok_or_else(|| ModelError::config("Invalid OpenAI serviceTier."))?;
        let gpt = reasoning::gpt_version(id);
        let chat =
            gpt.is_some_and(|(_, minor, variant)| minor.is_none() && variant.starts_with("chat"));
        let o = id
            .strip_prefix('o')
            .and_then(|s| s.split('-').next())
            .filter(|s| !s.is_empty() && s.bytes().all(|c| c.is_ascii_digit()))
            .and_then(|s| s.parse::<u64>().ok());
        let flex =
            o.is_some_and(|n| n >= 3) || gpt.is_some_and(|(major, _, _)| major >= 5 && !chat);
        let priority = id.starts_with("gpt-4")
            || o.is_some_and(|n| n >= 3)
            || gpt.is_some_and(|(major, _, variant)| {
                major >= 5 && !chat && !variant.starts_with("nano")
            });
        if tier == "flex" && !flex || matches!(tier, "priority" | "fast") && !priority {
            warnings.push(format!("serviceTier {tier} is unsupported by {id}."));
            body.remove("service_tier");
        }
    }
    Ok(warnings)
}

/// Projects the SDK's authored boolean-or-count option into each endpoint's
/// distinct wire contract. Existing raw top_logprobs is retained when absent.
pub(super) fn logprobs(body: &mut JsonObject, responses: bool) -> ModelResult<()> {
    let Some(value) = body.remove("logprobs") else {
        return Ok(());
    };
    let count = match value {
        JsonValue::Bool(false) => None,
        JsonValue::Bool(true) => Some(json!(if responses { 20 } else { 0 })),
        JsonValue::Number(ref number)
            if number
                .as_f64()
                .is_some_and(|number| (1.0..=20.0).contains(&number)) =>
        {
            Some(value)
        }
        _ => {
            return Err(ModelError::config(
                "OpenAI logprobs must be a boolean or a number from 1 to 20.",
            ));
        }
    };
    body.remove("top_logprobs");
    if let Some(count) = count {
        body.insert("top_logprobs".into(), count);
        if responses {
            if body.get("include").is_some_and(JsonValue::is_null) {
                body.remove("include");
            }
            let include = body.entry("include").or_insert_with(|| json!([]));
            let include = include
                .as_array_mut()
                .ok_or_else(|| ModelError::config("OpenAI include must be an array."))?;
            if !include
                .iter()
                .any(|value| value == "message.output_text.logprobs")
            {
                include.push(json!("message.output_text.logprobs"));
            }
        } else {
            body.insert("logprobs".into(), json!(true));
        }
    }
    Ok(())
}

pub(super) fn chat(id: &str, body: &mut JsonObject) -> ModelResult<Vec<String>> {
    let enabled = reasoning_enabled(id, body)?;
    let mut warnings = common(id, body, enabled, "messages")?;
    logprobs(body, false)?;
    if let Some(value) = body.remove("reasoningEffort") {
        body.insert("reasoning_effort".into(), value);
    }
    if let Some(value) = body.get("reasoning_effort")
        && !validate_effort(id, value, &mut warnings)?
    {
        body.remove("reasoning_effort");
    }
    if enabled {
        let none = body.get("reasoning_effort") == Some(&json!("none"));
        if !(none && reasoning::supports_sampling_without_reasoning(id)) {
            for key in ["temperature", "top_p", "logprobs"] {
                if body.remove(key).is_some() {
                    warnings.push(format!("{key} is unsupported for reasoning models."));
                }
            }
        }
        for key in [
            "frequency_penalty",
            "presence_penalty",
            "logit_bias",
            "top_logprobs",
        ] {
            if body.remove(key).is_some() {
                warnings.push(format!("{key} is unsupported for reasoning models."));
            }
        }
    }
    Ok(warnings)
}
pub(super) fn async_tool(
    id: &str,
    name: &str,
    options: Option<&JsonObject>,
    warnings: &mut Vec<String>,
) -> ModelResult<Option<bool>> {
    let Some(value) = options
        .and_then(|o| o.get("openai"))
        .and_then(|o| o.get("async"))
        .filter(|v| !v.is_null())
    else {
        return Ok(None);
    };
    let value = value
        .as_bool()
        .ok_or_else(|| ModelError::config("OpenAI tool async must be a boolean."))?;
    if value && !reasoning::supports_updates(id) {
        warnings.push(format!(
            "async tool calling for {name} requires GPT-6 or later."
        ));
        Ok(None)
    } else {
        Ok(Some(value))
    }
}
