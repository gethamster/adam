//! Positioned reasoning controls and effective sampling (vercel/ai#21418, #21518, #22304).
use adam_protocol::{JsonObject, JsonValue, ModelMessage};
use serde_json::json;

use crate::{ModelError, ModelRequest, ModelResult};

pub(super) fn gpt_version(id: &str) -> Option<(u64, Option<u64>, &str)> {
    let suffix = id.strip_prefix("gpt-")?;
    let (number, variant) = suffix.split_once('-').unwrap_or((suffix, ""));
    if suffix.contains('-') && variant.is_empty() {
        return None;
    }
    let (major, minor) = number
        .split_once('.')
        .map_or((number, None), |(major, minor)| (major, Some(minor)));
    if major.is_empty()
        || !major.bytes().all(|c| c.is_ascii_digit())
        || minor.is_some_and(|s| s.is_empty() || !s.bytes().all(|c| c.is_ascii_digit()))
    {
        return None;
    }
    Some((
        major.parse().ok()?,
        minor.map(str::parse).transpose().ok()?,
        variant,
    ))
}

pub(super) fn supports_updates(id: &str) -> bool {
    gpt_version(id).is_some_and(|(major, _, _)| major >= 6)
}

pub(super) fn supports_sampling_without_reasoning(id: &str) -> bool {
    matches!(id, "gpt-6-sol" | "gpt-6-luna")
        || gpt_version(id).is_some_and(|(major, minor, _)| major == 5 && minor.unwrap_or(0) >= 1)
}

pub(super) fn is_reasoning_model(id: &str) -> bool {
    gpt_version(id).is_some_and(|(major, minor, variant)| {
        major >= 5 && !(minor.is_none() && variant.starts_with("chat"))
    }) || id.strip_prefix('o').is_some_and(|s| {
        let version = s.split('-').next().unwrap_or("");
        !version.is_empty() && version.chars().all(|c| c.is_ascii_digit())
    })
}

fn update_error(id: &str, effort: &str, options: Option<&JsonObject>) -> Option<&'static str> {
    if !supports_updates(id) {
        return Some("reasoningEffortUpdate is only supported by GPT-6 and later models");
    }
    if options.is_some_and(|options| {
        options
            .get("reasoningMode")
            .or_else(|| options.get("reasoning").and_then(|r| r.get("mode")))
            == Some(&json!("pro"))
            || options
                .get("contextManagement")
                .or_else(|| options.get("context_management"))
                .is_some_and(|v| !v.is_null())
            || options.get("truncation") == Some(&json!("auto"))
    }) {
        return Some(
            "reasoningEffortUpdate requires standard reasoning without automatic compaction or truncation",
        );
    }
    if effort == "none" && !matches!(id, "gpt-6-sol" | "gpt-6-luna") {
        return Some("reasoningEffortUpdate is unsupported by the selected model");
    }
    None
}

fn update_effort(value: &JsonValue) -> ModelResult<&str> {
    value
        .as_str()
        .filter(|effort| ["none", "low", "medium", "high", "xhigh", "max"].contains(effort))
        .ok_or_else(|| {
            ModelError::config("reasoningEffortUpdate must be a supported effort string.")
        })
}

pub(super) fn input(
    id: &str,
    request: &ModelRequest,
    files: super::openai_responses_files::Files,
) -> ModelResult<(Vec<JsonValue>, Vec<String>)> {
    let options = request.provider_namespace("openai");
    if let Some(effort) = options.and_then(|options| options.get("reasoningEffortUpdate")) {
        update_effort(effort)?;
    }
    let reasoning_model = super::openai_capabilities::reasoning_enabled(
        id,
        &mut options.cloned().unwrap_or_default(),
    )?;
    let mut input = Vec::new();
    let mut warnings = Vec::new();
    for message in &request.messages {
        if let ModelMessage::System {
            content,
            provider_options,
        } = message
            && let Some(effort) = provider_options
                .as_ref()
                .and_then(|p| p.get("openai"))
                .and_then(|p| p.get("reasoningEffortUpdate"))
        {
            let effort = update_effort(effort)?;
            if !content.is_empty() {
                return Err(ModelError::config(
                    "Message-level reasoningEffortUpdate requires empty system message content.",
                ));
            }
            if let Some(reason) = update_error(id, effort, options) {
                return Err(ModelError::config(reason));
            }
            input.push(json!({"type":"configuration_update","reasoning":{"effort":effort}}));
        } else {
            input.extend(super::openai_responses::convert_input(
                std::slice::from_ref(message),
                request,
                reasoning_model,
                files,
                &mut warnings,
            )?);
        }
    }
    Ok((input, warnings))
}

// Request updates are applied after system-message projection and continuation
// filtering, so deduplication and adjacency describe the actual serialized input.
fn finish_updates(id: &str, body: &mut JsonObject, warnings: &mut Vec<String>) -> ModelResult<()> {
    let prepend = if let Some(value) = body.remove("reasoningEffortUpdate") {
        let effort = update_effort(&value)?;
        if let Some(reason) = update_error(id, effort, Some(body)) {
            warnings.push(reason.into());
            None
        } else {
            Some(json!({"type":"configuration_update","reasoning":{"effort":effort}}))
        }
    } else {
        None
    };
    let trigger = match body.remove("compactionTrigger") {
        None => false,
        Some(JsonValue::Bool(value)) => value,
        _ => {
            return Err(ModelError::config(
                "OpenAI compactionTrigger must be a boolean.",
            ));
        }
    };
    let input = body.get_mut("input").and_then(JsonValue::as_array_mut);
    let Some(input) = input else {
        if prepend.is_some() || trigger {
            return Err(ModelError::config(
                "OpenAI input must be an array for positioned controls.",
            ));
        }
        return Ok(());
    };
    if let Some(update) = prepend
        && !input.first().is_some_and(|first| {
            first["type"] == "configuration_update"
                && first["reasoning"]["effort"] == update["reasoning"]["effort"]
        })
    {
        input.insert(0, update);
    }
    if input.windows(2).any(|pair| {
        pair.iter()
            .all(|item| item["type"] == "configuration_update")
    }) {
        return Err(ModelError::config(
            "Adjacent reasoning effort configuration updates are unsupported.",
        ));
    }
    if trigger {
        input.push(json!({"type":"compaction_trigger"}));
    }
    Ok(())
}

fn project_continuation(body: &mut JsonObject) -> ModelResult<()> {
    if let Some(value) = body.remove("previousResponseId") {
        if !value.is_string() && !value.is_null() {
            return Err(ModelError::config(
                "OpenAI previousResponseId must be a string.",
            ));
        }
        body.remove("previous_response_id");
        if !value.is_null() {
            body.insert("previous_response_id".into(), value);
        }
    }
    if let Some(value) = body.remove("contextManagement") {
        body.remove("context_management");
        if !value.is_null() {
            let entries = value
                .as_array()
                .ok_or_else(|| ModelError::config("OpenAI contextManagement must be an array."))?;
            let projected = entries
                .iter()
                .map(|entry| {
                    if entry["type"] != "compaction" || !entry["compactThreshold"].is_number() {
                        return Err(ModelError::config(
                            "Invalid OpenAI contextManagement compaction entry.",
                        ));
                    }
                    Ok(json!({"type":"compaction","compact_threshold":entry["compactThreshold"]}))
                })
                .collect::<ModelResult<Vec<_>>>()?;
            body.insert("context_management".into(), json!(projected));
        }
    }
    Ok(())
}

pub(super) fn normalize(id: &str, body: &mut JsonObject) -> ModelResult<Vec<String>> {
    let mut warnings = Vec::new();
    let reasoning = super::openai_capabilities::reasoning_enabled(id, body)?;
    warnings.extend(super::openai_capabilities::common(
        id, body, reasoning, "input",
    )?);
    for (authored, native) in [
        ("reasoningEffort", "effort"),
        ("reasoningSummary", "summary"),
        ("reasoningMode", "mode"),
    ] {
        if let Some(value) = body.remove(authored) {
            let valid = match authored {
                "reasoningEffort" => value.as_str().is_some_and(|s| {
                    ["none", "minimal", "low", "medium", "high", "xhigh", "max"].contains(&s)
                }),
                "reasoningMode" => value
                    .as_str()
                    .is_some_and(|s| ["standard", "pro"].contains(&s)),
                _ => value.is_string() || value.is_null(),
            };
            if !valid {
                return Err(ModelError::config(
                    "OpenAI reasoning options have invalid types or values.",
                ));
            }
            let config = body.entry("reasoning").or_insert_with(|| json!({}));
            let config = config
                .as_object_mut()
                .ok_or_else(|| ModelError::config("OpenAI reasoning must be an object."))?;
            if value.is_null() {
                config.remove(native);
            } else {
                config.insert(native.into(), value);
            }
        }
    }
    if let Some(config) = body.get_mut("reasoning") {
        let config = config
            .as_object_mut()
            .ok_or_else(|| ModelError::config("OpenAI reasoning must be an object."))?;
        if let Some(effort) = config.get("effort")
            && !super::openai_capabilities::validate_effort(id, effort, &mut warnings)?
        {
            config.remove("effort");
        }
        if config.is_empty() {
            body.remove("reasoning");
        }
    }
    project_continuation(body)?;
    super::openai_capabilities::logprobs(body, true)?;
    finish_updates(id, body, &mut warnings)?;
    let effective_effort = body
        .get("input")
        .and_then(JsonValue::as_array)
        .into_iter()
        .flatten()
        .rfind(|i| i["type"] == "configuration_update")
        .map(|i| &i["reasoning"]["effort"])
        .or_else(|| body.get("reasoning").and_then(|r| r.get("effort")));
    if reasoning
        && !(effective_effort == Some(&json!("none")) && supports_sampling_without_reasoning(id))
    {
        for key in ["temperature", "top_p"] {
            if body.remove(key).is_some() {
                warnings.push(format!("{key} is unsupported for reasoning models."));
            }
        }
        // The source fences logprobs only for models with an explicit supported
        // effort set (GPT-6+); legacy reasoners still support log probabilities.
        if supports_updates(id) {
            let requested_logprobs = body.remove("top_logprobs").is_some()
                | body
                    .get("include")
                    .and_then(JsonValue::as_array)
                    .is_some_and(|include| {
                        include
                            .iter()
                            .any(|value| value == "message.output_text.logprobs")
                    });
            if requested_logprobs {
                warnings.push("logprobs is unsupported for reasoning models.".into());
            }
            if let Some(include) = body.get_mut("include").and_then(JsonValue::as_array_mut) {
                include.retain(|value| value != "message.output_text.logprobs");
                if include.is_empty() {
                    body.remove("include");
                }
            }
        }
    }
    Ok(warnings)
}
