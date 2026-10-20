//! Native model/tool compatibility from vercel/ai#21286, #21631, #22239 and #23332.
use crate::{ModelError, ModelResult};
use adam_protocol::{JsonObject, JsonValue};
use serde_json::json;

#[derive(Clone, Copy)]
pub(super) struct Capabilities {
    pub adaptive: bool,
    pub rejects_forced: bool,
    pub max_output: Option<u64>,
    rejects_sampling: bool,
    rejects_disabled: bool,
    rejects_budget: bool,
    between_tools: bool,
    disabled_above_high: bool,
}

pub(super) fn capabilities(id: &str) -> Capabilities {
    let sonnet55 = id.contains("claude-sonnet-5-5");
    let opus55 = id.contains("claude-opus-5-5");
    let haiku55 = id.contains("claude-haiku-5-5");
    let fable = id.contains("claude-fable-5");
    let adaptive = sonnet55
        || opus55
        || haiku55
        || fable
        || [
            "claude-sonnet-5",
            "claude-opus-5",
            "claude-opus-4-8",
            "claude-opus-4-7",
            "claude-opus-4-6",
            "claude-sonnet-4-6",
        ]
        .iter()
        .any(|family| id.contains(family));
    let max_output = if adaptive {
        Some(128_000)
    } else if id.contains("claude-opus-4-5")
        || id.contains("claude-sonnet-4")
        || id.contains("claude-haiku-4-5")
    {
        Some(64_000)
    } else if id.contains("claude-opus-4") {
        Some(32_000)
    } else {
        None
    };
    Capabilities {
        adaptive,
        rejects_forced: sonnet55 || opus55 || id.contains("claude-fable-5-1"),
        max_output,
        rejects_sampling: adaptive
            && !id.contains("claude-sonnet-4-6")
            && !id.contains("claude-opus-4-6"),
        rejects_disabled: sonnet55 || opus55 || fable,
        rejects_budget: sonnet55 || opus55 || haiku55 || fable,
        between_tools: sonnet55,
        disabled_above_high: sonnet55 || opus55 || haiku55 || id.contains("claude-opus-5"),
    }
}

/// The body is owned by the caller; authored request objects are never changed.
pub(super) fn normalize(body: &mut JsonObject, caps: Capabilities) -> ModelResult<Vec<String>> {
    let mut warnings = Vec::new();
    let explicit_effort = body.contains_key("effort")
        || body
            .get("output_config")
            .is_some_and(|config| config.get("effort").is_some());
    if let Some(thinking) = body.get_mut("thinking").and_then(JsonValue::as_object_mut) {
        if let Some(budget) = thinking.remove("budgetTokens") {
            thinking
                .entry("budget_tokens".to_string())
                .or_insert(budget);
        }
        if thinking.get("type").and_then(JsonValue::as_str) == Some("enabled")
            && caps.rejects_budget
        {
            thinking.insert("type".into(), json!("adaptive"));
            thinking.remove("budget_tokens");
            warnings.push(
                "Manual thinking budgets are unsupported by this model; using adaptive thinking."
                    .into(),
            );
        }
        if thinking.get("type").and_then(JsonValue::as_str) == Some("disabled")
            && caps.rejects_disabled
        {
            thinking.insert(
                "type".into(),
                json!(if caps.between_tools {
                    "between_tools"
                } else {
                    "adaptive"
                }),
            );
            if !caps.between_tools {
                if !explicit_effort {
                    output_config(body)?.insert("effort".into(), json!("low"));
                }
                warnings.push("Disabled thinking is unsupported by this model; using adaptive thinking. Explicit effort is preserved.".into());
            } else {
                warnings.push(
                    "Disabled thinking is unsupported by this model; using between_tools thinking."
                        .into(),
                );
            }
        }
    }
    if let Some(effort) = body.remove("effort") {
        output_config(body)?.insert("effort".into(), effort);
    }
    let thinking = body.get("thinking").and_then(|t| t["type"].as_str());
    if (thinking == Some("disabled") && caps.disabled_above_high)
        || thinking == Some("between_tools")
    {
        let high_effort = body
            .get("output_config")
            .is_some_and(|config| matches!(config["effort"].as_str(), Some("xhigh" | "max")));
        if high_effort {
            output_config(body)?.insert("effort".into(), json!("high"));
            warnings.push("Effort above high is unsupported with this thinking configuration; lowering effort to high.".into());
        }
    }
    let manual = body.get("thinking").is_some_and(|t| t["type"] == "enabled");
    if caps.rejects_sampling || manual {
        for key in ["temperature", "top_p", "top_k"] {
            if body.remove(key).is_some() {
                warnings.push(format!(
                    "{key} is unsupported with this model or thinking configuration."
                ));
            }
        }
    }
    normalize_forced_tool_choice(body, caps.rejects_forced || manual, &mut warnings);
    Ok(warnings)
}

fn output_config(body: &mut JsonObject) -> ModelResult<&mut JsonObject> {
    body.entry("output_config")
        .or_insert_with(|| json!({}))
        .as_object_mut()
        .ok_or_else(|| ModelError::config("Anthropic output_config must be an object."))
}

fn normalize_forced_tool_choice(
    body: &mut JsonObject,
    rejects_forced: bool,
    warnings: &mut Vec<String>,
) {
    if !rejects_forced {
        return;
    }
    let Some(choice) = body.get("tool_choice") else {
        return;
    };
    if !matches!(choice["type"].as_str(), Some("any" | "tool")) {
        return;
    }
    let name = choice["name"].as_str().map(str::to_string);
    let parallel = choice.get("disable_parallel_tool_use").cloned();
    if let Some(name) = name
        && let Some(tools) = body.get_mut("tools").and_then(JsonValue::as_array_mut)
    {
        *tools = tools
            .iter()
            .filter(|tool| tool["name"] == name)
            .cloned()
            .collect();
    }
    let mut choice = json!({"type":"auto"});
    if let Some(parallel) = parallel {
        choice["disable_parallel_tool_use"] = parallel;
    }
    body.insert("tool_choice".into(), choice);
    warnings.push("toolChoice is unsupported with this model or thinking configuration; using auto. Verify that the model called the required tool.".into());
}
