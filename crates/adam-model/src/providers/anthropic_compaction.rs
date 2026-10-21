//! Anthropic on-demand compaction, ported from vercel/ai#21264.
use crate::{ModelError, ModelResult};
use adam_protocol::{JsonObject, JsonValue};

const BETA: &str = "compact-2026-09-04";

pub(super) fn validate(body: &JsonObject) -> ModelResult<()> {
    let Some(compaction) = body.get("compaction").filter(|value| !value.is_null()) else {
        return Ok(());
    };
    if ["contextManagement", "context_management"]
        .iter()
        .any(|key| body.get(*key).is_some_and(|v| !v.is_null()))
    {
        return Err(ModelError::config(
            "Anthropic compaction and context management cannot be used together.",
        ));
    }
    let Some(config) = compaction.as_object() else {
        return Err(ModelError::config(
            "Anthropic compaction must be an object.",
        ));
    };
    if config.get("type").and_then(JsonValue::as_str) != Some("summarize")
        || config.get("instructions").is_some_and(|v| !v.is_string())
        || config
            .keys()
            .any(|key| key != "type" && key != "instructions")
    {
        return Err(ModelError::config(
            "Anthropic compaction requires type summarize and optional string instructions.",
        ));
    }
    Ok(())
}

pub(super) fn beta_header<'a>(
    body: &JsonObject,
    headers: impl Iterator<Item = (&'a String, &'a String)>,
    authored_betas: Option<&'a JsonValue>,
) -> Option<String> {
    let requested = body.get("compaction").is_some_and(|v| !v.is_null());
    let signed_replay = body
        .get("messages")
        .and_then(JsonValue::as_array)
        .is_some_and(|messages| {
            messages.iter().any(|message| {
                message["content"].as_array().is_some_and(|blocks| {
                    blocks.iter().any(|block| {
                        block["type"] == "compaction" && block["signature"].is_string()
                    })
                })
            })
        });
    let mut betas = Vec::new();
    for (_, value) in headers.filter(|(name, _)| name.eq_ignore_ascii_case("anthropic-beta")) {
        for beta in value
            .split(',')
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            if !betas.contains(&beta) {
                betas.push(beta);
            }
        }
    }
    for beta in authored_betas
        .and_then(JsonValue::as_array)
        .into_iter()
        .flatten()
        .filter_map(JsonValue::as_str)
    {
        if !betas.contains(&beta) {
            betas.push(beta);
        }
    }
    if body
        .get("safeguards")
        .and_then(JsonValue::as_array)
        .is_some_and(|array| !array.is_empty())
        && !betas.contains(&"dangerous-tool-use-2026-09-03")
    {
        betas.push("dangerous-tool-use-2026-09-03");
    }
    if (requested || signed_replay) && !betas.contains(&BETA) {
        betas.push(BETA);
    }
    let replayed_fallback = body
        .get("messages")
        .and_then(JsonValue::as_array)
        .into_iter()
        .flatten()
        .any(|message| {
            message["content"]
                .as_array()
                .is_some_and(|blocks| blocks.iter().any(|block| block["type"] == "fallback"))
        });
    let fallback_beta = super::anthropic_custom::FALLBACK_BETA;
    if (replayed_fallback || body.get("fallbacks").is_some_and(|v| !v.is_null()))
        && !betas.contains(&fallback_beta)
    {
        betas.push(fallback_beta);
    }
    if super::anthropic_files::needs_beta(body) && !betas.contains(&"files-api-2025-04-14") {
        betas.push("files-api-2025-04-14");
    }
    let mut conversation = false;
    let mut inline_system = false;
    let mut effort = false;
    let mut clear = false;
    for message in body
        .get("messages")
        .and_then(JsonValue::as_array)
        .into_iter()
        .flatten()
    {
        if message["role"] != "system" {
            conversation = true;
            continue;
        }
        inline_system |= conversation;
        effort |= message["output_config"]["effort"].is_string();
        clear |= message["clear_at"].is_string();
    }
    for (needed, beta) in [
        (inline_system, "mid-conversation-system-2026-04-07"),
        (effort, "mid-conversation-output-config-2026-07-01"),
        (clear, "mid-conversation-system-clear-at-2026-08-21"),
    ] {
        if needed && !betas.contains(&beta) {
            betas.push(beta);
        }
    }
    (!betas.is_empty()).then(|| betas.join(","))
}

/// Executor iterations carry compaction tokens omitted by the top-level usage.
/// Advisor tokens have different pricing; fallback responses already report their totals.
pub(super) fn apply_iterations(
    usage: &mut crate::ModelUsage,
    value: &JsonValue,
) -> ModelResult<JsonValue> {
    let invalid = || ModelError::Parse {
        provider: "anthropic.messages".into(),
        message: "Invalid Anthropic usage iterations.".into(),
    };
    let iterations = value.as_array().ok_or_else(invalid)?;
    let mut totals = (0u64, 0u64);
    let mut has_executor = false;
    let mut fallback = false;
    let mut mapped = Vec::new();
    for iteration in iterations {
        let kind = iteration["type"].as_str().ok_or_else(invalid)?;
        if ![
            "compaction",
            "message",
            "advisor_message",
            "fallback_message",
        ]
        .contains(&kind)
        {
            return Err(invalid());
        }
        let input = iteration["input_tokens"].as_u64().ok_or_else(invalid)?;
        let output = iteration["output_tokens"].as_u64().ok_or_else(invalid)?;
        fallback |= kind == "fallback_message";
        if kind == "compaction" || kind == "message" {
            has_executor = true;
            totals.0 = totals.0.checked_add(input).ok_or_else(invalid)?;
            totals.1 = totals.1.checked_add(output).ok_or_else(invalid)?;
        }
        let mut metadata =
            serde_json::json!({"type":kind,"inputTokens":input,"outputTokens":output});
        if let Some(model) = iteration.get("model").filter(|v| !v.is_null()) {
            if !model.is_string() {
                return Err(invalid());
            }
            metadata["model"] = model.clone();
        }
        for (wire, native) in [
            ("cache_creation_input_tokens", "cacheCreationInputTokens"),
            ("cache_read_input_tokens", "cacheReadInputTokens"),
        ] {
            if let Some(tokens) = iteration.get(wire).filter(|v| !v.is_null()) {
                if !tokens.is_u64() {
                    return Err(invalid());
                }
                metadata[native] = tokens.clone();
            }
        }
        mapped.push(metadata);
    }
    if has_executor && !fallback {
        usage.input_tokens = totals.0;
        usage.output_tokens = totals.1;
    }
    Ok(JsonValue::Array(mapped))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn compaction_usage_totals_exclude_advisor_and_preserve_fallback_totals() {
        let mut usage = crate::ModelUsage {
            input_tokens: 7,
            output_tokens: 4,
            ..Default::default()
        };
        let iterations = json!([
            {"type":"message","input_tokens":7,"output_tokens":4},
            {"type":"compaction","input_tokens":120,"output_tokens":30},
            {"type":"advisor_message","input_tokens":900,"output_tokens":800,"model":"advisor"}
        ]);
        let metadata = apply_iterations(&mut usage, &iterations).unwrap();
        assert_eq!((usage.input_tokens, usage.output_tokens), (127, 34));
        assert_eq!(metadata[2]["model"], "advisor");
        let mut fallback = crate::ModelUsage {
            input_tokens: 8,
            output_tokens: 5,
            ..Default::default()
        };
        apply_iterations(
            &mut fallback,
            &json!([
                {"type":"message","input_tokens":7,"output_tokens":0},
                {"type":"fallback_message","input_tokens":8,"output_tokens":5}
            ]),
        )
        .unwrap();
        assert_eq!((fallback.input_tokens, fallback.output_tokens), (8, 5));
    }

    #[test]
    fn invalid_or_overflowing_usage_is_never_verified() {
        for iterations in [
            json!({}),
            json!([{"type":"compaction","input_tokens":-1,"output_tokens":1}]),
            json!([
                {"type":"message","input_tokens":u64::MAX,"output_tokens":0},
                {"type":"compaction","input_tokens":1,"output_tokens":0}
            ]),
        ] {
            assert!(apply_iterations(&mut crate::ModelUsage::default(), &iterations).is_err());
        }
    }
}
