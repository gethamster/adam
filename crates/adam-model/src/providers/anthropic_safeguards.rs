//! Server-side classifier options and verdict metadata (vercel/ai#21247).
use crate::{ModelError, ModelResult};
use adam_protocol::{JsonObject, JsonValue};
use serde_json::json;

pub(super) fn normalize(body: &mut JsonObject) -> ModelResult<()> {
    if let Some(safeguards) = body.remove("safeguards") {
        let array = safeguards
            .as_array()
            .ok_or_else(|| ModelError::config("Anthropic safeguards must be an array."))?;
        let mapped = array
            .iter()
            .map(|safeguard| {
                if safeguard["type"] != "dangerous_tool_use" {
                    return Err(ModelError::config(
                        "Anthropic safeguard type must be dangerous_tool_use.",
                    ));
                }
                let mut result = json!({"type":"dangerous_tool_use"});
                if let Some(context) = safeguard
                    .get("classifier_context")
                    .or_else(|| safeguard.get("classifierContext"))
                {
                    if !context.is_object() {
                        return Err(ModelError::config(
                            "Anthropic safeguard classifier context must be an object.",
                        ));
                    }
                    result["classifier_context"] = context.clone();
                }
                Ok(result)
            })
            .collect::<ModelResult<Vec<_>>>()?;
        if !mapped.is_empty() {
            body.insert("safeguards".into(), JsonValue::Array(mapped));
        }
    }
    if let Some(betas) = body.remove("anthropicBeta")
        && !betas
            .as_array()
            .is_some_and(|betas| betas.iter().all(JsonValue::is_string))
    {
        return Err(ModelError::config(
            "Anthropic beta options must be an array of strings.",
        ));
    }
    Ok(())
}
