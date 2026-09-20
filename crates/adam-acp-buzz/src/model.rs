//! Projects adam's authored model as Buzz's one fixed, uneditable model choice
//! (`eve-buzz-acp-adapter/src/model.ts`).
//!
//! Buzz custom harnesses currently require client-managed model selection, but adam (like eve)
//! pins the model in the agent's own source. Rather than let Buzz's model field silently do
//! nothing, the proxy answers Buzz's model-discovery and model-selection calls with a single
//! option — the authored model — so the field is honest about what it controls.

use serde_json::{Map, Value as JsonValue, json};

/// Config id the fixed-model option is presented under; adapter-defined (not part of the
/// `/eve/v1` wire protocol), renamed from eve's `"eve.authored_model"`.
pub const ADAM_MODEL_CONFIG_ID: &str = "adam.authored_model";

/// Builds the `session/new`/`session/set_config_option` result fields that present `model_id` as
/// Buzz's one stable and only model choice, matching eve's `fixedModelResult`.
pub fn fixed_model_result(model_id: &str) -> Map<String, JsonValue> {
    let option = json!({
        "type": "select",
        "id": ADAM_MODEL_CONFIG_ID,
        "configId": ADAM_MODEL_CONFIG_ID,
        "name": "Model",
        "displayName": "Model",
        "category": "model",
        "currentValue": model_id,
        "options": [{ "value": model_id, "name": model_id, "displayName": model_id }],
    });
    let mut result = Map::new();
    result.insert("configOptions".to_string(), json!([option]));
    result.insert(
        "models".to_string(),
        json!({
            "currentModelId": model_id,
            "availableModels": [{ "modelId": model_id, "name": model_id }],
        }),
    );
    result
}

/// True only for a no-op selection of the already-pinned `model_id`: the proxy answers these
/// itself instead of forwarding them, matching eve's `isFixedModelRequest`.
pub fn is_fixed_model_request(
    method: &str,
    params: Option<&Map<String, JsonValue>>,
    model_id: &str,
) -> bool {
    let get = |key: &str| params.and_then(|p| p.get(key));
    if method == "session/set_config_option"
        && get("configId").and_then(JsonValue::as_str) == Some(ADAM_MODEL_CONFIG_ID)
        && get("value").and_then(JsonValue::as_str) == Some(model_id)
    {
        return true;
    }
    if method == "session/set_model" && get("modelId").and_then(JsonValue::as_str) == Some(model_id)
    {
        return true;
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn projects_one_stable_and_unstable_model_choice() {
        let result = fixed_model_result("anthropic/claude-sonnet-5");
        assert_eq!(
            result["configOptions"],
            json!([{
                "type": "select",
                "id": ADAM_MODEL_CONFIG_ID,
                "configId": ADAM_MODEL_CONFIG_ID,
                "name": "Model",
                "displayName": "Model",
                "category": "model",
                "currentValue": "anthropic/claude-sonnet-5",
                "options": [{
                    "value": "anthropic/claude-sonnet-5",
                    "name": "anthropic/claude-sonnet-5",
                    "displayName": "anthropic/claude-sonnet-5",
                }],
            }])
        );
        assert_eq!(
            result["models"],
            json!({
                "currentModelId": "anthropic/claude-sonnet-5",
                "availableModels": [{ "modelId": "anthropic/claude-sonnet-5", "name": "anthropic/claude-sonnet-5" }],
            })
        );
    }

    #[test]
    fn accepts_only_no_op_selections_of_the_authored_model() {
        let mut params = Map::new();
        params.insert("configId".into(), json!(ADAM_MODEL_CONFIG_ID));
        params.insert("value".into(), json!("model-a"));
        assert!(is_fixed_model_request(
            "session/set_config_option",
            Some(&params),
            "model-a"
        ));

        let mut other = Map::new();
        other.insert("modelId".into(), json!("model-b"));
        assert!(!is_fixed_model_request(
            "session/set_model",
            Some(&other),
            "model-a"
        ));
    }
}
