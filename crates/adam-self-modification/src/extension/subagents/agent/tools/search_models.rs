//! `search_models` (`extension/subagents/agent/tools/search_models.ts`).
//!
//! eve reads the catalog shape from `shared/gateway-model-catalog.ts`. adam's `adam-model` carries
//! the *provider* catalog (`/v1/catalog`, context-window metadata) but not the `/v1/models`
//! listing shape this tool needs, so the narrowing schema is transliterated here and the endpoint
//! constant is taken from `adam_model::providers::gateway`.

use std::sync::Arc;
use std::time::Duration;

use adam_definitions::agent::DEFAULT_AGENT_MODEL_ID;
use adam_definitions::tool::{ToolDefinition, ToolError, ToolOutcome};
use adam_model::providers::gateway::AI_GATEWAY_MODELS_URL;
use adam_protocol::{JsonObject, JsonValue};
use adam_tools::schema::{described, required, schema_object, strict_object, string};
use serde::{Deserialize, Serialize};

const FETCH_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_RESULTS: usize = 20;

/// One model entry from the AI Gateway catalog response.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct GatewayCatalogModel {
    pub id: String,
    pub name: String,
    #[serde(rename = "type")]
    pub model_type: String,
    pub owned_by: String,
    #[serde(default)]
    pub released: Option<f64>,
    #[serde(default)]
    pub tags: Option<Vec<String>>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FoundModel {
    pub id: String,
    pub name: String,
    pub provider: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SearchModelsResult {
    pub models: Vec<FoundModel>,
}

/// Validates a Gateway catalog response. A malformed payload fails, but a malformed entry is
/// skipped so one experimental entry shape cannot discard the rest of the catalog.
pub fn parse_gateway_model_catalog(
    input: &JsonValue,
) -> Result<Vec<GatewayCatalogModel>, crate::SelfModificationError> {
    let Some(data) = input.get("data").and_then(JsonValue::as_array) else {
        return Err(crate::SelfModificationError::new(
            "AI Gateway returned an invalid model catalog.",
        ));
    };
    Ok(data
        .iter()
        .filter_map(|entry| serde_json::from_value::<GatewayCatalogModel>(entry.clone()).ok())
        .collect())
}

/// The same language-model eligibility `/model` applies.
pub fn search_gateway_models(models: &[GatewayCatalogModel], query: &str) -> Vec<FoundModel> {
    let needle = query.trim().to_lowercase();
    models
        .iter()
        .filter(|model| {
            model.model_type == "language"
                && (model.id == DEFAULT_AGENT_MODEL_ID
                    || model
                        .tags
                        .as_ref()
                        .is_some_and(|tags| tags.iter().any(|tag| tag == "web-search")))
                && (model.id.to_lowercase().contains(&needle)
                    || model.name.to_lowercase().contains(&needle))
        })
        .take(MAX_RESULTS)
        .map(|model| FoundModel {
            id: model.id.clone(),
            name: model.name.clone(),
            provider: model.id.split('/').next().unwrap_or_default().to_string(),
        })
        .collect()
}

pub const SEARCH_MODELS_DESCRIPTION: &str = "Search the AI Gateway model catalog. Call this to list available AI Gateway models or resolve a model to its exact ID.";

pub fn search_models_input_schema() -> JsonObject {
    schema_object(strict_object(&[required(
        "query",
        described(
            serde_json::json!({ "type": "string", "minLength": 1, "maxLength": 100 }),
            "A full model ID, model name, or short name such as 'luna'.",
        ),
    )]))
}

pub fn search_models_output_schema() -> JsonObject {
    schema_object(strict_object(&[required(
        "models",
        serde_json::json!({
            "type": "array",
            "items": strict_object(&[
                required("id", string()),
                required("name", string()),
                required("provider", string()),
            ]),
        }),
    )]))
}

#[derive(Clone, Debug, Deserialize)]
pub struct SearchModelsInput {
    pub query: String,
}

/// Queries the live AI Gateway model endpoint.
pub async fn execute_search_models(
    url: &str,
    query: &str,
) -> Result<SearchModelsResult, crate::SelfModificationError> {
    let response = reqwest::Client::new()
        .get(url)
        .timeout(FETCH_TIMEOUT)
        .send()
        .await
        .map_err(|error| crate::SelfModificationError::new(error.to_string()))?;
    if !response.status().is_success() {
        return Err(crate::SelfModificationError::new(format!(
            "AI Gateway model catalog request failed ({}).",
            response.status().as_u16()
        )));
    }
    let value: JsonValue = response
        .json()
        .await
        .map_err(|error| crate::SelfModificationError::new(error.to_string()))?;
    Ok(SearchModelsResult {
        models: search_gateway_models(&parse_gateway_model_catalog(&value)?, query),
    })
}

/// The `search_models` tool definition.
pub fn search_models() -> ToolDefinition {
    let mut definition = ToolDefinition::new(
        SEARCH_MODELS_DESCRIPTION,
        search_models_input_schema(),
        Arc::new(|input, _ctx| {
            Box::pin(async move {
                let input: SearchModelsInput = adam_tools::parse_input(input)?;
                let result = execute_search_models(AI_GATEWAY_MODELS_URL, &input.query)
                    .await
                    .map_err(|error| ToolError::message(error.to_string()))?;
                Ok(ToolOutcome::Value(adam_tools::to_output(&result)?))
            })
        }),
    );
    definition.output_schema = Some(search_models_output_schema());
    definition
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn catalog_document() -> JsonValue {
        json!({
          "data": [
            { "id": "openai/gpt-5.6-sol", "name": "GPT-5.6 Sol", "owned_by": "openai", "tags": ["web-search"], "type": "language" },
            { "id": "openai/gpt-5.6-terra", "name": "GPT-5.6 Terra", "owned_by": "openai", "tags": ["web-search"], "type": "language" },
            { "id": DEFAULT_AGENT_MODEL_ID, "name": "GPT-5.6 Luna Fast", "owned_by": "openai", "tags": [], "type": "language" },
            { "id": "openai/gpt-image-1", "name": "GPT Image", "owned_by": "openai", "tags": ["web-search"], "type": "image" }
          ]
        })
    }

    fn catalog() -> Vec<GatewayCatalogModel> {
        parse_gateway_model_catalog(&catalog_document()).unwrap()
    }

    #[test]
    fn matches_abbreviated_model_ids_from_the_model_catalog() {
        assert_eq!(
            search_gateway_models(&catalog(), "sol"),
            vec![FoundModel {
                id: "openai/gpt-5.6-sol".into(),
                name: "GPT-5.6 Sol".into(),
                provider: "openai".into(),
            }]
        );
    }

    #[test]
    fn uses_the_same_language_model_eligibility_as_model() {
        assert_eq!(
            search_gateway_models(&catalog(), "luna"),
            vec![FoundModel {
                id: DEFAULT_AGENT_MODEL_ID.into(),
                name: "GPT-5.6 Luna Fast".into(),
                provider: "openai".into(),
            }]
        );
        assert_eq!(search_gateway_models(&catalog(), "image"), Vec::new());
    }

    #[test]
    fn rejects_a_malformed_catalog() {
        let error = parse_gateway_model_catalog(&json!({ "models": [] })).unwrap_err();
        assert!(
            error.to_string().contains("invalid model catalog"),
            "{error}"
        );
    }

    #[test]
    fn skips_a_malformed_entry_without_discarding_the_catalog() {
        let models = parse_gateway_model_catalog(&json!({
            "data": [
                { "id": "openai/a", "name": "A", "owned_by": "openai", "type": "language" },
                { "id": 42 }
            ]
        }))
        .unwrap();
        assert_eq!(models.len(), 1);
    }

    #[tokio::test]
    async fn queries_the_live_ai_gateway_model_endpoint() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v1/models"))
            .respond_with(ResponseTemplate::new(200).set_body_json(catalog_document()))
            .mount(&server)
            .await;

        let result = execute_search_models(&format!("{}/v1/models", server.uri()), "sol")
            .await
            .unwrap();
        assert_eq!(
            result,
            SearchModelsResult {
                models: vec![FoundModel {
                    id: "openai/gpt-5.6-sol".into(),
                    name: "GPT-5.6 Sol".into(),
                    provider: "openai".into(),
                }]
            }
        );
    }

    #[tokio::test]
    async fn reports_a_catalog_request_failure() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v1/models"))
            .respond_with(ResponseTemplate::new(500))
            .mount(&server)
            .await;
        let error = execute_search_models(&format!("{}/v1/models", server.uri()), "sol")
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("model catalog request failed (500)"),
            "{error}"
        );
    }
}
