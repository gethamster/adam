//! The AI Gateway model listing (`shared/gateway-model-catalog.ts` plus
//! `setup/boxes/select-model.ts`'s `fetchGatewayCatalog`).
//!
//! [`crate::catalog`] reads the gateway's *provider* catalog (`/v1/models/catalog`) for
//! context-window metadata. The `/model` picker instead lists what a user can choose from — the
//! `/v1/models` listing, whose entries carry a display name, a model type, catalog tags
//! (`reasoning`, `web-search`, ...), a release timestamp and per-tier pricing. This module is
//! that listing's schema and fetch; the picker-specific filtering and ordering stay with the
//! TUI.

use std::collections::BTreeMap;
use std::time::Duration;

use adam_protocol::JsonValue;
use serde::Deserialize;

use crate::error::{ModelError, ModelResult};
use crate::http;
use crate::providers::gateway::AI_GATEWAY_MODELS_URL;

/// eve's `FETCH_TIMEOUT_MS`: how long the picker waits for the listing before falling back.
pub const GATEWAY_MODELS_FETCH_TIMEOUT: Duration = Duration::from_millis(5000);

/// Per-model pricing, narrowed to what the picker reads (eve's `pricing.service_tiers`).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct GatewayCatalogPricing {
    /// Service tiers the Gateway prices for the model, keyed by tier name (`priority`, ...).
    pub service_tiers: Option<BTreeMap<String, JsonValue>>,
}

/// One model entry from the AI Gateway listing (eve's `GatewayCatalogModel`).
#[derive(Clone, Debug, PartialEq)]
pub struct GatewayCatalogModel {
    /// The canonical `provider/model` id.
    pub id: String,
    /// The display name.
    pub name: String,
    /// The model type (`language`, `embedding`, `image`, ...).
    pub model_type: String,
    /// The owning provider, as the Gateway reports it.
    pub owned_by: String,
    /// When the model was released, as a Unix timestamp; `None` when absent or malformed.
    pub released: Option<f64>,
    /// Catalog tags; `None` when absent or malformed.
    pub tags: Option<Vec<String>>,
    /// Pricing; `None` when absent or malformed.
    pub pricing: Option<GatewayCatalogPricing>,
}

#[derive(Deserialize)]
struct RequiredFields {
    id: String,
    name: String,
    #[serde(rename = "type")]
    model_type: String,
    owned_by: String,
}

/// eve's per-entry schema: the four identity fields are required (an entry missing one is
/// skipped), while `released`, `tags` and `pricing` fall back to "absent" when malformed
/// (`.optional().catch(undefined)`), so one odd optional field never costs the whole entry.
fn parse_entry(entry: &JsonValue) -> Option<GatewayCatalogModel> {
    let required: RequiredFields = serde_json::from_value(entry.clone()).ok()?;
    let released = entry
        .get("released")
        .and_then(JsonValue::as_f64)
        .filter(|value| value.is_finite());
    let tags = entry.get("tags").and_then(|tags| {
        tags.as_array().and_then(|items| {
            items
                .iter()
                .map(|item| item.as_str().map(str::to_string))
                .collect::<Option<Vec<String>>>()
        })
    });
    let pricing = entry
        .get("pricing")
        .and_then(JsonValue::as_object)
        .map(|pricing| GatewayCatalogPricing {
            service_tiers: pricing
                .get("service_tiers")
                .and_then(JsonValue::as_object)
                .map(|tiers| {
                    tiers
                        .iter()
                        .map(|(key, value)| (key.clone(), value.clone()))
                        .collect()
                }),
        });
    Some(GatewayCatalogModel {
        id: required.id,
        name: required.name,
        model_type: required.model_type,
        owned_by: required.owned_by,
        released,
        tags,
        pricing,
    })
}

/// eve's `parseGatewayModelCatalog`: validates a Gateway listing response. A malformed payload
/// fails, but a malformed entry is skipped so one experimental entry shape cannot discard the
/// rest of the catalog.
pub fn parse_gateway_model_catalog(input: &JsonValue) -> ModelResult<Vec<GatewayCatalogModel>> {
    let Some(data) = input.get("data").and_then(JsonValue::as_array) else {
        return Err(ModelError::Parse {
            provider: "gateway".into(),
            message: "AI Gateway returned an invalid model catalog.".into(),
        });
    };
    Ok(data.iter().filter_map(parse_entry).collect())
}

/// eve's `fetchGatewayCatalog`: fetches and parses the Gateway's `/v1/models` listing, giving up
/// after [`GATEWAY_MODELS_FETCH_TIMEOUT`].
pub async fn fetch_gateway_models() -> ModelResult<Vec<GatewayCatalogModel>> {
    fetch_gateway_models_from(AI_GATEWAY_MODELS_URL).await
}

/// [`fetch_gateway_models`] against an explicit listing URL (tests, self-hosted gateways).
pub async fn fetch_gateway_models_from(url: &str) -> ModelResult<Vec<GatewayCatalogModel>> {
    let builder = http::client()
        .get(url)
        .timeout(GATEWAY_MODELS_FETCH_TIMEOUT);
    let response = builder.send().await.map_err(|error| ModelError::Network {
        provider: "gateway".into(),
        message: error.to_string(),
    })?;
    let status = response.status();
    if !status.is_success() {
        return Err(ModelError::Network {
            provider: "gateway".into(),
            message: format!(
                "AI Gateway model catalog request failed ({}).",
                status.as_u16()
            ),
        });
    }
    let value: JsonValue = response.json().await.map_err(|error| ModelError::Parse {
        provider: "gateway".into(),
        message: error.to_string(),
    })?;
    parse_gateway_model_catalog(&value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// eve `select-model.test.ts`: "identifies eve when fetching the AI Gateway catalog".
    #[tokio::test]
    async fn identifies_eve_when_fetching_the_catalog() {
        use wiremock::matchers::{header, method};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(header("user-agent", http::USER_AGENT))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "data": [] })))
            .expect(1)
            .mount(&server)
            .await;

        let models = fetch_gateway_models_from(&server.uri())
            .await
            .expect("fetch");
        assert!(models.is_empty());
    }

    /// eve `select-model.test.ts`: "falls back to the static shortlist when the catalog fetch
    /// fails" — the fetch half; [`crate::gateway_models`]'s own failure becomes the picker's
    /// `None` (`adam-tui`'s `live_model_catalog`), which the picker's
    /// `falls_back_to_the_static_shortlist_without_a_catalog_or_matches` test already covers.
    #[tokio::test]
    async fn a_failed_request_is_reported_as_a_network_error() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(500))
            .mount(&server)
            .await;

        let error = fetch_gateway_models_from(&server.uri())
            .await
            .expect_err("500 is a failure");
        assert!(matches!(error, ModelError::Network { .. }));
    }

    /// eve `select-model.test.ts`: "rejects a catalog payload without a data array".
    #[test]
    fn a_malformed_payload_is_rejected() {
        let error = parse_gateway_model_catalog(&json!({ "models": [] })).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("AI Gateway returned an invalid model catalog.")
        );
    }

    /// eve `select-model.test.ts`: "skips malformed catalog entries instead of rejecting the
    /// whole catalog".
    #[test]
    fn a_malformed_entry_is_skipped_without_discarding_the_rest() {
        let catalog = parse_gateway_model_catalog(&json!({
            "data": [
                { "id": "openai/gpt-5.5", "name": "GPT-5.5", "type": "language", "owned_by": "openai" },
                { "id": 42 },
                { "name": "No id", "type": "language", "owned_by": "x" },
            ]
        }))
        .unwrap();
        assert_eq!(catalog.len(), 1);
        assert_eq!(catalog[0].id, "openai/gpt-5.5");
        assert_eq!(catalog[0].model_type, "language");
    }

    /// eve `select-model.test.ts`: "keeps a model when only its optional catalog metadata is
    /// malformed".
    #[test]
    fn malformed_optional_fields_fall_back_to_absent() {
        let catalog = parse_gateway_model_catalog(&json!({
            "data": [{
                "id": "anthropic/claude-opus-4.8",
                "name": "Claude Opus 4.8",
                "type": "language",
                "owned_by": "anthropic",
                "released": "yesterday",
                "tags": [1, 2],
                "pricing": "free",
            }]
        }))
        .unwrap();
        assert_eq!(catalog[0].released, None);
        assert_eq!(catalog[0].tags, None);
        assert_eq!(catalog[0].pricing, None);
    }

    #[test]
    fn well_formed_optional_fields_are_kept() {
        let catalog = parse_gateway_model_catalog(&json!({
            "data": [{
                "id": "openai/gpt-5.5",
                "name": "GPT-5.5",
                "type": "language",
                "owned_by": "openai",
                "released": 1_760_000_000,
                "tags": ["reasoning", "web-search"],
                "pricing": { "input": "0.1", "service_tiers": { "priority": { "input": "0.2" } } },
            }]
        }))
        .unwrap();
        let model = &catalog[0];
        assert_eq!(model.released, Some(1_760_000_000.0));
        assert_eq!(
            model.tags.as_deref(),
            Some(&["reasoning".to_string(), "web-search".to_string()][..])
        );
        let tiers = model
            .pricing
            .as_ref()
            .and_then(|pricing| pricing.service_tiers.as_ref())
            .expect("tiers");
        assert!(tiers.contains_key("priority"));
    }
}
