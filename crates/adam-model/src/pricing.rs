//! Embedded token pricing table.

use std::collections::BTreeMap;
use std::sync::LazyLock;

use serde::Deserialize;

use crate::types::ModelUsage;

const PRICING_TOML: &str = include_str!("pricing.toml");

/// USD per one million tokens.
#[derive(Clone, Copy, Debug, PartialEq, Deserialize)]
pub struct ModelPrice {
    pub input: f64,
    pub output: f64,
    #[serde(default)]
    pub cache_read: f64,
    #[serde(default)]
    pub cache_write: f64,
}

#[derive(Deserialize)]
struct PricingFile {
    #[serde(default)]
    model: Vec<PricingEntry>,
}

#[derive(Deserialize)]
struct PricingEntry {
    id: String,
    #[serde(flatten)]
    price: ModelPrice,
}

static PRICES: LazyLock<BTreeMap<String, ModelPrice>> = LazyLock::new(|| {
    let file: PricingFile = toml::from_str(PRICING_TOML).expect("pricing.toml parses");
    file.model
        .into_iter()
        .map(|entry| (entry.id, entry.price))
        .collect()
});

/// Price for a gateway-style model id (`anthropic/claude-sonnet-5`). Bare provider model ids
/// are looked up under every provider prefix as a fallback.
pub fn price_for(model_id: &str) -> Option<ModelPrice> {
    if let Some(price) = PRICES.get(model_id) {
        return Some(*price);
    }
    if model_id.contains('/') {
        return None;
    }
    PRICES
        .iter()
        .find(|(id, _)| id.rsplit('/').next() == Some(model_id))
        .map(|(_, price)| *price)
}

/// Cost of one call in USD, or `None` when the model is not priced.
pub fn estimate_cost_usd(model_id: &str, usage: &ModelUsage) -> Option<f64> {
    let price = price_for(model_id)?;
    let per_token = 1.0 / 1_000_000.0;
    Some(
        usage.input_tokens as f64 * price.input * per_token
            + usage.cache_read_tokens as f64 * price.cache_read * per_token
            + usage.cache_write_tokens as f64 * price.cache_write * per_token
            + usage.output_tokens as f64 * price.output * per_token,
    )
}

/// Every priced model id.
pub fn priced_model_ids() -> impl Iterator<Item = &'static str> {
    PRICES.keys().map(String::as_str)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prices_known_models() {
        let usage = ModelUsage {
            input_tokens: 1_000_000,
            output_tokens: 1_000_000,
            ..Default::default()
        };
        let cost = estimate_cost_usd("anthropic/claude-sonnet-5", &usage).unwrap();
        assert!((cost - 18.0).abs() < 1e-9);
        assert!(estimate_cost_usd("nobody/unknown", &usage).is_none());
        assert!(price_for("claude-sonnet-5").is_some());
    }
}
