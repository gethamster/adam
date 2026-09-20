//! Usage extraction helpers (`extractTokenUsageDelta`, `extractGatewayCostUsd`).

use adam_protocol::{JsonObject, JsonValue, TokenUsage};

use crate::types::ModelUsage;

/// Converts provider usage into the wire [`TokenUsage`], attaching a cost when known.
pub fn to_token_usage(usage: &ModelUsage, cost_usd: Option<f64>) -> TokenUsage {
    TokenUsage {
        cache_read_tokens: usage.cache_read_tokens,
        cache_write_tokens: usage.cache_write_tokens,
        input_tokens: usage.total_input_tokens(),
        output_tokens: usage.output_tokens,
        cost_usd: cost_usd.filter(|cost| cost.is_finite() && *cost >= 0.0),
    }
}

/// Reads `providerMetadata.gateway.cost` (number or numeric string) when a gateway reports it.
pub fn extract_gateway_cost_usd(provider_metadata: Option<&JsonObject>) -> Option<f64> {
    let gateway = provider_metadata?.get("gateway")?.as_object()?;
    match gateway.get("cost")? {
        JsonValue::Number(number) => number.as_f64().filter(|cost| cost.is_finite()),
        JsonValue::String(text) => text.parse::<f64>().ok().filter(|cost| cost.is_finite()),
        _ => None,
    }
}

/// Reads `providerMetadata.gateway.generationId`.
pub fn read_gateway_generation_id(provider_metadata: Option<&JsonObject>) -> Option<String> {
    let gateway = provider_metadata?.get("gateway")?.as_object()?;
    gateway
        .get("generationId")
        .and_then(JsonValue::as_str)
        .filter(|id| !id.is_empty())
        .map(str::to_string)
}

/// Rough token estimate: serialized JSON length / 4 (`harness/token-estimate.ts`).
pub fn estimate_tokens(value: &JsonValue) -> f64 {
    serde_json::to_string(value).map(|s| s.len()).unwrap_or(0) as f64 / 4.0
}

/// Rough token estimate for text: `max(1, ceil(len(trim) / 4))` (`estimateTokenCount`).
pub fn estimate_token_count(value: &str) -> u64 {
    std::cmp::max(1, value.trim().len().div_ceil(4)) as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn reads_gateway_cost() {
        let meta = json!({"gateway": {"cost": "0.0012", "generationId": "gen_1"}});
        let meta = meta.as_object().unwrap();
        assert_eq!(extract_gateway_cost_usd(Some(meta)), Some(0.0012));
        assert_eq!(
            read_gateway_generation_id(Some(meta)).as_deref(),
            Some("gen_1")
        );
        let bad = json!({"gateway": {"cost": "nope"}});
        assert_eq!(extract_gateway_cost_usd(bad.as_object()), None);
    }

    #[test]
    fn estimates_tokens() {
        assert_eq!(estimate_token_count(""), 1);
        assert_eq!(estimate_token_count("abcdefgh"), 2);
        assert_eq!(estimate_tokens(&json!("abcd")), 1.5);
    }
}
