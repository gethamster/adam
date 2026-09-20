//! Provider-reported token usage (`shared/token-usage.ts`).

use serde::{Deserialize, Serialize};

/// Provider-reported token usage and optional model token cost totals.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TokenUsage {
    pub cache_read_tokens: u64,
    pub cache_write_tokens: u64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_usd: Option<f64>,
}

impl TokenUsage {
    /// Validates the finite/non-negative constraints eve's zod schema enforces.
    pub fn validate(&self) -> Result<(), &'static str> {
        match self.cost_usd {
            Some(cost) if !cost.is_finite() || cost < 0.0 => {
                Err("costUsd must be finite and non-negative")
            }
            _ => Ok(()),
        }
    }

    /// Adds another usage record into this one, summing cost when both carry one.
    pub fn add(&mut self, other: &TokenUsage) {
        self.cache_read_tokens += other.cache_read_tokens;
        self.cache_write_tokens += other.cache_write_tokens;
        self.input_tokens += other.input_tokens;
        self.output_tokens += other.output_tokens;
        self.cost_usd = match (self.cost_usd, other.cost_usd) {
            (Some(a), Some(b)) => Some(a + b),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        };
    }
}
