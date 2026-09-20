//! Per-destination span redaction (`tracing/span-export-policy.ts`).

use std::sync::Arc;

use adam_protocol::ChannelAudience;

#[derive(Clone, Debug, PartialEq)]
pub enum SpanExportAttributeValue {
    String(String),
    StringArray(Vec<String>),
    Int(i64),
    IntArray(Vec<i64>),
    Float(f64),
    FloatArray(Vec<f64>),
    Bool(bool),
    BoolArray(Vec<bool>),
}

/// One span's identity and attributes, as an export policy sees it (`SpanExportContext`).
#[derive(Clone, Debug)]
pub struct SpanExportContext {
    pub attributes: std::collections::BTreeMap<String, SpanExportAttributeValue>,
    pub audience: ChannelAudience,
    pub name: String,
    pub span_id: String,
    pub trace_id: String,
}

/// Drop one span or redact its directional content for this destination (`SpanExportDecision`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SpanExportDecision {
    Emit { emit: bool },
    Redact { inputs: bool, outputs: bool },
}

/// Emit or replace one span attribute after content filtering (`SpanAttributeDecision`).
#[derive(Clone, Debug, PartialEq)]
pub enum SpanAttributeDecision {
    Emit { emit: bool },
    Replace { value: SpanExportAttributeValue },
}

pub struct SpanAttributeInput<'a> {
    pub key: &'a str,
    pub span: &'a SpanExportContext,
    pub value: &'a SpanExportAttributeValue,
}

/// Drop one span or redact its directional content for this destination (see
/// [`SpanExportPolicy::span`]).
pub type SpanExportHook = Arc<dyn Fn(&SpanExportContext) -> SpanExportDecision + Send + Sync>;
/// Emit or replace one span attribute after content filtering (see
/// [`SpanExportPolicy::attribute`]).
pub type SpanAttributeHook = Arc<dyn Fn(SpanAttributeInput) -> SpanAttributeDecision + Send + Sync>;

/// One export destination's span/attribute filtering hooks (`SpanExportPolicy`).
#[derive(Clone, Default)]
pub struct SpanExportPolicy {
    pub span: Option<SpanExportHook>,
    pub attribute: Option<SpanAttributeHook>,
}

/// Normalizes a single policy or a list into a list (`normalizeSpanExportPolicies`).
pub fn normalize_span_export_policies(
    policy: Option<Vec<SpanExportPolicy>>,
) -> Vec<SpanExportPolicy> {
    policy.unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizing_none_yields_an_empty_list() {
        assert!(normalize_span_export_policies(None).is_empty());
    }

    #[test]
    fn normalizing_a_list_keeps_its_order() {
        let policies = vec![SpanExportPolicy::default(), SpanExportPolicy::default()];
        assert_eq!(normalize_span_export_policies(Some(policies)).len(), 2);
    }
}
