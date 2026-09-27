//! Workflow run attribute normalization (`runtime/attributes/normalize.ts`, `runtime/attributes/emit.ts`).

use std::collections::BTreeMap;

/// Maximum UTF-8 byte size for one workflow run attribute value.
///
/// Mirrors `adam_workflow::model::ATTRIBUTE_VALUE_MAX_BYTES`, its source of truth: normalization
/// here must stay below the engine's own limit before the value ever reaches a workflow run, and
/// `adam-runtime` cannot depend on `adam-workflow` for its normal build, so the two crates
/// duplicate the constant instead of sharing it. `tests::drift_guard` (which pulls in
/// `adam-workflow` only as a `dev-dependency`) fails if they ever disagree.
pub const EVE_ATTRIBUTE_VALUE_MAX_BYTES: usize = 256;

/// Attribute value accepted by adam's internal attribute builders.
#[derive(Clone, Debug, PartialEq)]
pub enum EveAttributeValue {
    Text(String),
    Number(f64),
    Bool(bool),
    Undefined,
}

impl From<&str> for EveAttributeValue {
    fn from(value: &str) -> Self {
        EveAttributeValue::Text(value.to_string())
    }
}
impl From<String> for EveAttributeValue {
    fn from(value: String) -> Self {
        EveAttributeValue::Text(value)
    }
}
impl From<Option<String>> for EveAttributeValue {
    fn from(value: Option<String>) -> Self {
        value
            .map(EveAttributeValue::Text)
            .unwrap_or(EveAttributeValue::Undefined)
    }
}
impl From<bool> for EveAttributeValue {
    fn from(value: bool) -> Self {
        EveAttributeValue::Bool(value)
    }
}
impl From<u64> for EveAttributeValue {
    fn from(value: u64) -> Self {
        EveAttributeValue::Number(value as f64)
    }
}

/// Truncates a string to the UTF-8 byte budget without splitting a character.
pub fn truncate_for_tag(value: &str, max_bytes: usize) -> String {
    if max_bytes == 0 {
        return String::new();
    }
    if value.len() <= max_bytes {
        return value.to_string();
    }
    let mut end = max_bytes;
    while end > 0 && !value.is_char_boundary(end) {
        end -= 1;
    }
    value[..end].to_string()
}

/// Normalizes sparse attributes into the workflow's string-only shape: `Undefined` entries are
/// dropped, numbers and booleans are stringified, strings are truncated to the byte budget.
pub fn normalize_eve_attributes(
    attrs: &BTreeMap<String, EveAttributeValue>,
) -> BTreeMap<String, String> {
    attrs
        .iter()
        .filter_map(|(key, value)| {
            let text = match value {
                EveAttributeValue::Undefined => return None,
                EveAttributeValue::Text(text) => text.clone(),
                EveAttributeValue::Number(number) => format_js_number(*number),
                EveAttributeValue::Bool(flag) => flag.to_string(),
            };
            Some((
                key.clone(),
                truncate_for_tag(&text, EVE_ATTRIBUTE_VALUE_MAX_BYTES),
            ))
        })
        .collect()
}

fn format_js_number(value: f64) -> String {
    if value.fract() == 0.0 && value.abs() < 1e21 {
        format!("{}", value as i64)
    } else {
        value.to_string()
    }
}

/// Recorded once per process so a misconfigured attribute sink does not drown logs.
static WARNED_ABOUT_TAG_FAILURE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Logs one attribute-write failure per process (`setEveAttributes` failure policy).
pub fn warn_attribute_failure_once(keys: &[String], error: &str) {
    if !WARNED_ABOUT_TAG_FAILURE.swap(true, std::sync::atomic::Ordering::SeqCst) {
        tracing::warn!(
            ?keys,
            error,
            "[adam] set_eve_attributes failed; suppressing further warnings this process."
        );
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    #[test]
    fn normalizes_and_truncates() {
        let mut attrs = BTreeMap::new();
        attrs.insert(
            "$eve.title".to_string(),
            EveAttributeValue::Text("é".repeat(200)),
        );
        attrs.insert("$eve.count".to_string(), EveAttributeValue::Number(3.0));
        attrs.insert("$eve.flag".to_string(), EveAttributeValue::Bool(true));
        attrs.insert("$eve.none".to_string(), EveAttributeValue::Undefined);
        let normalized = normalize_eve_attributes(&attrs);
        assert_eq!(normalized.len(), 3);
        assert_eq!(normalized["$eve.count"], "3");
        assert_eq!(normalized["$eve.flag"], "true");
        assert_eq!(normalized["$eve.title"].len(), 256);
        assert_eq!(truncate_for_tag("abc", 0), "");
        assert_eq!(truncate_for_tag("héllo", 2), "h");
    }

    // ---- eve `runtime/attributes/emit.test.ts` ----
    // `setEveAttributes` forwards `normalizeEveAttributes(attrs)` to the workflow runtime with
    // `allowReservedAttributes`; the normalization is what these ports pin. The once-per-process
    // warning ("swallows runtime errors and only warns once per process") is ported below as
    // `warns_at_most_once_per_process_for_repeated_attribute_failures`, against a `tracing`
    // subscriber standing in for eve's `console.warn` spy.

    fn attrs(entries: &[(&str, EveAttributeValue)]) -> BTreeMap<String, EveAttributeValue> {
        entries
            .iter()
            .map(|(key, value)| (key.to_string(), value.clone()))
            .collect()
    }

    fn strings(entries: &[(&str, &str)]) -> BTreeMap<String, String> {
        entries
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect()
    }

    #[test]
    fn returns_the_value_unchanged_when_it_fits_within_the_byte_budget() {
        assert_eq!(truncate_for_tag("session-title", 64), "session-title");
    }

    #[test]
    fn treats_the_byte_budget_as_bytes_not_code_units() {
        let rocket = "🚀";
        let padded = format!("{}xx", rocket.repeat(2));
        let truncated = truncate_for_tag(&padded, 8);
        assert!(truncated.len() <= 8);
        assert_eq!(truncated, rocket.repeat(2));
    }

    #[test]
    fn never_splits_a_surrogate_pair_when_shrinking() {
        let truncated = truncate_for_tag("ab🚀cd", 5);
        assert!(truncated.len() <= 5);
        assert_eq!(truncated, "ab");
    }

    #[test]
    fn drift_guard() {
        assert_eq!(
            EVE_ATTRIBUTE_VALUE_MAX_BYTES,
            adam_workflow::model::ATTRIBUTE_VALUE_MAX_BYTES
        );
    }

    #[test]
    fn defaults_to_eve_attribute_value_max_bytes_when_no_limit_is_supplied() {
        let value = "x".repeat(EVE_ATTRIBUTE_VALUE_MAX_BYTES + 50);
        let normalized =
            normalize_eve_attributes(&attrs(&[("$eve.title", EveAttributeValue::Text(value))]));
        assert_eq!(
            normalized["$eve.title"].len(),
            EVE_ATTRIBUTE_VALUE_MAX_BYTES
        );
    }

    /// A negative budget is unrepresentable (`usize`); zero covers the case.
    #[test]
    fn returns_an_empty_string_when_the_budget_is_zero_or_negative() {
        assert_eq!(truncate_for_tag("hello", 0), "");
    }

    #[test]
    fn forwards_normalized_attributes_with_allow_reserved_attributes_opt_in() {
        let normalized = normalize_eve_attributes(&attrs(&[
            ("$eve.parent", "wrun_parent".into()),
            ("$eve.tool_count", EveAttributeValue::Number(3.0)),
        ]));
        assert_eq!(
            normalized,
            strings(&[("$eve.parent", "wrun_parent"), ("$eve.tool_count", "3")])
        );
    }

    #[test]
    fn stringifies_boolean_attribute_values_as_true_false() {
        let normalized = normalize_eve_attributes(&attrs(&[
            ("$eve.is_trace_content_visible", true.into()),
            ("$eve.flag", false.into()),
        ]));
        assert_eq!(
            normalized,
            strings(&[
                ("$eve.flag", "false"),
                ("$eve.is_trace_content_visible", "true")
            ])
        );
    }

    #[test]
    fn drops_undefined_values_so_callers_can_build_sparse_attribute_maps() {
        let normalized = normalize_eve_attributes(&attrs(&[
            ("$eve.parent", "wrun_parent".into()),
            ("$eve.subagent", EveAttributeValue::Undefined),
        ]));
        assert_eq!(normalized, strings(&[("$eve.parent", "wrun_parent")]));
    }

    #[test]
    fn skips_the_runtime_call_entirely_when_every_value_is_undefined() {
        let normalized =
            normalize_eve_attributes(&attrs(&[("$eve.subagent", EveAttributeValue::Undefined)]));
        assert!(normalized.is_empty());
    }

    #[test]
    fn truncates_long_string_values_to_the_per_attribute_byte_budget() {
        let long_title = "x".repeat(EVE_ATTRIBUTE_VALUE_MAX_BYTES + 10);
        let normalized = normalize_eve_attributes(&attrs(&[(
            "$eve.title",
            EveAttributeValue::Text(long_title),
        )]));
        assert_eq!(
            normalized["$eve.title"].len(),
            EVE_ATTRIBUTE_VALUE_MAX_BYTES
        );
    }

    struct WarnCounter(std::sync::Arc<AtomicUsize>);

    impl tracing::Subscriber for WarnCounter {
        fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}
        fn event(&self, _event: &tracing::Event<'_>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
        fn enter(&self, _span: &tracing::span::Id) {}
        fn exit(&self, _span: &tracing::span::Id) {}
    }

    /// eve: "swallows runtime errors and only warns once per process".
    #[test]
    fn warns_at_most_once_per_process_for_repeated_attribute_failures() {
        let count = Arc::new(AtomicUsize::new(0));
        let subscriber = WarnCounter(count.clone());
        tracing::subscriber::with_default(subscriber, || {
            warn_attribute_failure_once(&["$eve.parent".to_string()], "world adapter unhappy");
            warn_attribute_failure_once(&["$eve.parent".to_string()], "world adapter unhappy");
        });
        assert_eq!(count.load(Ordering::SeqCst), 1);
    }
}
