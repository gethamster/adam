//! Workflow run attribute normalization (`runtime/attributes/normalize.ts`, `runtime/attributes/emit.ts`).

use std::collections::BTreeMap;

/// Maximum UTF-8 byte size for one workflow run attribute value.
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
}
