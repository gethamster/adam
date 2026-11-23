//! Plain-text conversation imported by a channel; never tool or execution authority.
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::BTreeSet;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SessionHistoryRole {
    User,
    Assistant,
}

/// One app-owned historical message. Its id annotates data, never a native delivery.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionHistoryMessage {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_id"
    )]
    pub id: Option<String>,
    pub role: SessionHistoryRole,
    pub text: String,
}

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct InvalidSessionHistoryError(String);

/// Validates both authored Rust values and deserialized collections without trimming content.
pub fn validate_session_history(
    history: &[SessionHistoryMessage],
) -> Result<(), InvalidSessionHistoryError> {
    let mut ids = BTreeSet::new();
    for (index, message) in history.iter().enumerate() {
        if message.text.trim().is_empty() {
            return Err(InvalidSessionHistoryError(format!(
                "history[{index}].text must be a non-empty string."
            )));
        }
        if let Some(id) = &message.id {
            if id.is_empty() {
                return Err(InvalidSessionHistoryError(format!(
                    "history[{index}].id must be a non-empty string."
                )));
            }
            if !ids.insert(id) {
                return Err(InvalidSessionHistoryError(format!(
                    "history[{index}].id is not unique."
                )));
            }
        }
    }
    Ok(())
}

fn deserialize_id<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<String>, D::Error> {
    String::deserialize(deserializer).map(Some)
}

/// Validates a coalesced internal input. App ids are unique within each original send,
/// while distinct deliveries may legitimately reuse the same app-owned id.
pub fn deserialize_optional_imported_history<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Vec<SessionHistoryMessage>>, D::Error> {
    let messages = Vec::<SessionHistoryMessage>::deserialize(deserializer)?;
    for message in &messages {
        validate_session_history(std::slice::from_ref(message))
            .map_err(serde::de::Error::custom)?;
    }
    Ok(Some(messages))
}

/// Absence is allowed; an explicitly supplied history must be an array, including empty.
pub fn deserialize_optional_session_history<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Vec<SessionHistoryMessage>>, D::Error> {
    let messages = Vec::<SessionHistoryMessage>::deserialize(deserializer)?;
    validate_session_history(&messages).map_err(serde::de::Error::custom)?;
    Ok(Some(messages))
}

/// The public fact contract is broader than send ingress: empty strings and repeated app IDs
/// are historical data. Validate a complete stored line before publishing any of its facts.
pub(crate) fn validate_consumed_history_in_line(
    line: &crate::StoredSessionLine,
) -> Result<(), crate::DeliveryReadError> {
    let records: &[crate::JsonValue] = match line {
        crate::StoredSessionLine::Commit(commit) => &commit.facts,
        crate::StoredSessionLine::Progress(progress) => std::slice::from_ref(&progress.progress),
    };
    let invalid = || {
        crate::DeliveryReadError::InvalidLine(
            "invalid imported history in delivery.consumed".into(),
        )
    };
    for record in records {
        if record.get("type").and_then(crate::JsonValue::as_str) != Some("delivery.consumed") {
            continue;
        }
        let Some(history) = record.get("data").and_then(|data| data.get("history")) else {
            continue;
        };
        let entries = history.as_array().ok_or_else(invalid)?;
        for entry in entries {
            if !matches!(
                entry.get("role").and_then(crate::JsonValue::as_str),
                Some("user" | "assistant")
            ) || !entry.get("text").is_some_and(crate::JsonValue::is_string)
                || !entry.get("id").is_none_or(crate::JsonValue::is_string)
            {
                return Err(invalid());
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[derive(Debug, Deserialize)]
    struct Input {
        #[serde(default, deserialize_with = "deserialize_optional_session_history")]
        history: Option<Vec<SessionHistoryMessage>>,
    }
    #[test]
    fn preserves_absent_empty_order_text_and_app_ids() {
        assert!(
            serde_json::from_value::<Input>(json!({}))
                .unwrap()
                .history
                .is_none()
        );
        assert_eq!(
            serde_json::from_value::<Input>(json!({"history":[]}))
                .unwrap()
                .history,
            Some(vec![])
        );
        let value = json!({"history":[{"id":"m1","role":"user","text":" hi "},{"role":"assistant","text":"hello"}]});
        let input = serde_json::from_value::<Input>(value.clone()).unwrap();
        assert_eq!(
            serde_json::to_value(input.history).unwrap(),
            value["history"]
        );
    }
    #[test]
    fn rejects_non_array_roles_unknown_authority_blank_text_and_duplicate_ids() {
        let invalid = [
            json!(null),
            json!({"role":"user"}),
            json!([null]),
            json!([{"role":"system","text":"x"}]),
            json!([{"role":"tool","text":"x"}]),
            json!([{"role":"user","text":"  "}]),
            json!([{"role":"user","text":42}]),
            json!([{"role":"assistant","text":"x","toolCalls":[]}]),
            json!([{"role":"user","text":"x","auth":null}]),
            json!([{"role":"user","text":"x","id":""}]),
            json!([{"role":"user","text":"x","id":null}]),
            json!([{"role":"user","text":"x","id":"a"},{"role":"assistant","text":"y","id":"a"}]),
        ];
        for history in invalid {
            assert!(
                serde_json::from_value::<Input>(json!({"history":history})).is_err(),
                "{history}"
            );
        }
    }
}
