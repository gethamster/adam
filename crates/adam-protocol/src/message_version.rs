//! Normalization of older stream versions into the v25 contract (`protocol/message-version.ts`).

use crate::json::JsonValue;
use crate::message::StreamEvent;
use crate::stream_version::MessageStreamVersion;

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("{0}")]
pub struct VersionError(pub String);

/// Normalizes one event from a declared wire version into the current event contract.
pub fn normalize_message_stream_event(
    version: MessageStreamVersion,
    event: JsonValue,
) -> Result<StreamEvent, VersionError> {
    if version.is_legacy() {
        normalize_legacy_message_stream_event(Some(version), event)
    } else {
        validate_current_message_stream_event(event)
    }
}

/// Normalizes a persisted stream that may contain events written before v25.
pub fn normalize_persisted_message_stream_event(
    event: JsonValue,
) -> Result<StreamEvent, VersionError> {
    let event_type = event.get("type").and_then(JsonValue::as_str).unwrap_or("");
    let data = event.get("data");
    let has = |field: &str| data.and_then(|d| d.get(field)).is_some();
    let legacy = (event_type == "message.appended" && has("messageSoFar"))
        || (event_type == "reasoning.appended" && has("reasoningSoFar"))
        || (event_type == "action.input.appended" && has("inputTextOffset"));
    if legacy {
        normalize_legacy_message_stream_event(None, event)
    } else {
        validate_current_message_stream_event(event)
    }
}

fn source_label(version: Option<MessageStreamVersion>) -> String {
    match version {
        None => "persisted stream".to_string(),
        Some(v) => format!("stream version {}", v.as_str()),
    }
}

fn rebuild(mut event: JsonValue, keep: &[&str]) -> Result<StreamEvent, VersionError> {
    if let Some(data) = event.get_mut("data").and_then(JsonValue::as_object_mut) {
        data.retain(|k, _| keep.contains(&k.as_str()));
    }
    serde_json::from_value(event).map_err(|e| VersionError(e.to_string()))
}

fn normalize_legacy_message_stream_event(
    version: Option<MessageStreamVersion>,
    event: JsonValue,
) -> Result<StreamEvent, VersionError> {
    let event_type = event
        .get("type")
        .and_then(JsonValue::as_str)
        .unwrap_or("")
        .to_string();
    let data = event.get("data").and_then(JsonValue::as_object);
    match event_type.as_str() {
        "message.appended" => {
            let so_far = data
                .and_then(|d| d.get("messageSoFar"))
                .and_then(JsonValue::as_str);
            let delta = data
                .and_then(|d| d.get("messageDelta"))
                .and_then(JsonValue::as_str);
            assert_legacy_append_snapshot(so_far, delta, "message", version)?;
            rebuild(event, &["messageDelta", "sequence", "stepIndex", "turnId"])
        }
        "reasoning.appended" => {
            let so_far = data
                .and_then(|d| d.get("reasoningSoFar"))
                .and_then(JsonValue::as_str);
            let delta = data
                .and_then(|d| d.get("reasoningDelta"))
                .and_then(JsonValue::as_str);
            assert_legacy_append_snapshot(so_far, delta, "reasoning", version)?;
            rebuild(
                event,
                &["reasoningDelta", "sequence", "stepIndex", "turnId"],
            )
        }
        "action.input.appended" => {
            if let Some(v) = version
                && v != MessageStreamVersion::V24
            {
                return Err(VersionError(format!(
                    "Invalid action input append for stream version {}.",
                    v.as_str()
                )));
            }
            let offset = data.and_then(|d| d.get("inputTextOffset"));
            let valid = offset.and_then(JsonValue::as_i64).is_some_and(|o| o >= 0);
            if !valid {
                return Err(VersionError(format!(
                    "Invalid action input append offset for {}.",
                    source_label(version)
                )));
            }
            rebuild(
                event,
                &[
                    "callId",
                    "inputTextDelta",
                    "sequence",
                    "stepIndex",
                    "toolName",
                    "turnId",
                ],
            )
        }
        _ => serde_json::from_value(event).map_err(|e| VersionError(e.to_string())),
    }
}

fn assert_legacy_append_snapshot(
    snapshot: Option<&str>,
    delta: Option<&str>,
    stream: &str,
    version: Option<MessageStreamVersion>,
) -> Result<(), VersionError> {
    let valid =
        matches!((snapshot, delta), (Some(snapshot), Some(delta)) if snapshot.ends_with(delta));
    if valid {
        Ok(())
    } else {
        Err(VersionError(format!(
            "Invalid cumulative {stream} append for {}.",
            source_label(version)
        )))
    }
}

fn validate_current_message_stream_event(event: JsonValue) -> Result<StreamEvent, VersionError> {
    let event_type = event.get("type").and_then(JsonValue::as_str).unwrap_or("");
    let data = event.get("data").and_then(JsonValue::as_object);
    let check = |delta: &str, unsupported: &[&str], stream: &str| -> Result<(), VersionError> {
        if !data
            .and_then(|d| d.get(delta))
            .is_some_and(JsonValue::is_string)
        {
            return Err(VersionError(format!(
                "Invalid {stream} append delta for stream version 25."
            )));
        }
        for field in unsupported {
            if data.is_some_and(|d| d.contains_key(*field)) {
                return Err(VersionError(format!(
                    "Invalid {stream} append shape for stream version 25."
                )));
            }
        }
        Ok(())
    };
    match event_type {
        "message.appended" => check(
            "messageDelta",
            &["messageOffset", "messageSoFar"],
            "message",
        )?,
        "reasoning.appended" => check(
            "reasoningDelta",
            &["reasoningOffset", "reasoningSoFar"],
            "reasoning",
        )?,
        "action.input.appended" => check("inputTextDelta", &["inputTextOffset"], "action input")?,
        _ => {}
    }
    serde_json::from_value(event).map_err(|e| VersionError(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn normalizes_legacy_cumulative_appends_into_the_v25_delta_contract() {
        for version in [
            MessageStreamVersion::V21,
            MessageStreamVersion::V22,
            MessageStreamVersion::V23,
            MessageStreamVersion::V24,
        ] {
            let legacy_message = json!({
                "data": {"messageDelta": "lo", "messageSoFar": "Hello", "sequence": 3, "stepIndex": 0, "turnId": "turn_1"},
                "meta": {"at": "2026-09-02T00:00:00.000Z", "id": "evt_legacy_message"},
                "type": "message.appended"
            });
            let normalized = normalize_message_stream_event(version, legacy_message).unwrap();
            assert_eq!(
                serde_json::to_value(&normalized).unwrap(),
                json!({"type": "message.appended", "data": {"messageDelta": "lo", "sequence": 3, "stepIndex": 0, "turnId": "turn_1"}, "meta": {"at": "2026-09-02T00:00:00.000Z", "id": "evt_legacy_message"}})
            );
            let legacy_reasoning = json!({
                "data": {"reasoningDelta": "ink", "reasoningSoFar": "think", "sequence": 4, "stepIndex": 0, "turnId": "turn_1"},
                "meta": {"at": "2026-09-02T00:00:00.001Z", "id": "evt_legacy_reasoning"},
                "type": "reasoning.appended"
            });
            let normalized = normalize_persisted_message_stream_event(legacy_reasoning).unwrap();
            assert_eq!(
                serde_json::to_value(&normalized).unwrap()["data"],
                json!({"reasoningDelta": "ink", "sequence": 4, "stepIndex": 0, "turnId": "turn_1"})
            );
        }
    }

    #[test]
    fn normalizes_v24_tool_input_appends_into_plain_deltas() {
        let legacy = json!({
            "data": {"callId": "call_1", "inputTextDelta": "lo", "inputTextOffset": 3, "sequence": 4, "stepIndex": 0, "toolName": "render", "turnId": "turn_1"},
            "meta": {"at": "2026-09-02T00:00:00.001Z", "id": "evt_legacy_input"},
            "type": "action.input.appended"
        });
        let normalized = normalize_message_stream_event(MessageStreamVersion::V24, legacy).unwrap();
        assert_eq!(
            serde_json::to_value(&normalized).unwrap()["data"],
            json!({"callId": "call_1", "inputTextDelta": "lo", "sequence": 4, "stepIndex": 0, "toolName": "render", "turnId": "turn_1"})
        );
        for delta in ["", "{"] {
            let event = json!({
                "data": {"callId": "call_1", "inputTextDelta": delta, "inputTextOffset": 0, "sequence": 4, "stepIndex": 0, "toolName": "render", "turnId": "turn_1"},
                "meta": {"at": "2026-09-02T00:00:00.001Z", "id": format!("evt_{}", delta.len())},
                "type": "action.input.appended"
            });
            let normalized =
                normalize_message_stream_event(MessageStreamVersion::V24, event).unwrap();
            assert_eq!(
                serde_json::to_value(&normalized).unwrap()["data"]["inputTextDelta"],
                delta
            );
        }
    }

    #[test]
    fn rejects_append_variants_that_contradict_their_declared_stream_version() {
        let v24_tool_input = json!({
            "data": {"callId": "call_1", "inputTextDelta": "{", "inputTextOffset": 0, "sequence": 4, "stepIndex": 0, "toolName": "render", "turnId": "turn_1"},
            "meta": {"at": "2026-09-02T00:00:00.001Z", "id": "evt_v24_input"},
            "type": "action.input.appended"
        });
        assert_eq!(
            normalize_message_stream_event(MessageStreamVersion::V23, v24_tool_input).unwrap_err(),
            VersionError("Invalid action input append for stream version 23.".into())
        );
        let hybrid = json!({
            "data": {"messageDelta": "Hel", "messageSoFar": "Hel", "sequence": 1, "stepIndex": 0, "turnId": "turn_1"},
            "meta": {"at": "2026-09-02T00:00:00.000Z", "id": "evt_hybrid"},
            "type": "message.appended"
        });
        assert_eq!(
            normalize_message_stream_event(MessageStreamVersion::V25, hybrid).unwrap_err(),
            VersionError("Invalid message append shape for stream version 25.".into())
        );
        let malformed = json!({"data": {"sequence": 1, "stepIndex": 0, "turnId": "turn_1"}, "meta": {"at": "2026-09-02T00:00:00.000Z", "id": "evt_malformed"}, "type": "message.appended"});
        assert_eq!(
            normalize_message_stream_event(MessageStreamVersion::V25, malformed).unwrap_err(),
            VersionError("Invalid message append delta for stream version 25.".into())
        );
        let bad_snapshot = json!({"data": {"messageDelta": "xyz", "messageSoFar": "Hello", "sequence": 1, "stepIndex": 0, "turnId": "t"}, "meta": {"at": "x", "id": "e"}, "type": "message.appended"});
        assert_eq!(
            normalize_message_stream_event(MessageStreamVersion::V22, bad_snapshot).unwrap_err(),
            VersionError("Invalid cumulative message append for stream version 22.".into())
        );
    }
}
