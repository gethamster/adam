//! `activityObserver` body field parsing (`eve-channel/activity-observer-request.ts`).

use adam_channel::activity_sink::parse_activity_sink;
use adam_channel::http::{ChannelResponse, json_error};
use adam_protocol::activity::{ActivityWorkIdentityV1, parse_activity_work_identity_v1};
use adam_protocol::{ActivityObserverConfig, JsonValue, SessionCallback};
use http::StatusCode;

/// An activity observer whose work identity is present.
#[derive(Clone, Debug, PartialEq)]
pub struct BoundActivityObserverConfig {
    pub config: ActivityObserverConfig,
    pub work_identity: ActivityWorkIdentityV1,
}

/// Parses the `activityObserver` field: `Ok(None)` when absent, a 400 response when invalid.
pub fn parse_activity_observer_field(
    value: Option<&JsonValue>,
) -> Result<Option<BoundActivityObserverConfig>, ChannelResponse> {
    let Some(value) = value else {
        return Ok(None);
    };
    let Some(object) = value.as_object() else {
        return Err(invalid_activity_observer(None));
    };
    let sink = match parse_activity_sink(object.get("sink")) {
        Ok(sink) => sink,
        Err(error) => return Err(invalid_activity_observer(Some(error.to_string()))),
    };
    let work_identity = object
        .get("workIdentity")
        .and_then(parse_activity_work_identity_v1);
    let (Some(sink), Some(work_identity)) = (sink, work_identity) else {
        return Err(invalid_activity_observer(None));
    };
    Ok(Some(BoundActivityObserverConfig {
        config: ActivityObserverConfig {
            sink,
            work_identity: Some(work_identity.clone()),
        },
        work_identity,
    }))
}

/// The observer must bind to the delegated callback: same call id, same name, same origin.
pub fn validate_activity_observer_binding(
    observer: &BoundActivityObserverConfig,
    callback: Option<&SessionCallback>,
) -> Option<ChannelResponse> {
    let Some(callback) = callback else {
        return Some(invalid_binding(
            "Activity observer configuration requires a delegated session callback.",
        ));
    };
    if observer.work_identity.call_id.as_deref() != Some(callback.call_id.as_str()) {
        return Some(invalid_binding(
            "Activity observer callId must match the delegated session callback.",
        ));
    }
    if observer.work_identity.name.as_deref() != Some(callback.subagent_name.as_str()) {
        return Some(invalid_binding(
            "Activity observer name must match the delegated session callback.",
        ));
    }
    let sink_origin = url::Url::parse(&observer.config.sink.url).map(|u| u.origin());
    let callback_origin = url::Url::parse(&callback.url).map(|u| u.origin());
    if sink_origin.ok() != callback_origin.ok() {
        return Some(invalid_binding(
            "Activity observer sink must share the delegated callback origin.",
        ));
    }
    None
}

fn invalid_activity_observer(error: Option<String>) -> ChannelResponse {
    json_error(
        StatusCode::BAD_REQUEST,
        error.unwrap_or_else(|| "Invalid activity observer configuration.".to_string()),
    )
}

fn invalid_binding(error: &str) -> ChannelResponse {
    json_error(StatusCode::BAD_REQUEST, error)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sink_json() -> JsonValue {
        json!({
            "url": "https://parent.example.com/eve/v1/activity/abcdefghijklmnopqrstuvwxyz123456",
            "version": 1,
        })
    }

    fn work_identity_json() -> JsonValue {
        json!({
            "callId": "call-1",
            "id": "work:parent:turn-1:call-1",
            "kind": "remote-agent",
            "name": "researcher",
            "parentId": "root:parent:turn-1",
            "rootSessionId": "parent",
            "rootTurnId": "turn-1",
        })
    }

    fn callback() -> SessionCallback {
        SessionCallback {
            call_id: "call-1".to_string(),
            subagent_name: "researcher".to_string(),
            task_id: None,
            token: "parent-callback-token".to_string(),
            url: "https://parent.example.com/eve/v1/callback/parent-callback-token".to_string(),
        }
    }

    fn bind(sink: JsonValue, work_identity: JsonValue) -> BoundActivityObserverConfig {
        let value = json!({ "sink": sink, "workIdentity": work_identity });
        parse_activity_observer_field(Some(&value))
            .unwrap()
            .unwrap()
    }

    /// eve title: "accepts activity observer configuration bound to a delegated callback"
    #[test]
    fn accepts_activity_observer_configuration_bound_to_a_delegated_callback() {
        let bound = bind(sink_json(), work_identity_json());
        assert_eq!(bound.config.sink.url, sink_json()["url"].as_str().unwrap());
        assert_eq!(bound.work_identity.call_id.as_deref(), Some("call-1"));
        assert_eq!(bound.work_identity.name.as_deref(), Some("researcher"));
        assert!(validate_activity_observer_binding(&bound, Some(&callback())).is_none());
    }

    /// eve title: "rejects activity observer configuration without a delegated callback"
    #[test]
    fn rejects_activity_observer_configuration_without_a_delegated_callback() {
        let bound = bind(sink_json(), work_identity_json());
        let response = validate_activity_observer_binding(&bound, None).unwrap();
        assert_eq!(response.status, StatusCode::BAD_REQUEST);
    }

    /// eve `it.each` title: "rejects a mismatched %s"
    #[test]
    fn rejects_a_mismatched_call_id_or_name() {
        for field in ["callId", "name"] {
            let mut identity = work_identity_json();
            identity[field] = json!("other");
            let bound = bind(sink_json(), identity);
            let response = validate_activity_observer_binding(&bound, Some(&callback())).unwrap();
            assert_eq!(response.status, StatusCode::BAD_REQUEST, "field={field}");
        }
    }

    /// eve title: "rejects a sink on a different callback origin"
    #[test]
    fn rejects_a_sink_on_a_different_callback_origin() {
        let mut sink = sink_json();
        let url = sink["url"]
            .as_str()
            .unwrap()
            .replace("parent.example.com", "other.example.com");
        sink["url"] = json!(url);
        let bound = bind(sink, work_identity_json());
        let response = validate_activity_observer_binding(&bound, Some(&callback())).unwrap();
        assert_eq!(response.status, StatusCode::BAD_REQUEST);
    }
}
