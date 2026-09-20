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
