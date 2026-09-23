//! Delivers one telemetry batch from the telemetry-disabled child process
//! (`cli/telemetry/flush.ts`, the hidden `adam telemetry flush <payload>` command).
//!
//! eve posts to Vercel's own collector by default. adam ships no collector, so a batch is only
//! delivered to an endpoint the operator configures with `EVE_TELEMETRY_ENDPOINT`; without one
//! the parent never spawns this child (see [`super::CliTelemetry::flush`]).

use std::time::Duration;

use serde::Deserialize;
use serde_json::Value;

const REQUEST_TIMEOUT: Duration = Duration::from_millis(1_000);

/// The endpoint override eve reads, which adam requires.
pub const TELEMETRY_ENDPOINT_ENV: &str = "EVE_TELEMETRY_ENDPOINT";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FlushPayload {
    events: Vec<Value>,
    session_id: String,
}

/// The request a payload turns into, or `None` for a malformed payload (dropped silently).
pub fn flush_request(payload_json: &str) -> Option<(String, Vec<(&'static str, String)>)> {
    let payload: FlushPayload = serde_json::from_str(payload_json).ok()?;
    let body = serde_json::to_string(&payload.events).ok()?;
    Some((
        body,
        vec![
            ("content-type", "application/json".to_string()),
            ("client-id", "eve-cli".to_string()),
            ("x-eve-cli-topic-id", "generic".to_string()),
            ("x-eve-cli-session-id", payload.session_id),
        ],
    ))
}

/// Posts the batch to `endpoint`; every failure is swallowed so telemetry never affects the
/// command's output or exit status.
pub async fn flush_cli_telemetry(payload_json: &str, endpoint: Option<&str>) {
    let (Some((body, headers)), Some(endpoint)) = (flush_request(payload_json), endpoint) else {
        return;
    };
    let Ok(client) = reqwest::Client::builder().timeout(REQUEST_TIMEOUT).build() else {
        return;
    };
    let mut request = client.post(endpoint).body(body);
    for (name, value) in headers {
        request = request.header(name, value);
    }
    let _ = request.send().await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_the_collector_request_from_a_payload() {
        let (body, headers) =
            flush_request(r#"{"events":[{"key":"command","value":"info"}],"sessionId":"s1"}"#)
                .unwrap();
        assert_eq!(body, r#"[{"key":"command","value":"info"}]"#);
        assert!(headers.contains(&("x-eve-cli-session-id", "s1".to_string())));
        assert!(headers.contains(&("client-id", "eve-cli".to_string())));
    }

    #[test]
    fn drops_malformed_payloads() {
        assert!(flush_request("not json").is_none());
        assert!(flush_request(r#"{"events":"x","sessionId":"s"}"#).is_none());
        assert!(flush_request(r#"{"events":[]}"#).is_none());
    }
}
