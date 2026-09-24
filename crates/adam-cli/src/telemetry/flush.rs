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

    #[cfg(test)]
    mod eve_port_tests {
        //! Port of `cli/telemetry/flush.test.ts`. "ignores an invalid payload" is
        //! `drops_malformed_payloads` above.

        use std::sync::{Arc, Mutex};

        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        use super::*;

        /// Accepts one connection, captures the raw request, and answers `200 OK`.
        async fn capture_one_request() -> (String, Arc<Mutex<Option<String>>>) {
            let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
            let url = format!("http://{}/events", listener.local_addr().expect("addr"));
            let captured = Arc::new(Mutex::new(None));
            let captured_task = captured.clone();
            tokio::spawn(async move {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                let mut buf = vec![0u8; 16 * 1024];
                let read = socket.read(&mut buf).await.unwrap_or(0);
                *captured_task.lock().expect("lock") =
                    Some(String::from_utf8_lossy(&buf[..read]).into_owned());
                let response = b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";
                let _ = socket.write_all(response).await;
                let _ = socket.shutdown().await;
            });
            (url, captured)
        }

        /// "posts a valid batch".
        #[tokio::test]
        async fn posts_a_valid_batch() {
            let (endpoint, captured) = capture_one_request().await;

            flush_cli_telemetry(
                r#"{"sessionId":"session_123","events":[{"id":"event_123","event_time":1,"key":"command","value":"info"}]}"#,
                Some(&endpoint),
            )
            .await;

            let request = captured.lock().expect("lock").take();
            let request = request.expect("the batch reached the collector");
            assert!(
                request
                    .to_ascii_lowercase()
                    .contains("x-eve-cli-session-id: session_123"),
                "{request}"
            );
        }
    }
}
