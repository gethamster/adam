//! Session callback validation (`channel/session-callback.ts`).

use adam_protocol::network_address::is_reserved_ip_address;
use adam_protocol::routes::{create_eve_callback_route_path, normalize_public_eve_route_path};
use adam_protocol::{JsonValue, SessionCallback};

use crate::forwarded_principal::json_type_name;

/// Result of parsing a `callback` body field.
#[derive(Debug)]
pub enum SessionCallbackParseResult {
    Ok(SessionCallback),
    Err { message: String },
}

/// Parses a `callback` value against the strict wire schema: strict keys, non-empty strings,
/// absolute URL whose route token matches `token`, and a non-reserved host (SSRF guard: the
/// framework POSTs to this URL when delegated work settles).
pub fn parse_session_callback(value: &JsonValue) -> SessionCallbackParseResult {
    let mut issues: Vec<String> = Vec::new();
    let Some(object) = value.as_object() else {
        return SessionCallbackParseResult::Err {
            message: format!(
                "Invalid callback metadata: callback: Invalid input: expected object, received {}",
                json_type_name(value)
            ),
        };
    };
    const KNOWN: [&str; 5] = ["callId", "subagentName", "taskId", "token", "url"];
    for key in object.keys() {
        if !KNOWN.contains(&key.as_str()) {
            issues.push(format!("callback: Unrecognized key: \"{key}\""));
        }
    }
    let mut required = |key: &str| -> Option<String> {
        match object.get(key) {
            Some(JsonValue::String(s)) if !s.is_empty() => Some(s.clone()),
            Some(JsonValue::String(_)) => {
                issues.push(format!(
                    "callback.{key}: Too small: expected string to have >=1 characters"
                ));
                None
            }
            Some(other) => {
                issues.push(format!(
                    "callback.{key}: Invalid input: expected string, received {}",
                    json_type_name(other)
                ));
                None
            }
            None => {
                issues.push(format!(
                    "callback.{key}: Invalid input: expected string, received undefined"
                ));
                None
            }
        }
    };
    let call_id = required("callId");
    let subagent_name = required("subagentName");
    let token = required("token");
    let url = required("url");
    let task_id = match object.get("taskId") {
        None => None,
        Some(JsonValue::String(s)) if !s.is_empty() => Some(s.clone()),
        Some(JsonValue::String(_)) => {
            issues
                .push("callback.taskId: Too small: expected string to have >=1 characters".into());
            None
        }
        Some(other) => {
            issues.push(format!(
                "callback.taskId: Invalid input: expected string, received {}",
                json_type_name(other)
            ));
            None
        }
    };

    if issues.is_empty()
        && let (Some(token), Some(url_text)) = (&token, &url)
    {
        match url::Url::parse(url_text) {
            Err(_) => issues.push("callback.url: Callback url must be absolute.".into()),
            Ok(parsed) => {
                if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
                    issues.push("callback.url: Callback url must use http or https.".into());
                }
                if read_callback_url_token(&parsed).as_deref() != Some(token.as_str()) {
                    issues
                        .push("callback.url: Callback url token must match callback token.".into());
                }
                if parsed.host_str().is_some_and(is_reserved_ip_address) {
                    issues.push(
                        "callback.url: Callback url host must not be a private or reserved address.".into(),
                    );
                }
            }
        }
    }

    if !issues.is_empty() {
        return SessionCallbackParseResult::Err {
            message: format!("Invalid callback metadata: {}", issues.join("; ")),
        };
    }
    match (call_id, subagent_name, token, url) {
        (Some(call_id), Some(subagent_name), Some(token), Some(url)) => {
            SessionCallbackParseResult::Ok(SessionCallback {
                call_id,
                subagent_name,
                task_id,
                token,
                url,
            })
        }
        _ => SessionCallbackParseResult::Err {
            message: "Invalid callback metadata: callback: Invalid input".into(),
        },
    }
}

/// Reads the token from a callback URL, locating the route suffix so a public route prefix
/// (`/eve/<name>/v1/callback/<token>`) still resolves.
pub fn read_callback_url_token(url: &url::Url) -> Option<String> {
    let token_prefix = create_eve_callback_route_path("");
    let pathname = normalize_public_eve_route_path(url.path());
    let prefix_index = pathname.rfind(&token_prefix)?;
    let encoded = &pathname[prefix_index + token_prefix.len()..];
    if encoded.is_empty() || encoded.contains('/') {
        return None;
    }
    percent_decode(encoded)
}

pub(crate) fn percent_decode(value: &str) -> Option<String> {
    let mut bytes = Vec::with_capacity(value.len());
    let raw = value.as_bytes();
    let mut i = 0;
    while i < raw.len() {
        if raw[i] == b'%' {
            let hex = raw.get(i + 1..i + 3)?;
            let byte = u8::from_str_radix(std::str::from_utf8(hex).ok()?, 16).ok()?;
            bytes.push(byte);
            i += 3;
        } else {
            bytes.push(raw[i]);
            i += 1;
        }
    }
    String::from_utf8(bytes).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_valid_callbacks_including_named_agent_mounts() {
        let value = serde_json::json!({
            "callId": "call_1",
            "subagentName": "researcher",
            "token": "tok en",
            "url": "https://parent.example/eve/billing/v1/callback/tok%20en"
        });
        let SessionCallbackParseResult::Ok(callback) = parse_session_callback(&value) else {
            panic!("expected ok");
        };
        assert_eq!(callback.token, "tok en");
        assert_eq!(callback.task_id, None);
    }

    #[test]
    fn rejects_bad_callbacks_with_formatted_messages() {
        let cases = [
            (
                serde_json::json!({ "callId": "c", "subagentName": "s", "token": "t", "url": "nope" }),
                "Invalid callback metadata: callback.url: Callback url must be absolute.",
            ),
            (
                serde_json::json!({ "callId": "c", "subagentName": "s", "token": "t", "url": "ftp://x.example/eve/v1/callback/t" }),
                "Invalid callback metadata: callback.url: Callback url must use http or https.",
            ),
            (
                serde_json::json!({ "callId": "c", "subagentName": "s", "token": "t", "url": "https://x.example/eve/v1/callback/other" }),
                "Invalid callback metadata: callback.url: Callback url token must match callback token.",
            ),
            (
                serde_json::json!({ "callId": "c", "subagentName": "s", "token": "t", "url": "http://10.0.0.1/eve/v1/callback/t" }),
                "Invalid callback metadata: callback.url: Callback url host must not be a private or reserved address.",
            ),
            (
                serde_json::json!({ "callId": "", "subagentName": "s", "token": "t", "url": "https://x.example/eve/v1/callback/t", "extra": true }),
                "Invalid callback metadata: callback: Unrecognized key: \"extra\"; callback.callId: Too small: expected string to have >=1 characters",
            ),
        ];
        for (value, expected) in cases {
            let SessionCallbackParseResult::Err { message } = parse_session_callback(&value) else {
                panic!("expected error for {value}");
            };
            assert_eq!(message, expected);
        }
    }

    // Ported 1:1 from eve `channel/session-callback.test.ts`.

    fn callback(url: &str, token: &str) -> JsonValue {
        serde_json::json!({
            "callId": "call-1",
            "subagentName": "research",
            "token": token,
            "url": url,
        })
    }

    fn is_ok(url: &str, token: &str) -> bool {
        matches!(
            parse_session_callback(&callback(url, token)),
            SessionCallbackParseResult::Ok(_)
        )
    }

    #[test]
    fn accepts_a_callback_url_mounted_at_the_origin_root() {
        assert!(is_ok(
            "https://agent.example.com/eve/v1/callback/tok123",
            "tok123"
        ));
    }

    #[test]
    fn accepts_a_callback_url_mounted_behind_a_public_route_prefix() {
        assert!(is_ok(
            "https://agent.example.com/eve/support/v1/callback/tok123",
            "tok123"
        ));
    }

    #[test]
    fn reads_the_token_from_the_last_callback_route_segment() {
        assert!(is_ok(
            "https://agent.example.com/eve/v1/callback/x/eve/v1/callback/tok123",
            "tok123"
        ));
    }

    #[test]
    fn decodes_the_encoded_token_segment_before_comparing() {
        assert!(is_ok(
            "https://agent.example.com/eve/support/v1/callback/eve%3Aparent-token",
            "eve:parent-token"
        ));
    }

    #[test]
    fn rejects_a_url_without_the_callback_route() {
        let SessionCallbackParseResult::Err { message } = parse_session_callback(&callback(
            "https://agent.example.com/eve/support/v1/session",
            "tok123",
        )) else {
            panic!("expected error");
        };
        assert!(message.contains("Callback url token must match callback token"));
    }

    #[test]
    fn rejects_a_url_whose_token_segment_does_not_match_the_token_field() {
        assert!(!is_ok(
            "https://agent.example.com/eve/support/v1/callback/other-token",
            "tok123"
        ));
    }

    #[test]
    fn rejects_an_empty_token_segment() {
        assert!(!is_ok(
            "https://agent.example.com/eve/v1/callback/",
            "tok123"
        ));
    }

    #[test]
    fn rejects_extra_path_segments_after_the_token() {
        assert!(!is_ok(
            "https://agent.example.com/eve/v1/callback/tok123/more",
            "tok123"
        ));
    }

    #[test]
    fn rejects_a_token_segment_with_invalid_percent_encoding() {
        assert!(!is_ok(
            "https://agent.example.com/eve/v1/callback/%E0%A4%A",
            "tok123"
        ));
    }
}
