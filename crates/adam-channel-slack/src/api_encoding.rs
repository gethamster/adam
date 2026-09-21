//! Slack Web API body encoding (`public/channels/slack/api-encoding.ts`).
//!
//! Slack accepts form encoding on every endpoint but JSON on only a subset
//! (`conversations.replies` rejects JSON), so every call the channel makes is form-encoded.

use adam_protocol::{JsonObject, JsonValue};

/// Content type used by [`encode_slack_api_body`].
pub const SLACK_API_CONTENT_TYPE: &str = "application/x-www-form-urlencoded";

/// One encoded Slack Web API body.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EncodedSlackApiBody {
    /// `application/x-www-form-urlencoded` payload.
    pub body: String,
    /// Always [`SLACK_API_CONTENT_TYPE`].
    pub content_type: &'static str,
}

/// `encodeSlackApiBody(body)`: scalars are stringified, everything else is JSON-encoded, and
/// `null` / absent entries are dropped.
pub fn encode_slack_api_body(body: &JsonValue) -> EncodedSlackApiBody {
    let mut serializer = url::form_urlencoded::Serializer::new(String::new());
    if let JsonValue::Object(object) = body {
        for (key, value) in object {
            match value {
                JsonValue::Null => continue,
                JsonValue::String(text) => {
                    serializer.append_pair(key, text);
                }
                JsonValue::Number(number) => {
                    serializer.append_pair(key, &number.to_string());
                }
                JsonValue::Bool(flag) => {
                    serializer.append_pair(key, if *flag { "true" } else { "false" });
                }
                other => {
                    serializer.append_pair(key, &other.to_string());
                }
            }
        }
    }
    EncodedSlackApiBody {
        body: serializer.finish(),
        content_type: SLACK_API_CONTENT_TYPE,
    }
}

/// `decodeSlackApiBody(body, contentType)`: the inverse used by eve's tests to assert what the
/// channel put on the wire. JSON bodies parse directly; form bodies parse each value as JSON when
/// it starts with `[` or `{`, else keep the raw string. Unparseable JSON falls back to the raw
/// text, exactly as eve's `parseJson` helper does.
pub fn decode_slack_api_body(body: &str, content_type: Option<&str>) -> JsonValue {
    if content_type.is_some_and(|value| value.contains("application/json")) {
        return parse_json(body);
    }
    if !content_type.is_some_and(|value| value.contains(SLACK_API_CONTENT_TYPE)) {
        return JsonValue::String(body.to_string());
    }
    let mut parsed = JsonObject::new();
    for (key, value) in url::form_urlencoded::parse(body.as_bytes()) {
        let decoded = if value.starts_with('[') || value.starts_with('{') {
            parse_json(&value)
        } else {
            JsonValue::String(value.into_owned())
        };
        parsed.insert(key.into_owned(), decoded);
    }
    JsonValue::Object(parsed)
}

fn parse_json(value: &str) -> JsonValue {
    serde_json::from_str(value).unwrap_or_else(|_| JsonValue::String(value.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn encodes_scalars_directly_and_everything_else_as_json() {
        let encoded = encode_slack_api_body(&json!({
            "channel": "C01",
            "limit": 50,
            "inclusive": true,
            "skipped": null,
            "blocks": [{ "type": "divider" }],
        }));
        assert_eq!(encoded.content_type, SLACK_API_CONTENT_TYPE);
        let decoded = decode_slack_api_body(&encoded.body, Some(SLACK_API_CONTENT_TYPE));
        assert_eq!(
            decoded,
            json!({
                "channel": "C01",
                "limit": "50",
                "inclusive": "true",
                "blocks": [{ "type": "divider" }],
            })
        );
    }

    #[test]
    fn decode_falls_back_to_the_raw_body_for_other_content_types() {
        assert_eq!(
            decode_slack_api_body("OK", Some("application/octet-stream")),
            json!("OK")
        );
        assert_eq!(
            decode_slack_api_body("{\"ok\":true}", Some("application/json")),
            json!({ "ok": true })
        );
        assert_eq!(
            decode_slack_api_body("not json", Some("application/json")),
            json!("not json")
        );
    }
}
