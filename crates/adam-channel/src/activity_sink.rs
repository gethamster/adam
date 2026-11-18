//! Activity sink validation (`channel/activity-sink.ts`).

use adam_protocol::network_address::is_reserved_ip_address;
use adam_protocol::routes::{EVE_ACTIVITY_ROUTE_PATTERN, normalize_public_eve_route_path};
use adam_protocol::{ActivitySinkV1, JsonValue};

use crate::BoxError;

/// Parses and validates an `activitySink` value: version 1, an absolute URL that embeds an
/// opaque activity token and does not target a reserved address.
pub fn parse_activity_sink(value: Option<&JsonValue>) -> Result<Option<ActivitySinkV1>, BoxError> {
    let Some(value) = value else {
        return Ok(None);
    };
    let parsed: ActivitySinkV1 = match value {
        JsonValue::Object(object)
            if object.len() == 2
                && object
                    .get("url")
                    .and_then(JsonValue::as_str)
                    .is_some_and(|u| !u.is_empty())
                && object.get("version").and_then(JsonValue::as_u64) == Some(1) =>
        {
            serde_json::from_value(value.clone()).map_err(|_| "Expected activitySink version 1.")?
        }
        _ => return Err("Expected activitySink version 1.".into()),
    };
    let url = url::Url::parse(&parsed.url).map_err(|_| "Activity sink url must be absolute.")?;
    let route_prefix =
        &EVE_ACTIVITY_ROUTE_PATTERN[..EVE_ACTIVITY_ROUTE_PATTERN.len() - ":token".len()];
    let pathname = normalize_public_eve_route_path(url.path());
    let route_index = pathname.rfind(route_prefix);
    let token_len = route_index.map(|index| pathname.len() - index - route_prefix.len());
    if route_index.is_none() || token_len.is_some_and(|len| len < 32) {
        return Err("Activity sink url must contain an opaque activity token.".into());
    }
    if let Some(host) = url.host_str()
        && is_reserved_ip_address(host)
    {
        return Err("Activity sink url host must not be a private or reserved address.".into());
    }
    Ok(Some(parsed))
}

/// Reads only the capability suffix of an existing native activity-route URL.
/// This diagnostic projection does not validate or authorize activity delivery.
pub fn read_activity_url_token(url: &url::Url) -> Option<String> {
    let prefix = adam_protocol::routes::create_eve_activity_route_path("");
    let pathname = normalize_public_eve_route_path(url.path());
    let index = pathname.rfind(&prefix)?;
    let encoded = &pathname[index + prefix.len()..];
    if encoded.is_empty() || encoded.contains('/') {
        return None;
    }
    crate::session_callback::percent_decode(encoded)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_sinks() {
        let token = "a".repeat(40);
        let ok = parse_activity_sink(Some(&serde_json::json!({
            "url": format!("https://agent.example/eve/v1/activity/{token}"),
            "version": 1
        })))
        .unwrap()
        .unwrap();
        assert!(ok.url.ends_with(&token));
        assert!(parse_activity_sink(None).unwrap().is_none());
        assert_eq!(
            parse_activity_sink(Some(&serde_json::json!({ "url": "x", "version": 2 })))
                .unwrap_err()
                .to_string(),
            "Expected activitySink version 1."
        );
        assert_eq!(
            parse_activity_sink(Some(
                &serde_json::json!({ "url": "/eve/v1/activity/abc", "version": 1 })
            ))
            .unwrap_err()
            .to_string(),
            "Activity sink url must be absolute."
        );
        assert_eq!(
            parse_activity_sink(Some(&serde_json::json!({ "url": "https://agent.example/eve/v1/activity/short", "version": 1 })))
                .unwrap_err()
                .to_string(),
            "Activity sink url must contain an opaque activity token."
        );
        assert_eq!(
            parse_activity_sink(Some(&serde_json::json!({ "url": format!("http://169.254.169.254/eve/v1/activity/{token}"), "version": 1 })))
                .unwrap_err()
                .to_string(),
            "Activity sink url host must not be a private or reserved address."
        );
    }

    // eve `channel/activity-sink.test.ts`: "accepts an absolute public activity capability URL"
    // and "rejects missing opaque tokens and reserved sink hosts" are covered by
    // `validates_sinks` above.

    #[test]
    fn accepts_a_compact_named_agent_activity_capability_url() {
        let sink = serde_json::json!({
            "url": "https://agent.example.com/eve/support/v1/activity/abcdefghijklmnopqrstuvwxyz123456",
            "version": 1
        });
        let parsed = parse_activity_sink(Some(&sink)).unwrap().unwrap();
        assert_eq!(serde_json::to_value(parsed).unwrap(), sink);
    }
}
