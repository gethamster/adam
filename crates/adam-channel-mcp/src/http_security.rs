//! Fetch-native HTTP guards run in front of the MCP dispatcher (`internal/mcp/http-security.ts`).
//!
//! Non-browser clients normally omit `Origin`; browser requests are restricted to the endpoint's
//! exact origin. Plain HTTP is accepted only on loopback.

use http::StatusCode;
use serde_json::json;

use adam_channel::http::{ChannelRequest, ChannelResponse};
use adam_protocol::network_address::is_loopback_hostname;

/// `validateMcpHttpRequest`: full guard (transport, Host, Origin) for the MCP RPC route.
pub fn validate_mcp_http_request(request: &ChannelRequest) -> Option<ChannelResponse> {
    if let Some(failure) = validate_mcp_http_request_base(request) {
        return Some(failure);
    }
    let origin_header = request.header("origin")?;
    if origin_header.is_empty() {
        return None;
    }
    let Ok(origin) = url::Url::parse(origin_header) else {
        return Some(security_error(
            "Invalid Origin header.",
            StatusCode::FORBIDDEN,
        ));
    };
    if origin.origin() != request.url.origin() {
        return Some(security_error(
            &format!("Invalid Origin: {}", origin.origin().ascii_serialization()),
            StatusCode::FORBIDDEN,
        ));
    }
    None
}

/// `validateMcpMetadataRequest`: transport and Host validation only, for the public OAuth
/// discovery route (which supplies its own permissive CORS instead of an Origin check).
pub fn validate_mcp_metadata_request(request: &ChannelRequest) -> Option<ChannelResponse> {
    validate_mcp_http_request_base(request)
}

fn validate_mcp_http_request_base(request: &ChannelRequest) -> Option<ChannelResponse> {
    let target = &request.url;
    let is_https = target.scheme() == "https";
    let is_loopback_http =
        target.scheme() == "http" && target.host_str().is_some_and(is_loopback_hostname);
    if !is_https && !is_loopback_http {
        return Some(security_error(
            "MCP endpoints require HTTPS except on loopback.",
            StatusCode::FORBIDDEN,
        ));
    }
    validate_host_header(request, target)
}

fn validate_host_header(request: &ChannelRequest, target: &url::Url) -> Option<ChannelResponse> {
    let Some(host_header) = request.header("host") else {
        return Some(security_error("Missing Host header", StatusCode::FORBIDDEN));
    };
    if host_header.is_empty() {
        return Some(security_error("Missing Host header", StatusCode::FORBIDDEN));
    }
    let authority = match url::Url::parse(&format!("{}://{}", target.scheme(), host_header)) {
        Ok(url) => url,
        Err(_) => {
            return Some(security_error("Invalid Host header", StatusCode::FORBIDDEN));
        }
    };
    let host_matches =
        authority.host_str() == target.host_str() && authority.port() == target.port();
    if !authority.username().is_empty()
        || authority.password().is_some()
        || authority.path() != "/"
        || authority.query().is_some()
        || authority.fragment().is_some()
        || !host_matches
    {
        return Some(security_error(
            &format!("Invalid Host header: {host_header}"),
            StatusCode::FORBIDDEN,
        ));
    }
    None
}

fn security_error(message: &str, status: StatusCode) -> ChannelResponse {
    ChannelResponse::json(
        status,
        &json!({
            "jsonrpc": "2.0",
            "id": serde_json::Value::Null,
            "error": { "code": -32_000, "message": message },
        }),
    )
    .with_header("content-type", "application/json")
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::Method;

    fn request(url: &str, headers: &[(&str, &str)]) -> ChannelRequest {
        let mut request = ChannelRequest::new(Method::POST, url::Url::parse(url).unwrap());
        for (name, value) in headers {
            request = request.with_header(Box::leak(name.to_string().into_boxed_str()), value);
        }
        request
    }

    #[test]
    fn accepts_https_with_a_matching_host_header_and_no_origin() {
        let request = request("https://example.com/eve/v1/mcp", &[("host", "example.com")]);
        assert!(validate_mcp_http_request(&request).is_none());
    }

    #[test]
    fn rejects_plain_http_off_loopback() {
        let request = request("http://example.com/eve/v1/mcp", &[("host", "example.com")]);
        let response = validate_mcp_http_request(&request).unwrap();
        assert_eq!(response.status, StatusCode::FORBIDDEN);
    }

    #[test]
    fn accepts_plain_http_on_loopback() {
        let request = request(
            "http://127.0.0.1:3000/eve/v1/mcp",
            &[("host", "127.0.0.1:3000")],
        );
        assert!(validate_mcp_http_request(&request).is_none());
    }

    #[test]
    fn rejects_a_mismatched_origin() {
        let request = request(
            "https://example.com/eve/v1/mcp",
            &[("host", "example.com"), ("origin", "https://evil.example")],
        );
        let response = validate_mcp_http_request(&request).unwrap();
        assert_eq!(response.status, StatusCode::FORBIDDEN);
    }

    #[test]
    fn accepts_a_matching_origin() {
        let request = request(
            "https://example.com/eve/v1/mcp",
            &[("host", "example.com"), ("origin", "https://example.com")],
        );
        assert!(validate_mcp_http_request(&request).is_none());
    }

    #[test]
    fn rejects_a_missing_host_header() {
        let request = request("https://example.com/eve/v1/mcp", &[]);
        let response = validate_mcp_http_request(&request).unwrap();
        assert_eq!(response.status, StatusCode::FORBIDDEN);
    }

    /// eve "allows plain HTTP only on loopback".
    #[test]
    fn allows_plain_http_only_on_loopback() {
        for (url, host, allowed) in [
            ("http://localhost:2117/mcp", "localhost:2117", true),
            ("http://127.0.0.7:2117/mcp", "127.0.0.7:2117", true),
            (
                "http://127.attacker.example:2117/mcp",
                "127.attacker.example:2117",
                false,
            ),
            ("http://agent.example/mcp", "agent.example", false),
        ] {
            let result = validate_mcp_http_request(&request(url, &[("host", host)]));
            assert_eq!(result.is_none(), allowed, "{url}");
        }
    }

    /// eve `internal/mcp/http-security.test.ts`.
    #[test]
    fn allows_cross_origin_oauth_metadata_discovery_while_retaining_base_guards() {
        let url = "https://agent.example/.well-known/oauth-protected-resource";
        let allowed = request(
            url,
            &[
                ("host", "agent.example"),
                ("origin", "https://client.example"),
            ],
        );
        assert!(validate_mcp_metadata_request(&allowed).is_none());
        let wrong_host = request(
            url,
            &[
                ("host", "attacker.example"),
                ("origin", "https://client.example"),
            ],
        );
        assert_eq!(
            validate_mcp_metadata_request(&wrong_host).unwrap().status,
            StatusCode::FORBIDDEN
        );
    }

    #[test]
    fn metadata_request_skips_the_origin_check() {
        let request = request(
            "https://example.com/.well-known/oauth-protected-resource",
            &[("host", "example.com"), ("origin", "https://evil.example")],
        );
        assert!(validate_mcp_metadata_request(&request).is_none());
    }
}
