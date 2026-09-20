//! Transport, Host and Origin guards in front of an MCP HTTP endpoint
//! (`internal/mcp/http-security.ts`).
//!
//! Non-browser clients normally omit `Origin`; browser requests are restricted to the
//! endpoint's exact origin. Plain HTTP is accepted only on loopback.

use adam_channel::http::ChannelRequest;
use adam_channel::http::ChannelResponse;
use adam_protocol::network_address::is_loopback_hostname;
use http::StatusCode;

/// Applies the HTTP guards required in front of the MCP endpoint. `None` means the request
/// passed.
pub fn validate_mcp_http_request(request: &ChannelRequest) -> Option<ChannelResponse> {
    if let Some(failure) = validate_mcp_http_request_base(request) {
        return Some(failure);
    }

    let origin_header = request.header("origin").unwrap_or("");
    if origin_header.is_empty() {
        return None;
    }
    let Ok(origin) = url::Url::parse(origin_header) else {
        return Some(security_error(
            "Invalid Origin header.",
            StatusCode::FORBIDDEN,
        ));
    };
    if origin_of(&origin) != origin_of(&request.url) {
        return Some(security_error(
            &format!("Invalid Origin: {}", origin_of(&origin)),
            StatusCode::FORBIDDEN,
        ));
    }
    None
}

/// Applies transport and Host validation to the public OAuth discovery route without restricting
/// its Origin. The route itself supplies permissive CORS.
pub fn validate_mcp_metadata_request(request: &ChannelRequest) -> Option<ChannelResponse> {
    validate_mcp_http_request_base(request)
}

fn validate_mcp_http_request_base(request: &ChannelRequest) -> Option<ChannelResponse> {
    let target = &request.url;
    if target.scheme() != "https"
        && !(target.scheme() == "http" && is_loopback_hostname(target.host_str().unwrap_or("")))
    {
        return Some(security_error(
            "MCP endpoints require HTTPS except on loopback.",
            StatusCode::FORBIDDEN,
        ));
    }
    validate_host_header(request)
}

fn validate_host_header(request: &ChannelRequest) -> Option<ChannelResponse> {
    let host_header = request.header("host").unwrap_or("");
    if host_header.is_empty() {
        return Some(security_error("Missing Host header", StatusCode::FORBIDDEN));
    }
    let Ok(authority) = url::Url::parse(&format!("{}://{host_header}", request.url.scheme()))
    else {
        return Some(security_error("Invalid Host header", StatusCode::FORBIDDEN));
    };
    if !authority.username().is_empty()
        || authority.password().is_some()
        || authority.path() != "/"
        || authority.query().is_some()
        || authority.fragment().is_some()
        || authority_of(&authority) != authority_of(&request.url)
    {
        return Some(security_error(
            &format!("Invalid Host header: {host_header}"),
            StatusCode::FORBIDDEN,
        ));
    }
    None
}

fn origin_of(url: &url::Url) -> String {
    format!("{}://{}", url.scheme(), authority_of(url))
}

/// The authority as `URL.origin` spells it: the default port for the scheme is elided.
fn authority_of(url: &url::Url) -> String {
    match url.port() {
        Some(port) => format!("{}:{port}", url.host_str().unwrap_or("")),
        None => url.host_str().unwrap_or("").to_string(),
    }
}

/// The JSON-RPC shaped error the MCP guards answer with.
fn security_error(message: &str, status: StatusCode) -> ChannelResponse {
    ChannelResponse::json(
        status,
        &serde_json::json!({
            "error": { "code": -32_000, "message": message },
            "id": serde_json::Value::Null,
            "jsonrpc": "2.0",
        }),
    )
}

#[cfg(test)]
mod tests {
    use http::Method;

    use super::*;

    fn request(url: &str, headers: &[(&str, &str)]) -> ChannelRequest {
        let mut request = ChannelRequest::new(Method::POST, url::Url::parse(url).expect("a url"));
        for (name, value) in headers {
            request = request.with_header(Box::leak((*name).to_string().into_boxed_str()), value);
        }
        request
    }

    #[test]
    fn accepts_an_https_request_without_an_origin() {
        let request = request("https://agent.example/mcp", &[("host", "agent.example")]);
        assert!(validate_mcp_http_request(&request).is_none());
    }

    #[test]
    fn rejects_cleartext_http_off_loopback() {
        let request = request("http://agent.example/mcp", &[("host", "agent.example")]);
        let failure = validate_mcp_http_request(&request).expect("rejected");
        assert_eq!(failure.status, StatusCode::FORBIDDEN);
        let body: serde_json::Value = serde_json::from_slice(&failure.body_bytes()).expect("json");
        assert_eq!(
            body["error"]["message"],
            serde_json::json!("MCP endpoints require HTTPS except on loopback.")
        );
        assert_eq!(body["error"]["code"], serde_json::json!(-32_000));
        assert_eq!(body["jsonrpc"], serde_json::json!("2.0"));
    }

    #[test]
    fn accepts_cleartext_http_on_loopback() {
        let request = request("http://127.0.0.1:3000/mcp", &[("host", "127.0.0.1:3000")]);
        assert!(validate_mcp_http_request(&request).is_none());
    }

    #[test]
    fn rejects_a_missing_host_header() {
        let request = request("https://agent.example/mcp", &[]);
        let failure = validate_mcp_http_request(&request).expect("rejected");
        let body: serde_json::Value = serde_json::from_slice(&failure.body_bytes()).expect("json");
        assert_eq!(
            body["error"]["message"],
            serde_json::json!("Missing Host header")
        );
    }

    #[test]
    fn rejects_a_host_header_that_does_not_match_the_target() {
        let request = request("https://agent.example/mcp", &[("host", "evil.example")]);
        let failure = validate_mcp_http_request(&request).expect("rejected");
        let body: serde_json::Value = serde_json::from_slice(&failure.body_bytes()).expect("json");
        assert_eq!(
            body["error"]["message"],
            serde_json::json!("Invalid Host header: evil.example")
        );
    }

    #[test]
    fn rejects_a_host_header_carrying_credentials_or_a_path() {
        for host in ["user:pass@agent.example", "agent.example/path"] {
            let request = request("https://agent.example/mcp", &[("host", host)]);
            assert!(validate_mcp_http_request(&request).is_some(), "{host}");
        }
    }

    #[test]
    fn rejects_a_cross_origin_browser_request() {
        let request = request(
            "https://agent.example/mcp",
            &[
                ("host", "agent.example"),
                ("origin", "https://evil.example"),
            ],
        );
        let failure = validate_mcp_http_request(&request).expect("rejected");
        let body: serde_json::Value = serde_json::from_slice(&failure.body_bytes()).expect("json");
        assert_eq!(
            body["error"]["message"],
            serde_json::json!("Invalid Origin: https://evil.example")
        );
    }

    #[test]
    fn accepts_a_same_origin_browser_request() {
        let request = request(
            "https://agent.example/mcp",
            &[
                ("host", "agent.example"),
                ("origin", "https://agent.example"),
            ],
        );
        assert!(validate_mcp_http_request(&request).is_none());
    }

    #[test]
    fn rejects_an_unparseable_origin() {
        let request = request(
            "https://agent.example/mcp",
            &[("host", "agent.example"), ("origin", "not a url")],
        );
        let failure = validate_mcp_http_request(&request).expect("rejected");
        let body: serde_json::Value = serde_json::from_slice(&failure.body_bytes()).expect("json");
        assert_eq!(
            body["error"]["message"],
            serde_json::json!("Invalid Origin header.")
        );
    }

    #[test]
    fn the_metadata_route_keeps_transport_and_host_checks_but_allows_any_origin() {
        let cross_origin = request(
            "https://agent.example/.well-known/oauth-protected-resource",
            &[
                ("host", "agent.example"),
                ("origin", "https://console.example"),
            ],
        );
        assert!(validate_mcp_metadata_request(&cross_origin).is_none());

        let cleartext = request(
            "http://agent.example/.well-known/oauth-protected-resource",
            &[("host", "agent.example")],
        );
        assert!(validate_mcp_metadata_request(&cleartext).is_some());
    }
}
