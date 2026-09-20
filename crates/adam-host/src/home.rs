//! The barebones `GET /` status page (`internal/nitro/routes/index.ts`).
//!
//! Byte-for-byte port of eve's template and `resolveDeploymentUrl` logic; only the CLI hint
//! ("eve dev" → "adam dev") and docs link differ, since adam is a different CLI.

use adam_channel::http::{ChannelRequest, ChannelResponse};
use http::StatusCode;

const ADAM_DOCS_URL: &str = "https://github.com/andrewsomervell/adam";

const HOME_PAGE_HTML_TEMPLATE: &str = include_str!("home_page.html");

fn escape_html(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}

fn first_forwarded_value(request: &ChannelRequest, name: &str) -> Option<String> {
    let raw = request.header(name)?;
    let first = raw.split(',').next()?.trim();
    (!first.is_empty()).then(|| first.to_string())
}

/// `resolveDeploymentUrl`: prefers `x-forwarded-host`/`x-forwarded-proto`, then `host`, then the
/// request's own URL — so the rendered hint matches what the visitor actually typed.
fn resolve_deployment_url(request: &ChannelRequest) -> String {
    let forwarded_host = first_forwarded_value(request, "x-forwarded-host");
    let forwarded_proto = first_forwarded_value(request, "x-forwarded-proto");
    let host = forwarded_host
        .or_else(|| request.header("host").map(str::to_string))
        .unwrap_or_else(|| request.url.host_str().unwrap_or("localhost").to_string());
    let proto = forwarded_proto.unwrap_or_else(|| request.url.scheme().to_string());
    format!("{proto}://{host}")
}

/// Renders the home page HTML for one agent name and status detail.
pub fn build_home_page_html(
    name: &str,
    status_detail: &str,
    terminal_command: Option<&str>,
) -> String {
    let terminal = match terminal_command {
        None => String::new(),
        Some(command) => format!(
            "<div class=\"terminal mono\" role=\"group\" aria-label=\"Send a message from your terminal\">\n      <span class=\"terminal-prompt\" aria-hidden=\"true\">$</span>\n      <span class=\"terminal-cmd\">{}</span>\n    </div>",
            escape_html(command)
        ),
    };
    HOME_PAGE_HTML_TEMPLATE
        .replace("{{DOCS_URL}}", ADAM_DOCS_URL)
        .replace("{{AGENT_NAME}}", &escape_html(name))
        .replace("{{STATUS_DETAIL}}", &escape_html(status_detail))
        .replace("{{TERMINAL}}", &terminal)
}

/// Builds the home page response for one request (`buildHomePageResponse`).
pub fn build_home_page_response(agent_name: &str, request: &ChannelRequest) -> ChannelResponse {
    let deployment_url = resolve_deployment_url(request);
    let html = build_home_page_html(
        agent_name,
        "Agent is up and accepting messages.",
        Some(&format!("adam dev {deployment_url}")),
    );
    ChannelResponse::html(StatusCode::OK, html).with_header("cache-control", "no-store")
}

#[cfg(test)]
mod tests {
    use super::*;
    use url::Url;

    #[test]
    fn renders_agent_name_and_terminal_hint() {
        let request = ChannelRequest::new(
            http::Method::GET,
            Url::parse("http://localhost:3000/").unwrap(),
        )
        .with_header("host", "localhost:3000");
        let response = build_home_page_response("weather-agent", &request);
        assert_eq!(response.status, StatusCode::OK);
        let body = String::from_utf8(response.body_bytes().to_vec()).unwrap();
        assert!(body.contains("weather-agent"));
        assert!(body.contains("adam dev http://localhost:3000"));
        assert_eq!(response.header("cache-control"), Some("no-store"));
    }

    #[test]
    fn escapes_agent_name() {
        let html = build_home_page_html("<script>", "Ready", None);
        assert!(html.contains("&lt;script&gt;"));
        assert!(!html.contains("<script>evil"));
    }
}
