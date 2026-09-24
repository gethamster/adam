//! The barebones `GET /` status page (`internal/nitro/routes/index.ts`).
//!
//! Byte-for-byte port of eve's template and `resolveDeploymentUrl` logic; only the CLI hint
//! ("eve dev" → "adam dev"), the docs link, and the brand mark/favicon artwork differ (an
//! original adam mark, not a copy of eve's wordmark or favicon paths), since adam is a
//! different CLI and product. All 12 cases in `internal/nitro/routes/index.test.ts` are
//! ported with no adapted cases.

use adam_channel::http::{ChannelRequest, ChannelResponse};
use http::StatusCode;

const ADAM_DOCS_URL: &str = "https://github.com/gethamster/adam";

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

    fn response_for(
        url: &str,
        headers: &[(&'static str, &str)],
        agent_name: &str,
    ) -> ChannelResponse {
        let mut request = ChannelRequest::new(http::Method::GET, Url::parse(url).unwrap());
        for (name, value) in headers {
            request = request.with_header(name, value);
        }
        build_home_page_response(agent_name, &request)
    }

    fn body_of(response: &ChannelResponse) -> String {
        String::from_utf8(response.body_bytes().to_vec()).unwrap()
    }

    /// True if any `<link ...>` tag's `href` attribute starts with an `http:`/`https:` URL.
    fn has_link_tag_with_external_href(body: &str) -> bool {
        let lower = body.to_lowercase();
        let mut search_from = 0;
        while let Some(relative) = lower[search_from..].find("<link") {
            let start = search_from + relative;
            let end = lower[start..]
                .find('>')
                .map_or(lower.len(), |offset| start + offset);
            let tag = &lower[start..end];
            if tag.contains("href=\"http:")
                || tag.contains("href='http:")
                || tag.contains("href=\"https:")
                || tag.contains("href='https:")
            {
                return true;
            }
            search_from = end + 1;
        }
        false
    }

    /// True if `body` contains an opening tag `<{tag}` followed by whitespace or `>`.
    fn has_tag_start(body: &str, tag: &str) -> bool {
        let lower = body.to_lowercase();
        let needle = format!("<{tag}");
        lower.match_indices(&needle).any(|(index, _)| {
            matches!(
                lower[index + needle.len()..].chars().next(),
                Some(character) if character.is_whitespace() || character == '>'
            )
        })
    }

    #[test]
    fn returns_a_barebones_html_response() {
        let response = response_for("https://my-agent.example.com/", &[], "support-agent");
        assert_eq!(response.status, StatusCode::OK);
        assert_eq!(
            response.header("content-type"),
            Some("text/html; charset=utf-8")
        );
        assert_eq!(response.header("cache-control"), Some("no-store"));
    }

    #[test]
    fn links_out_to_the_public_docs_site() {
        let body = body_of(&response_for(
            "https://my-agent.example.com/",
            &[],
            "support-agent",
        ));
        assert!(body.contains(ADAM_DOCS_URL));
    }

    #[test]
    fn renders_the_adam_wordmark_as_an_inline_svg() {
        let body = body_of(&response_for(
            "https://my-agent.example.com/",
            &[],
            "support-agent",
        ));
        assert!(body.contains("<div class=\"brand\" aria-label=\"adam\">"));
        assert!(body.contains("viewBox=\""));
    }

    #[test]
    fn renders_the_adam_favicon_as_an_embedded_svg() {
        let body = body_of(&response_for(
            "https://my-agent.example.com/",
            &[],
            "support-agent",
        ));
        assert!(body.contains("<link rel=\"icon\" href=\"data:image/svg+xml,"));
        assert!(body.contains("type=\"image/svg+xml\">"));
    }

    #[test]
    fn renders_and_escapes_the_baked_in_agent_name() {
        let body = body_of(&response_for(
            "https://my-agent.example.com/",
            &[],
            "support\"><script>alert(1)</script>",
        ));
        assert!(body.contains("support&quot;&gt;&lt;script&gt;alert(1)&lt;/script&gt;"));
        assert!(!body.contains("<script>alert(1)</script>"));
    }

    #[test]
    fn renders_dollar_containing_values_literally() {
        let body = body_of(&response_for(
            "https://my-agent.example.com/",
            &[
                ("x-forwarded-host", "agent-$&.example"),
                ("x-forwarded-proto", "https"),
            ],
            "support-$&-agent",
        ));
        assert!(body.contains("support-$&amp;-agent"));
        assert!(body.contains("adam dev https://agent-$&amp;.example"));
        assert!(!body.contains("{{AGENT_NAME}}"));
        assert!(!body.contains("{{TERMINAL}}"));
    }

    #[test]
    fn echoes_the_deployment_origin_into_the_adam_dev_hint() {
        let body = body_of(&response_for(
            "https://my-agent.example.com/",
            &[],
            "support-agent",
        ));
        assert!(body.contains("adam dev https://my-agent.example.com"));
        assert!(!body.contains("adam dev {{DEPLOYMENT_URL}}"));
    }

    #[test]
    fn prefers_x_forwarded_host_and_proto_over_the_raw_request_url() {
        let body = body_of(&response_for(
            "http://0.0.0.0:3000/",
            &[
                ("x-forwarded-host", "agent.production.example"),
                ("x-forwarded-proto", "https"),
            ],
            "support-agent",
        ));
        assert!(body.contains("adam dev https://agent.production.example"));
        assert!(!body.contains("0.0.0.0"));
    }

    #[test]
    fn uses_the_leftmost_hop_from_a_comma_separated_x_forwarded_host() {
        let body = body_of(&response_for(
            "http://0.0.0.0:3000/",
            &[
                (
                    "x-forwarded-host",
                    "public.example, internal-edge-1, internal-edge-2",
                ),
                ("x-forwarded-proto", "https"),
            ],
            "support-agent",
        ));
        assert!(body.contains("adam dev https://public.example"));
        assert!(!body.contains("internal-edge"));
    }

    #[test]
    fn escapes_html_metacharacters_from_the_host() {
        let body = body_of(&response_for(
            "http://localhost/",
            &[
                ("x-forwarded-host", "\"><script>alert(1)</script>"),
                ("x-forwarded-proto", "https"),
            ],
            "support-agent",
        ));
        assert!(!body.contains("<script>alert(1)</script>"));
        assert!(body.contains("&lt;script&gt;"));
    }

    #[test]
    fn does_not_leak_any_agent_configuration() {
        let body = body_of(&response_for(
            "https://my-agent.example.com/",
            &[],
            "support-agent",
        ));
        let lower = body.to_lowercase();
        for needle in ["openai", "anthropic", "gpt", "claude"] {
            assert!(!lower.contains(needle), "leaked {needle}");
        }
        assert!(!lower.contains("instructions"));
        assert!(!body.contains("/eve/v1/"));
        assert!(!body.contains("__EVE_UI_AGENT_INFO_ONLY_MODE__"));
    }

    #[test]
    fn loads_no_external_assets_and_asks_search_engines_to_skip_the_page() {
        let body = body_of(&response_for(
            "https://my-agent.example.com/",
            &[],
            "support-agent",
        ));
        assert!(body.contains("<meta name=\"robots\" content=\"noindex\">"));
        assert!(body.contains("<meta name=\"referrer\" content=\"no-referrer\">"));
        assert!(!has_tag_start(&body, "script"));
        assert!(!has_tag_start(&body, "img"));
        assert!(!has_link_tag_with_external_href(&body));
        let lower = body.to_lowercase();
        assert!(!lower.contains("@import"));
        assert!(!lower.contains("url(http:"));
        assert!(!lower.contains("url(https:"));
    }
}
