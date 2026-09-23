//! Executes the `web_fetch` tool (`execution/web-fetch/execute.ts`).

use std::collections::BTreeMap;
use std::time::Duration;

use adam_definitions::context::CancelToken;
use adam_definitions::tool::ToolError;
use serde::{Deserialize, Serialize};

use crate::html::{convert_html_to_markdown, extract_text_from_html};
use crate::truncate_output::truncate_head;
use crate::web_fetch::request::{PublicUrlRequestOptions, PublicUrlResponse, request_public_url};

const MAX_RESPONSE_SIZE: usize = 5 * 1024 * 1024;
const DEFAULT_TIMEOUT_MS: u64 = 30_000;
const MAX_TIMEOUT_MS: u64 = 120_000;
/// Browser-like User-Agent used for the initial request so servers return full-fidelity content.
const BROWSER_USER_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/143.0.0.0 Safari/537.36";
/// The honest User-Agent used when Cloudflare challenges the browser-like one (eve's
/// `EVE_PACKAGE_NAME`).
pub const PACKAGE_USER_AGENT: &str = "eve";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WebFetchFormat {
    Html,
    #[default]
    Markdown,
    Text,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WebFetchInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub format: Option<WebFetchFormat>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<f64>,
    pub url: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WebFetchResult {
    pub content: String,
    pub content_type: String,
    pub truncated: bool,
    pub url: String,
}

/// Fetches the content at the given URL in the requested format, bounded to the shared tool
/// output budget.
pub async fn execute_web_fetch_tool(
    input: &WebFetchInput,
    abort: Option<CancelToken>,
) -> Result<WebFetchResult, ToolError> {
    execute_web_fetch_tool_with(input, abort, |url, options| async move {
        request_public_url(&url, &options).await
    })
    .await
}

/// [`execute_web_fetch_tool`] over an injected request function (the seam eve's tests mock
/// `requestPublicUrl` through). `request` receives the URL and the per-attempt options.
pub async fn execute_web_fetch_tool_with<F, Fut>(
    input: &WebFetchInput,
    abort: Option<CancelToken>,
    request: F,
) -> Result<WebFetchResult, ToolError>
where
    F: Fn(String, PublicUrlRequestOptions) -> Fut,
    Fut: Future<Output = Result<PublicUrlResponse, ToolError>>,
{
    let format = input.format.unwrap_or_default();
    let timeout_ms = input
        .timeout
        .map(|seconds| (seconds * 1000.0) as u64)
        .unwrap_or(DEFAULT_TIMEOUT_MS)
        .min(MAX_TIMEOUT_MS);
    let headers = build_headers(format);
    let options = PublicUrlRequestOptions {
        headers: headers.clone(),
        max_response_size: MAX_RESPONSE_SIZE,
        timeout: Duration::from_millis(timeout_ms),
        abort,
    };
    let initial = request(input.url.clone(), options.clone()).await?;
    let response = if initial.status == 403 && initial.header("cf-mitigated") == Some("challenge") {
        let mut retry_headers = headers;
        retry_headers.insert("User-Agent".into(), PACKAGE_USER_AGENT.into());
        request(
            input.url.clone(),
            PublicUrlRequestOptions {
                headers: retry_headers,
                ..options
            },
        )
        .await?
    } else {
        initial
    };
    let content_type = response.header("content-type").unwrap_or("").to_string();
    let is_html = content_type.contains("text/html");
    let body = String::from_utf8_lossy(&response.body).into_owned();
    let mut raw_content = match (format, is_html) {
        (WebFetchFormat::Markdown, true) => convert_html_to_markdown(&body),
        (WebFetchFormat::Text, true) => extract_text_from_html(&body),
        _ => body,
    };
    if !response.ok() {
        let failure = format!("Request failed with status code: {}", response.status);
        raw_content = if raw_content.is_empty() {
            failure
        } else {
            format!("{failure}\n\n{raw_content}")
        };
    }
    let truncation = truncate_head(&raw_content);
    Ok(WebFetchResult {
        content: truncation.output,
        content_type,
        truncated: truncation.truncated,
        url: input.url.clone(),
    })
}

fn build_headers(format: WebFetchFormat) -> BTreeMap<String, String> {
    let accept = match format {
        WebFetchFormat::Markdown => {
            "text/markdown;q=1.0, text/x-markdown;q=0.9, text/plain;q=0.8, text/html;q=0.7, */*;q=0.1"
        }
        WebFetchFormat::Text => "text/plain;q=1.0, text/markdown;q=0.9, text/html;q=0.8, */*;q=0.1",
        WebFetchFormat::Html => {
            "text/html;q=1.0, application/xhtml+xml;q=0.9, text/plain;q=0.8, text/markdown;q=0.7, */*;q=0.1"
        }
    };
    BTreeMap::from([
        ("Accept".to_string(), accept.to_string()),
        ("Accept-Language".to_string(), "en-US,en;q=0.9".to_string()),
        ("User-Agent".to_string(), BROWSER_USER_AGENT.to_string()),
    ])
}
