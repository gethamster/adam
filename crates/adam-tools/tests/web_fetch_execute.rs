//! 1:1 port of eve's `execution/web-fetch/execute.test.ts` (`convertHtmlToMarkdown`,
//! `extractTextFromHtml`, `executeWebFetchTool`).
//!
//! eve mocks `requestPublicUrl` with `vi.mock`; adam injects the request function through
//! [`execute_web_fetch_tool_with`], and the fake records every call's options. A body-only
//! `new Response("...")` in eve carries `text/plain;charset=UTF-8`, so the fake responses that
//! stand in for one set that header explicitly.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use adam_tools::html::{convert_html_to_markdown, extract_text_from_html};
use adam_tools::truncate_output::{MAX_OUTPUT_BYTES, MAX_OUTPUT_LINES};
use adam_tools::web_fetch::{
    PACKAGE_USER_AGENT, PublicUrlRequestOptions, PublicUrlResponse, WebFetchFormat, WebFetchInput,
    WebFetchResult, execute_web_fetch_tool_with,
};
use parking_lot::Mutex;

// convertHtmlToMarkdown

#[test]
fn converts_headings_to_atx_style_markdown() {
    let markdown = convert_html_to_markdown("<h1>Title</h1><h2>Subtitle</h2><p>Body text.</p>");
    assert!(markdown.contains("# Title"), "{markdown}");
    assert!(markdown.contains("## Subtitle"), "{markdown}");
    assert!(markdown.contains("Body text."), "{markdown}");
}

#[test]
fn converts_links_to_markdown_syntax() {
    let markdown = convert_html_to_markdown(r#"<a href="https://example.com">Example</a>"#);
    assert!(
        markdown.contains("[Example](https://example.com)"),
        "{markdown}"
    );
}

#[test]
fn removes_script_style_meta_and_link_elements() {
    let html = [
        "<html><head>",
        r#"<meta charset="utf-8">"#,
        r#"<link rel="stylesheet" href="style.css">"#,
        "<style>body { color: red; }</style>",
        "</head><body>",
        "<script>alert('xss')</script>",
        "<p>Visible content.</p>",
        "</body></html>",
    ]
    .concat();
    let markdown = convert_html_to_markdown(&html);
    assert!(markdown.contains("Visible content."), "{markdown}");
    assert!(!markdown.contains("alert"), "{markdown}");
    assert!(!markdown.contains("color: red"), "{markdown}");
    assert!(!markdown.contains("stylesheet"), "{markdown}");
}

#[test]
fn converts_unordered_lists_with_dash_markers() {
    let markdown = convert_html_to_markdown("<ul><li>One</li><li>Two</li></ul>");
    let has = |item: &str| {
        markdown.lines().any(|line| {
            line.trim_start()
                .strip_prefix('-')
                .is_some_and(|rest| rest.starts_with(char::is_whitespace) && rest.trim() == item)
        })
    };
    assert!(has("One"), "{markdown}");
    assert!(has("Two"), "{markdown}");
}

#[test]
fn converts_fenced_code_blocks() {
    let markdown = convert_html_to_markdown("<pre><code>const x = 1;</code></pre>");
    assert!(markdown.contains("```"), "{markdown}");
    assert!(markdown.contains("const x = 1;"), "{markdown}");
}

// extractTextFromHtml

#[test]
fn strips_all_html_tags_and_returns_plain_text() {
    let text = extract_text_from_html("<h1>Title</h1><p>Body <strong>bold</strong> text.</p>");
    assert!(text.contains("Title"), "{text}");
    assert!(text.contains("Body bold text."), "{text}");
    assert!(!text.contains('<'), "{text}");
}

#[test]
fn removes_script_and_style_content_entirely() {
    let html = [
        "<p>Before</p>",
        "<script>var x = 1;</script>",
        "<style>.a { color: red; }</style>",
        "<noscript>Enable JS</noscript>",
        "<p>After</p>",
    ]
    .concat();
    let text = extract_text_from_html(&html);
    assert!(text.contains("Before"), "{text}");
    assert!(text.contains("After"), "{text}");
    assert!(!text.contains("var x"), "{text}");
    assert!(!text.contains("color: red"), "{text}");
    assert!(!text.contains("Enable JS"), "{text}");
}

#[test]
fn decodes_common_html_entities() {
    let text = extract_text_from_html("<p>A &amp; B &lt; C &gt; D &quot;E&quot; &#39;F&#39;</p>");
    assert_eq!(text, "A & B < C > D \"E\" 'F'");
}

#[test]
fn converts_block_level_tags_into_newlines() {
    let text = extract_text_from_html("<div>Line 1</div><div>Line 2</div>");
    assert!(text.contains("Line 1\nLine 2"), "{text:?}");
}

// executeWebFetchTool

/// The mocked `requestPublicUrl`: queued responses, recorded calls.
#[derive(Default)]
struct FakeRequest {
    responses: Mutex<VecDeque<PublicUrlResponse>>,
    calls: Mutex<Vec<(String, PublicUrlRequestOptions)>>,
}

impl FakeRequest {
    fn new(responses: Vec<PublicUrlResponse>) -> Arc<Self> {
        Arc::new(Self {
            responses: Mutex::new(responses.into()),
            calls: Mutex::default(),
        })
    }

    async fn execute(self: &Arc<Self>, input: WebFetchInput) -> WebFetchResult {
        let fake = self.clone();
        execute_web_fetch_tool_with(&input, None, move |url, options| {
            let fake = fake.clone();
            async move {
                fake.calls.lock().push((url.clone(), options));
                let mut response = fake
                    .responses
                    .lock()
                    .pop_front()
                    .expect("a queued response");
                response.url = url;
                Ok(response)
            }
        })
        .await
        .expect("web_fetch succeeds")
    }
}

fn response(status: u16, headers: &[(&str, &str)], body: &str) -> PublicUrlResponse {
    PublicUrlResponse {
        status,
        headers: headers
            .iter()
            .map(|(k, v)| (k.to_ascii_lowercase(), v.to_string()))
            .collect::<BTreeMap<_, _>>(),
        body: body.as_bytes().to_vec(),
        url: String::new(),
    }
}

fn input(url: &str, format: Option<WebFetchFormat>) -> WebFetchInput {
    WebFetchInput {
        format,
        timeout: None,
        url: url.into(),
    }
}

#[tokio::test]
async fn fetches_a_url_and_returns_content_in_the_default_markdown_format() {
    let fake = FakeRequest::new(vec![response(
        200,
        &[("Content-Type", "text/html; charset=utf-8")],
        "<html><body><h1>Hello</h1><p>World</p></body></html>",
    )]);
    let result = fake.execute(input("https://example.com", None)).await;
    assert_eq!(result.url, "https://example.com");
    assert!(result.content_type.contains("text/html"));
    assert!(result.content.contains("# Hello"), "{}", result.content);
    assert!(result.content.contains("World"), "{}", result.content);
}

#[tokio::test]
async fn returns_raw_html_when_format_is_html() {
    let html = "<html><body><h1>Hello</h1></body></html>";
    let fake = FakeRequest::new(vec![response(200, &[("Content-Type", "text/html")], html)]);
    let result = fake
        .execute(input("https://example.com", Some(WebFetchFormat::Html)))
        .await;
    assert_eq!(result.content, html);
}

#[tokio::test]
async fn extracts_plain_text_from_html_when_format_is_text() {
    let fake = FakeRequest::new(vec![response(
        200,
        &[("Content-Type", "text/html")],
        "<html><body><script>evil()</script><h1>Title</h1><p>Body text.</p></body></html>",
    )]);
    let result = fake
        .execute(input("https://example.com", Some(WebFetchFormat::Text)))
        .await;
    assert!(result.content.contains("Title"));
    assert!(result.content.contains("Body text."));
    assert!(!result.content.contains("evil"));
}

#[tokio::test]
async fn returns_non_html_content_as_is_regardless_of_format() {
    let json = r#"{"key": "value"}"#;
    let fake = FakeRequest::new(vec![response(
        200,
        &[("Content-Type", "application/json")],
        json,
    )]);
    let result = fake
        .execute(input("https://api.example.com/data", None))
        .await;
    assert_eq!(result.content, json);
}

#[tokio::test]
async fn returns_non_ok_responses_as_plain_text_failures() {
    let fake = FakeRequest::new(vec![response(
        404,
        &[("Content-Type", "text/plain;charset=UTF-8")],
        "Not Found",
    )]);
    let result = fake
        .execute(input("https://example.com/missing", None))
        .await;
    assert_eq!(
        result.content,
        "Request failed with status code: 404\n\nNot Found"
    );
    assert!(result.content_type.contains("text/plain"));
    assert!(!result.truncated);
    assert_eq!(result.url, "https://example.com/missing");
}

#[tokio::test]
async fn retries_with_honest_user_agent_on_cloudflare_challenge() {
    let fake = FakeRequest::new(vec![
        response(
            403,
            &[
                ("cf-mitigated", "challenge"),
                ("Content-Type", "text/plain;charset=UTF-8"),
            ],
            "Blocked",
        ),
        response(200, &[("Content-Type", "text/plain")], "OK content"),
    ]);
    let result = fake.execute(input("https://example.com", None)).await;
    assert_eq!(result.content, "OK content");
    let calls = fake.calls.lock();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[1].1.headers["User-Agent"], "eve");
    assert_eq!(PACKAGE_USER_AGENT, "eve");
}

#[tokio::test]
async fn sends_format_aware_accept_headers() {
    let fake = FakeRequest::new(vec![response(
        200,
        &[("Content-Type", "text/plain")],
        "content",
    )]);
    fake.execute(input("https://example.com", Some(WebFetchFormat::Markdown)))
        .await;
    let calls = fake.calls.lock();
    assert!(calls[0].1.headers["Accept"].contains("text/markdown"));
}

#[tokio::test]
async fn truncates_large_bodies_to_the_shared_tool_output_budget() {
    let huge = "line of content\n".repeat(MAX_OUTPUT_LINES + 500);
    let fake = FakeRequest::new(vec![response(
        200,
        &[("Content-Type", "text/plain")],
        &huge,
    )]);
    let result = fake
        .execute(input("https://example.com", Some(WebFetchFormat::Text)))
        .await;
    assert!(result.truncated);
    assert!(result.content.len() <= MAX_OUTPUT_BYTES);
    assert!(result.content.split('\n').count() <= MAX_OUTPUT_LINES + 5);
}
