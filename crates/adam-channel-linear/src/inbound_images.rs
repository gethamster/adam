//! Ports eve's `public/channels/linear/inbound-images.ts`.

use std::sync::LazyLock;

use adam_protocol::{FileData, UserContent, UserContentPart};
use futures::future::join_all;
use regex::Regex;
use url::Url;

use crate::auth::{LinearChannelCredentials, resolve_linear_access_token};

const LINEAR_UPLOAD_ORIGIN: &str = "https://uploads.linear.app";

static MARKDOWN_IMAGE_PATTERN: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"!\[([^\]\r\n]*)\]\(\s*(?:<([^>\r\n]+)>|([^\s)\r\n]+))(?:\s+(?:"[^"\r\n]*"|'[^'\r\n]*'|\([^)\r\n]*\)))?\s*\)"#,
    )
    .expect("static markdown image pattern is valid")
});

/// One trusted Linear upload referenced by markdown image syntax.
///
/// `start`/`end` are byte offsets into the source markdown (Rust string indexing), the natural
/// analog of eve's UTF-16 code-unit offsets into the JS string of the same markdown.
#[derive(Clone, Debug, PartialEq)]
pub struct LinearUploadImageReference {
    pub alt_text: String,
    pub end: usize,
    pub start: usize,
    pub url: Url,
}

/// Extracts markdown image references that target Linear's exact upload origin.
pub fn extract_linear_upload_image_references(markdown: &str) -> Vec<LinearUploadImageReference> {
    let mut references = Vec::new();
    for captures in MARKDOWN_IMAGE_PATTERN.captures_iter(markdown) {
        let whole = captures.get(0).expect("group 0 always matches");
        let href = captures.get(2).or_else(|| captures.get(3));
        let Some(href) = href else { continue };
        let Some(url) = parse_linear_upload_url(href.as_str()) else {
            continue;
        };
        references.push(LinearUploadImageReference {
            alt_text: captures
                .get(1)
                .map(|m| m.as_str().to_string())
                .unwrap_or_default(),
            end: whole.end(),
            start: whole.start(),
            url,
        });
    }
    references
}

/// Options for [`attach_linear_inbound_images`].
#[derive(Clone, Default)]
pub struct LinearInboundImagesOptions {
    pub credentials: Option<LinearChannelCredentials>,
    /// Test-only seam: rewrites the scheme+authority of an already-validated, trusted upload URL
    /// to this base before issuing the request (path and query are preserved). Lets tests route
    /// real HTTP requests to a `wiremock` server while the security-relevant origin check in
    /// [`parse_linear_upload_url`] still runs against the real `https://uploads.linear.app`
    /// origin — production callers leave this `None`.
    pub base_url_override: Option<String>,
}

/// Adds authenticated Linear upload images to otherwise text-only inbound content.
pub async fn attach_linear_inbound_images(
    content: UserContent,
    options: &LinearInboundImagesOptions,
) -> UserContent {
    let UserContent::Text(markdown) = content else {
        return content;
    };

    let references = extract_linear_upload_image_references(&markdown);
    if references.is_empty() {
        return UserContent::Text(markdown);
    }

    let env = crate::auth::credentials_env(options.credentials.as_ref());
    let token = match resolve_linear_access_token(
        options
            .credentials
            .as_ref()
            .and_then(|credentials| credentials.access_token.as_ref()),
        env.as_ref(),
    )
    .await
    {
        Ok(token) => token,
        Err(_) => return UserContent::Text(markdown),
    };

    let client = image_fetch_client();
    let fetches = references.iter().map(|reference| {
        fetch_linear_upload_image(
            &reference.url,
            &token,
            &client,
            options.base_url_override.as_deref(),
        )
    });
    let files = join_all(fetches).await;
    if files.iter().all(Option::is_none) {
        return UserContent::Text(markdown);
    }

    build_linear_image_content(&markdown, &references, files)
}

fn image_fetch_client() -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap_or_default()
}

/// Rejects everything except `https://uploads.linear.app` exactly: no subdomain/suffix
/// lookalikes, no userinfo, no non-default port, no alternate scheme.
fn parse_linear_upload_url(href: &str) -> Option<Url> {
    let url = Url::parse(href).ok()?;
    let trusted_origin = Url::parse(LINEAR_UPLOAD_ORIGIN)
        .expect("constant origin is valid")
        .origin();
    if url.origin() != trusted_origin || !url.username().is_empty() || url.password().is_some() {
        return None;
    }
    Some(url)
}

async fn fetch_linear_upload_image(
    url: &Url,
    token: &str,
    client: &reqwest::Client,
    base_url_override: Option<&str>,
) -> Option<UserContentPart> {
    // Defense in depth: re-validate the trusted origin even though every caller already filtered
    // through `extract_linear_upload_image_references` (mirrors eve calling
    // `parseLinearUploadUrl` again inside `fetchLinearUploadImage`).
    parse_linear_upload_url(url.as_str())?;

    let request_url = match base_url_override {
        Some(base) => rewrite_origin(url, base)?,
        None => url.clone(),
    };

    let response = client
        .get(request_url)
        .header("accept", "image/*")
        .header("authorization", format!("Bearer {token}"))
        .send()
        .await
        .ok()?;
    if !response.status().is_success() {
        return None;
    }

    let media_type = read_image_media_type(
        response
            .headers()
            .get("content-type")
            .and_then(|value| value.to_str().ok()),
    )?;
    let bytes = response.bytes().await.ok()?;
    Some(UserContentPart::File {
        data: FileData::Bytes(bytes.to_vec()),
        filename: None,
        media_type,
        provider_options: None,
    })
}

/// Rewrites `url`'s scheme+authority to `base`'s, keeping `url`'s path and query.
fn rewrite_origin(url: &Url, base: &str) -> Option<Url> {
    let mut rewritten = Url::parse(base).ok()?;
    rewritten.set_path(url.path());
    rewritten.set_query(url.query());
    Some(rewritten)
}

fn read_image_media_type(content_type: Option<&str>) -> Option<String> {
    let media_type = content_type?.split(';').next()?.trim().to_ascii_lowercase();
    if media_type.starts_with("image/") && media_type.len() > "image/".len() {
        Some(media_type)
    } else {
        None
    }
}

fn build_linear_image_content(
    markdown: &str,
    references: &[LinearUploadImageReference],
    files: Vec<Option<UserContentPart>>,
) -> UserContent {
    let mut cursor = 0usize;
    let mut text = String::new();
    let mut attached = Vec::new();

    for (reference, file) in references.iter().zip(files) {
        let Some(file) = file else { continue };
        text.push_str(&markdown[cursor..reference.start]);
        text.push_str(&reference.alt_text);
        cursor = reference.end;
        attached.push(file);
    }
    text.push_str(&markdown[cursor..]);

    if text.trim().is_empty() {
        return UserContent::Parts(attached);
    }
    let mut parts = vec![UserContentPart::Text {
        text,
        provider_options: None,
    }];
    parts.extend(attached);
    UserContent::Parts(parts)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::LinearAccessToken;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use wiremock::matchers::{header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[test]
    fn extracts_trusted_linear_markdown_images_and_ignores_ordinary_image_hosts() {
        let markdown = [
            r#"First ![screenshot](https://uploads.linear.app/acme/one/image.png?signature=one "One")."#,
            "Second ![diagram](<https://uploads.linear.app/acme/two/diagram.jpg?signature=two>).",
            "External ![chart](https://images.example.com/chart.png).",
        ]
        .join("\n");

        let references = extract_linear_upload_image_references(&markdown);
        let projected: Vec<(String, String)> = references
            .iter()
            .map(|reference| (reference.alt_text.clone(), reference.url.to_string()))
            .collect();
        assert_eq!(
            projected,
            vec![
                (
                    "screenshot".to_string(),
                    "https://uploads.linear.app/acme/one/image.png?signature=one".to_string()
                ),
                (
                    "diagram".to_string(),
                    "https://uploads.linear.app/acme/two/diagram.jpg?signature=two".to_string()
                ),
            ]
        );
    }

    #[tokio::test]
    async fn fetches_image_bytes_with_the_resolved_credential_and_response_media_type() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/acme/one/image.png"))
            .and(header("authorization", "Bearer linear-token"))
            .and(header("accept", "image/*"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_bytes(vec![1u8, 2, 3, 4])
                    .insert_header("content-type", "Image/PNG; charset=binary"),
            )
            .mount(&server)
            .await;

        let calls = Arc::new(AtomicUsize::new(0));
        let calls_clone = calls.clone();
        let token = LinearAccessToken::resolver(move || {
            let calls = calls_clone.clone();
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok("linear-token".to_string())
            }
        });
        let options = LinearInboundImagesOptions {
            credentials: Some(LinearChannelCredentials {
                access_token: Some(token),
                ..Default::default()
            }),
            base_url_override: Some(server.uri()),
        };

        let content = attach_linear_inbound_images(
            UserContent::text(
                "Review ![screenshot](https://uploads.linear.app/acme/one/image.png?signature=secret).",
            ),
            &options,
        )
        .await;

        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let UserContent::Parts(parts) = content else {
            panic!("expected structured content");
        };
        assert_eq!(parts.len(), 2);
        assert_eq!(
            parts[0],
            UserContentPart::Text {
                text: "Review screenshot.".to_string(),
                provider_options: None,
            }
        );
        match &parts[1] {
            UserContentPart::File {
                data, media_type, ..
            } => {
                assert_eq!(media_type, "image/png");
                assert_eq!(*data, FileData::Bytes(vec![1, 2, 3, 4]));
            }
            other => panic!("expected a file part, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn retains_surrounding_and_fallback_markdown_in_mixed_content() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/acme/one/attached.png"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_bytes(vec![7u8, 8])
                    .insert_header("content-type", "image/png"),
            )
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/acme/two/document.txt"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_string("not an image")
                    .insert_header("content-type", "text/plain"),
            )
            .mount(&server)
            .await;

        let options = LinearInboundImagesOptions {
            credentials: Some(LinearChannelCredentials {
                access_token: Some("linear-token".into()),
                ..Default::default()
            }),
            base_url_override: Some(server.uri()),
        };
        let non_image =
            "![document](https://uploads.linear.app/acme/two/document.txt?signature=two)";
        let hostile = "![external](https://images.example.com/external.png)";
        let markdown = format!(
            "Before ![attached](https://uploads.linear.app/acme/one/attached.png?signature=one) between {non_image} after {hostile}."
        );

        let content =
            attach_linear_inbound_images(UserContent::text(markdown.clone()), &options).await;
        let UserContent::Parts(parts) = content else {
            panic!("expected structured content");
        };
        assert_eq!(parts.len(), 2);
        let expected_text = format!("Before attached between {non_image} after {hostile}.");
        assert_eq!(
            parts[0],
            UserContentPart::Text {
                text: expected_text,
                provider_options: None,
            }
        );
        match &parts[1] {
            UserContentPart::File { data, .. } => assert_eq!(*data, FileData::Bytes(vec![7, 8])),
            other => panic!("expected a file part, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn preserves_markdown_when_trusted_downloads_fail_redirect_or_are_not_images() {
        let server = MockServer::start().await;
        // "failed.png" has no mock registered at all, so the request 404s (stands in for eve's
        // network failure case: either way the fetch does not yield image bytes).
        Mock::given(method("GET"))
            .and(path("/acme/two/redirect.png"))
            .respond_with(
                ResponseTemplate::new(302)
                    .insert_header("location", "https://attacker.example/image.png"),
            )
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/acme/three/readme.txt"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_string("hello")
                    .insert_header("content-type", "text/plain"),
            )
            .mount(&server)
            .await;

        let options = LinearInboundImagesOptions {
            credentials: Some(LinearChannelCredentials {
                access_token: Some("linear-token".into()),
                ..Default::default()
            }),
            base_url_override: Some(server.uri()),
        };
        let markdown = [
            "![failed](https://uploads.linear.app/acme/one/failed.png)",
            "![redirect](https://uploads.linear.app/acme/two/redirect.png)",
            "![text](https://uploads.linear.app/acme/three/readme.txt)",
        ]
        .join(" ");

        let content =
            attach_linear_inbound_images(UserContent::text(markdown.clone()), &options).await;
        assert_eq!(content, UserContent::text(markdown));
    }

    #[tokio::test]
    async fn never_resolves_or_forwards_credentials_for_hostile_lookalike_urls() {
        let markdown = [
            "![suffix](https://uploads.linear.app.attacker.example/image.png)",
            "![userinfo](https://uploads.linear.app@attacker.example/image.png)",
            "![trusted-userinfo](https://attacker@uploads.linear.app/image.png)",
            "![http](http://uploads.linear.app/image.png)",
            "![port](https://uploads.linear.app:444/image.png)",
        ]
        .join(" ");

        let calls = Arc::new(AtomicUsize::new(0));
        let calls_clone = calls.clone();
        let token = LinearAccessToken::resolver(move || {
            let calls = calls_clone.clone();
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok("linear-token".to_string())
            }
        });
        let options = LinearInboundImagesOptions {
            credentials: Some(LinearChannelCredentials {
                access_token: Some(token),
                ..Default::default()
            }),
            base_url_override: None,
        };

        let content =
            attach_linear_inbound_images(UserContent::text(markdown.clone()), &options).await;
        assert_eq!(content, UserContent::text(markdown));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
}
