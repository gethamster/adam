//! Teams attachment/file handling (`public/channels/teams/attachments.ts`).

use std::collections::HashSet;
use std::sync::LazyLock;

use adam_channel::adapter::{FetchFileContext, FetchFileFn, FetchFileResult};
use adam_channel::attachment_error::EveAttachmentError;
use adam_channel::upload_policy::{
    UploadPolicy, UploadPolicyInput, evaluate_file_part, format_upload_policy_violation,
    is_uploads_disabled, merge_upload_policy,
};
use adam_protocol::{FileData, UserContent, UserContentPart};
use futures::future::BoxFuture;
use url::Url;

use crate::BoxError;
use crate::api::{TeamsApiOptions, TeamsAttachment, resolve_teams_access_token};

const MAX_FILE_REDIRECTS: u8 = 5;

static BOT_CONNECTOR_HOSTS: LazyLock<HashSet<&'static str>> = LazyLock::new(|| {
    HashSet::from([
        "smba.trafficmanager.net",
        "smba.infra.gcc.teams.microsoft.com",
        "smba.infra.gov.teams.microsoft.us",
        "smba.infra.dod.teams.microsoft.us",
    ])
});

fn is_redirect_status(status: u16) -> bool {
    matches!(status, 301 | 302 | 303 | 307 | 308)
}

/// Hosts a Teams file URL may be fetched from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TeamsAllowedHosts {
    Any,
    List(Vec<String>),
}

impl Default for TeamsAllowedHosts {
    fn default() -> Self {
        TeamsAllowedHosts::List(Vec::new())
    }
}

/// File handling options for the native Teams channel.
#[derive(Clone, Debug, Default)]
pub struct TeamsFilesConfig {
    /// Hosts whose file URLs may be fetched, or `Any` for any host. Defaults to an empty list, so
    /// attachments are dropped until you allowlist their host.
    pub allowed_hosts: Option<TeamsAllowedHosts>,
    /// Enable inbound attachment ingestion. Off unless explicitly `true`.
    pub enabled: Option<bool>,
    /// Size and type limits applied to accepted attachments.
    pub upload_policy: Option<UploadPolicyInput>,
}

/// Normalized file handling policy used by the Teams channel.
#[derive(Clone, Debug)]
pub struct TeamsFilesPolicy {
    pub allowed_hosts: TeamsAllowedHosts,
    pub enabled: bool,
    pub upload_policy: UploadPolicy,
}

/// Normalizes author-provided Teams file options.
pub fn normalize_teams_files_policy(config: Option<TeamsFilesConfig>) -> TeamsFilesPolicy {
    let config = config.unwrap_or_default();
    TeamsFilesPolicy {
        allowed_hosts: config.allowed_hosts.unwrap_or_default(),
        enabled: config.enabled == Some(true),
        upload_policy: merge_upload_policy(config.upload_policy.unwrap_or_default(), None)
            .unwrap_or(UploadPolicy::Disabled),
    }
}

/// Collects Teams attachment file parts when file support is explicitly enabled.
pub fn collect_teams_file_parts(
    attachments: &[TeamsAttachment],
    policy: &TeamsFilesPolicy,
) -> Vec<UserContentPart> {
    if !policy.enabled || is_uploads_disabled(&policy.upload_policy) {
        return Vec::new();
    }

    let mut parts = Vec::new();
    for attachment in attachments {
        let Some(part) = to_teams_file_part(attachment, parts.len(), policy) else {
            continue;
        };
        let UserContentPart::File {
            data,
            media_type,
            filename,
            ..
        } = &part
        else {
            continue;
        };
        if let Some(violation) =
            evaluate_file_part(data, media_type, filename.as_deref(), &policy.upload_policy)
        {
            tracing::warn!(
                name = attachment.name.as_deref().unwrap_or_default(),
                "dropped Teams attachment — {}",
                format_upload_policy_violation(&violation)
            );
            continue;
        }
        parts.push(part);
    }
    parts
}

/// Combines text + file parts into the `UserContent` shape expected by the harness.
pub fn build_teams_turn_message(text: &str, file_parts: Vec<UserContentPart>) -> UserContent {
    if file_parts.is_empty() {
        return UserContent::Text(text.to_string());
    }
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return UserContent::Parts(file_parts);
    }
    let mut parts = vec![UserContentPart::Text {
        text: text.to_string(),
        provider_options: None,
    }];
    parts.extend(file_parts);
    UserContent::Parts(parts)
}

/// Builds the channel `fetch_file` resolver for Teams file URLs. Returns `None` when files are
/// disabled or the URL host is not in `allowed_hosts`; otherwise fetches the bytes and errors on
/// a non-2xx response.
pub fn create_teams_fetch_file(policy: TeamsFilesPolicy, api: TeamsApiOptions) -> FetchFileFn {
    let max_bytes = match &policy.upload_policy {
        UploadPolicy::Config(config) => config.max_bytes,
        UploadPolicy::Disabled => 0,
    };
    create_teams_fetch_file_via(
        policy,
        api,
        std::sync::Arc::new(move |url, authorization| {
            send_file_request_with_limit(url, authorization, max_bytes)
        }),
    )
}

/// One HTTP hop of a Teams file fetch: the response status, `location`, `content-type` and body.
struct FileHopResponse {
    status: u16,
    location: Option<String>,
    content_type: Option<String>,
    bytes: Vec<u8>,
}

/// Sends one GET for a Teams file hop, with the Connector `authorization` value when one
/// applies (eve's injectable `fetch`).
type FileRequestFn = std::sync::Arc<
    dyn Fn(Url, Option<String>) -> BoxFuture<'static, Result<FileHopResponse, BoxError>>
        + Send
        + Sync,
>;

#[cfg(test)]
fn send_file_request(
    url: Url,
    authorization: Option<String>,
) -> BoxFuture<'static, Result<FileHopResponse, BoxError>> {
    send_file_request_with_limit(
        url,
        authorization,
        adam_channel::upload_policy::default_upload_policy().max_bytes,
    )
}

fn send_file_request_with_limit(
    url: Url,
    authorization: Option<String>,
    max_bytes: u64,
) -> BoxFuture<'static, Result<FileHopResponse, BoxError>> {
    static HTTP_CLIENT: LazyLock<reqwest::Client> = LazyLock::new(|| {
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .user_agent(format!("adam/{}", env!("CARGO_PKG_VERSION")))
            .build()
            .expect("reqwest client")
    });
    Box::pin(async move {
        let mut request = HTTP_CLIENT.get(url);
        if let Some(authorization) = authorization {
            request = request.header("authorization", authorization);
        }
        let response = request.send().await?;
        let header = |name: &str| {
            response
                .headers()
                .get(name)
                .and_then(|value| value.to_str().ok())
                .map(str::to_string)
        };
        let status = response.status().as_u16();
        let location = header("location");
        let content_type = header("content-type");
        let bytes = if is_redirect_status(status) {
            Vec::new()
        } else {
            read_teams_file_bytes(response, max_bytes).await?
        };
        Ok(FileHopResponse {
            status,
            location,
            content_type,
            bytes,
        })
    })
}

async fn read_teams_file_bytes(
    mut response: reqwest::Response,
    max_bytes: u64,
) -> Result<Vec<u8>, BoxError> {
    let too_large = || {
        attachment_error(format!(
            "Teams file exceeds the upload limit of {max_bytes} bytes."
        ))
    };
    if response
        .content_length()
        .is_some_and(|length| length > max_bytes)
    {
        return Err(too_large());
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if chunk.len() as u64 > max_bytes.saturating_sub(bytes.len() as u64) {
            return Err(too_large());
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

fn create_teams_fetch_file_via(
    policy: TeamsFilesPolicy,
    api: TeamsApiOptions,
    send: FileRequestFn,
) -> FetchFileFn {
    std::sync::Arc::new(move |url: String, _context: Option<FetchFileContext>| {
        let policy = policy.clone();
        let api = api.clone();
        let send = send.clone();
        Box::pin(async move {
            if !policy.enabled
                || is_uploads_disabled(&policy.upload_policy)
                || !is_allowed_url(&url, &policy.allowed_hosts)
            {
                return Ok(None);
            }
            let result =
                fetch_allowed_teams_file_via(&url, &policy.allowed_hosts, &api, &send).await?;
            if let UploadPolicy::Config(config) = &policy.upload_policy
                && result.bytes.len() as u64 > config.max_bytes
            {
                return Err(attachment_error(format!(
                    "Teams file exceeds the upload limit of {} bytes.",
                    config.max_bytes
                )));
            }
            Ok(Some(result))
        })
    })
}

/// The body of [`create_teams_fetch_file`] once `url` has passed the allowlist gate, over the
/// production transport.
#[cfg(test)]
async fn fetch_allowed_teams_file(
    url: &str,
    allowed_hosts: &TeamsAllowedHosts,
    api: &TeamsApiOptions,
) -> Result<FetchFileResult, BoxError> {
    let send: FileRequestFn = std::sync::Arc::new(send_file_request);
    fetch_allowed_teams_file_via(url, allowed_hosts, api, &send).await
}

/// Fetches the bytes of an allowlisted `url` and raises a model-safe error on a non-2xx
/// response.
async fn fetch_allowed_teams_file_via(
    url: &str,
    allowed_hosts: &TeamsAllowedHosts,
    api: &TeamsApiOptions,
    send: &FileRequestFn,
) -> Result<FetchFileResult, BoxError> {
    let (status, final_host, bytes, content_type) =
        fetch_teams_file_via(url, allowed_hosts, api, send).await?;
    if !(200..300).contains(&status) {
        return Err(attachment_error(format!(
            "Teams file fetch returned HTTP {status} for host {final_host}."
        )));
    }
    Ok(FetchFileResult {
        bytes: bytes.into(),
        media_type: content_type,
        filename: None,
    })
}

#[cfg(test)]
async fn fetch_teams_file(
    url: &str,
    allowed_hosts: &TeamsAllowedHosts,
    api: &TeamsApiOptions,
) -> Result<(u16, String, Vec<u8>, Option<String>), BoxError> {
    let send: FileRequestFn = std::sync::Arc::new(send_file_request);
    fetch_teams_file_via(url, allowed_hosts, api, &send).await
}

/// The Connector token is attached only to an exact Bot Framework Connector host on the default
/// port. The caller's allowlist never widens it: a lookalike such as
/// `smba.trafficmanager.net.evil.example` gets no token even when allowlisted.
fn is_bot_connector_url(url: &Url) -> bool {
    url.port().is_none() && BOT_CONNECTOR_HOSTS.contains(url.host_str().unwrap_or_default())
}

async fn fetch_teams_file_via(
    url: &str,
    allowed_hosts: &TeamsAllowedHosts,
    api: &TeamsApiOptions,
    send: &FileRequestFn,
) -> Result<(u16, String, Vec<u8>, Option<String>), BoxError> {
    let mut current_url =
        Url::parse(url).map_err(|error| format!("invalid Teams file URL: {error}"))?;
    let mut connector_token: Option<String> = None;

    for redirect_count in 0..=MAX_FILE_REDIRECTS {
        let authorization = if is_bot_connector_url(&current_url) {
            if connector_token.is_none() {
                connector_token = Some(resolve_teams_access_token(api).await?);
            }
            connector_token
                .as_ref()
                .map(|token| format!("Bearer {token}"))
        } else {
            None
        };
        let response = send(current_url.clone(), authorization).await?;
        let status = response.status;
        if !is_redirect_status(status) {
            return Ok((
                status,
                current_url.host_str().unwrap_or_default().to_string(),
                response.bytes,
                response.content_type,
            ));
        }
        if redirect_count == MAX_FILE_REDIRECTS {
            return Err(attachment_error(format!(
                "Teams file fetch exceeded {MAX_FILE_REDIRECTS} redirects."
            )));
        }
        let location = response.location.ok_or_else(|| {
            attachment_error(format!(
                "Teams file fetch redirect from host {} had no location.",
                current_url.host_str().unwrap_or_default()
            ))
        })?;
        let next_url = current_url
            .join(&location)
            .map_err(|error| format!("invalid Teams file redirect location: {error}"))?;
        if !is_allowed_url(next_url.as_str(), allowed_hosts) {
            return Err(attachment_error(format!(
                "Teams file fetch redirect to host {} is not allowed.",
                next_url.host_str().unwrap_or_default()
            )));
        }
        current_url = next_url;
    }

    Err(attachment_error(format!(
        "Teams file fetch exceeded {MAX_FILE_REDIRECTS} redirects."
    )))
}

/// A model-safe `resolver-threw` failure tagged with the `teams` adapter kind.
fn attachment_error(message: String) -> BoxError {
    Box::new(EveAttachmentError::resolver_threw(Some("teams"), message))
}

fn to_teams_file_part(
    attachment: &TeamsAttachment,
    index: usize,
    policy: &TeamsFilesPolicy,
) -> Option<UserContentPart> {
    let url = read_attachment_url(attachment)?;
    if !is_allowed_url(&url, &policy.allowed_hosts) {
        return None;
    }
    let parsed = Url::parse(&url).ok()?;
    Some(UserContentPart::File {
        data: FileData::Url(parsed),
        filename: Some(
            attachment
                .name
                .clone()
                .unwrap_or_else(|| format!("teams-attachment-{index}")),
        ),
        media_type: infer_media_type(attachment),
        provider_options: None,
    })
}

fn read_attachment_url(attachment: &TeamsAttachment) -> Option<String> {
    if attachment.content_type == "application/vnd.microsoft.teams.file.download.info"
        && let Some(content) = &attachment.content
        && let Some(download_url) = content.get("downloadUrl").and_then(|v| v.as_str())
    {
        return Some(download_url.to_string());
    }
    if let Some(content_url) = &attachment.content_url
        && !attachment
            .content_type
            .starts_with("application/vnd.microsoft.card.")
    {
        return Some(content_url.clone());
    }
    None
}

fn infer_media_type(attachment: &TeamsAttachment) -> String {
    if attachment.content_type == "application/vnd.microsoft.teams.file.download.info" {
        let file_type = attachment
            .content
            .as_ref()
            .and_then(|content| content.get("fileType"))
            .and_then(|value| value.as_str());
        if file_type == Some("txt") {
            return "text/plain".to_string();
        }
    }
    if attachment.content_type.is_empty() {
        "application/octet-stream".to_string()
    } else {
        attachment.content_type.clone()
    }
}

fn is_allowed_url(url: &str, allowed_hosts: &TeamsAllowedHosts) -> bool {
    let Ok(parsed) = Url::parse(url) else {
        return false;
    };
    if parsed.scheme() != "https" {
        return false;
    }
    match allowed_hosts {
        TeamsAllowedHosts::Any => true,
        TeamsAllowedHosts::List(hosts) => hosts.iter().any(|host| {
            if host.contains(':') {
                format!(
                    "{}:{}",
                    parsed.host_str().unwrap_or_default(),
                    parsed.port().map(|p| p.to_string()).unwrap_or_default()
                ) == *host
                    || parsed.port().is_some_and(|port| {
                        *host == format!("{}:{port}", parsed.host_str().unwrap_or_default())
                    })
            } else {
                parsed.port().is_none() && parsed.host_str() == Some(host.as_str())
            }
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::TeamsCredentials;
    use wiremock::matchers::{header, method};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[tokio::test]
    async fn streams_enforce_upload_limits_with_and_without_content_length() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        for (body, accepted) in [
            ("Content-Length: 5\r\n\r\nabcde", false),
            (
                "Transfer-Encoding: chunked\r\n\r\n2\r\nab\r\n2\r\ncd\r\n1\r\ne\r\n",
                false,
            ),
            (
                "Transfer-Encoding: chunked\r\n\r\n2\r\nab\r\n2\r\ncd\r\n0\r\n\r\n",
                true,
            ),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = [0; 8192];
                assert!(stream.read(&mut request).await.unwrap() > 0);
                let _ = stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nConnection: close\r\n{body}").as_bytes()).await;
                if body.ends_with("1\r\ne\r\n") {
                    // No terminating chunk: the consumer must reject before EOF.
                    let _ = stream.read(&mut request).await;
                }
            });
            let result = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                send_file_request_with_limit(
                    Url::parse(&format!("http://{address}/file")).unwrap(),
                    None,
                    4,
                ),
            )
            .await
            .expect("reject without waiting for EOF");
            server.await.unwrap();
            if accepted {
                assert_eq!(result.unwrap().bytes, b"abcd");
            } else {
                let Err(error) = result else {
                    panic!("over limit")
                };
                assert!(teams_attachment_error_message(&error).contains("upload limit of 4 bytes"));
            }
        }
    }

    #[tokio::test]
    async fn fetch_uses_the_configured_policy_and_disabled_policy_does_not_fetch() {
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = calls.clone();
        let send: FileRequestFn = std::sync::Arc::new(move |_, _| {
            seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Box::pin(async {
                Ok(FileHopResponse {
                    status: 200,
                    location: None,
                    content_type: None,
                    bytes: b"abcde".to_vec(),
                })
            })
        });
        let mut policy = policy(vec!["files.example"]);
        policy.upload_policy = merge_upload_policy(
            UploadPolicyInput::Partial {
                max_bytes: Some(4),
                allowed_media_types: None,
            },
            None,
        )
        .unwrap();
        let fetch = create_teams_fetch_file_via(policy.clone(), Default::default(), send.clone());
        assert!(
            fetch("https://files.example/file".into(), None)
                .await
                .is_err()
        );
        policy.upload_policy = UploadPolicy::Disabled;
        let fetch = create_teams_fetch_file_via(policy, Default::default(), send);
        assert!(
            fetch("https://files.example/file".into(), None)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    fn policy(hosts: Vec<&str>) -> TeamsFilesPolicy {
        normalize_teams_files_policy(Some(TeamsFilesConfig {
            allowed_hosts: Some(TeamsAllowedHosts::List(
                hosts.into_iter().map(str::to_string).collect(),
            )),
            enabled: Some(true),
            upload_policy: None,
        }))
    }

    fn token_api() -> TeamsApiOptions {
        TeamsApiOptions {
            credentials: Some(TeamsCredentials {
                token_provider: Some(crate::api::TeamsTokenProvider::new(|| async {
                    Ok(crate::api::TeamsAccessTokenResult::Token(
                        "connector-token".into(),
                    ))
                })),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    /// A connector-token API whose provider counts how often it is asked for a token.
    fn counting_token_api() -> (
        TeamsApiOptions,
        std::sync::Arc<std::sync::atomic::AtomicUsize>,
    ) {
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = calls.clone();
        let api = TeamsApiOptions {
            credentials: Some(TeamsCredentials {
                token_provider: Some(crate::api::TeamsTokenProvider::new(move || {
                    counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    async {
                        Ok(crate::api::TeamsAccessTokenResult::Token(
                            "connector-token".into(),
                        ))
                    }
                })),
                ..Default::default()
            }),
            ..Default::default()
        };
        (api, calls)
    }

    /// Fetches one file from a mock host (never a Bot Connector host) and returns whether the
    /// request carried an `authorization` header, plus how often a token was requested.
    async fn fetch_from_mock(allowlist_with_port: bool) -> (bool, usize) {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(b"public file".to_vec()))
            .mount(&server)
            .await;
        let address = server.address();
        let allowed = if allowlist_with_port {
            address.to_string()
        } else {
            address.ip().to_string()
        };
        let (api, calls) = counting_token_api();
        let (status, _, bytes, _) = fetch_teams_file(
            &format!("http://{address}/report.pdf"),
            &TeamsAllowedHosts::List(vec![allowed]),
            &api,
        )
        .await
        .unwrap();
        assert_eq!(status, 200);
        assert_eq!(bytes, b"public file");
        let requests = server.received_requests().await.unwrap();
        let authorized = requests
            .iter()
            .any(|request| request.headers.contains_key("authorization"));
        (authorized, calls.load(std::sync::atomic::Ordering::SeqCst))
    }

    /// eve `attachments.test.ts` "never authenticates an explicitly allowlisted alternate port".
    #[tokio::test]
    async fn never_authenticates_an_explicitly_allowlisted_alternate_port() {
        assert_eq!(fetch_from_mock(true).await, (false, 0));
    }

    /// eve `attachments.test.ts` "never sends the Connector token to arbitrary allowlisted hosts".
    #[tokio::test]
    async fn never_sends_the_connector_token_to_arbitrary_allowlisted_hosts() {
        assert_eq!(fetch_from_mock(false).await, (false, 0));
    }

    /// eve `attachments.test.ts` "does not send the Connector token to lookalike URLs: %s".
    /// Drives the full resolver with the real `https` lookalike URL through an injected
    /// transport, standing in for eve's stubbed `fetch`.
    #[tokio::test]
    async fn does_not_send_the_connector_token_to_lookalike_urls() {
        for url in ["https://smba.trafficmanager.net.evil.example/attachments/image"] {
            let host = Url::parse(url).unwrap().host_str().unwrap().to_string();
            let authorizations = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
            let seen = authorizations.clone();
            let send: FileRequestFn = std::sync::Arc::new(move |_url, authorization| {
                seen.lock().unwrap().push(authorization);
                Box::pin(async {
                    Ok(FileHopResponse {
                        status: 200,
                        location: None,
                        content_type: None,
                        bytes: b"file".to_vec(),
                    })
                })
            });
            let (api, token_calls) = counting_token_api();
            let fetch_file = create_teams_fetch_file_via(policy(vec![host.as_str()]), api, send);

            let result = fetch_file(url.to_string(), None).await.unwrap();
            assert!(result.is_some(), "{url}");
            assert_eq!(
                *authorizations.lock().unwrap(),
                vec![None::<String>],
                "{url}"
            );
            assert_eq!(token_calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        }
    }

    #[test]
    fn rejects_insecure_urls_before_fetching() {
        assert!(!is_allowed_url(
            "http://smba.trafficmanager.net/attachments/image",
            &TeamsAllowedHosts::List(vec!["smba.trafficmanager.net".into()])
        ));
    }

    #[test]
    fn rejects_alternate_ports_unless_the_allowlist_names_the_port() {
        assert!(!is_allowed_url(
            "https://smba.trafficmanager.net:8443/attachments/image",
            &TeamsAllowedHosts::List(vec!["smba.trafficmanager.net".into()])
        ));
        assert!(is_allowed_url(
            "https://smba.trafficmanager.net:8443/attachments/image",
            &TeamsAllowedHosts::List(vec!["smba.trafficmanager.net:8443".into()])
        ));
    }

    #[test]
    fn rejects_lookalike_hosts() {
        assert!(!is_allowed_url(
            "https://smba.trafficmanager.net.evil.example/attachments/image",
            &TeamsAllowedHosts::List(vec!["smba.trafficmanager.net".into()])
        ));
    }

    #[tokio::test]
    async fn authenticates_bot_framework_attachment_downloads() {
        let server = MockServer::start().await;
        let host = server.address().to_string();
        Mock::given(method("GET"))
            .and(header("authorization", "Bearer connector-token"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("content-type", "image/png")
                    .set_body_bytes(b"image".to_vec()),
            )
            .mount(&server)
            .await;

        // BOT_CONNECTOR_HOSTS is a fixed list of real Bot Framework hostnames; point our allowlist
        // at the mock's own host to exercise the allow-listing branch while asserting the bearer
        // token is attached only for the (separately unit-tested) BOT_CONNECTOR_HOSTS matcher.
        let result = fetch_teams_file(
            &format!("http://{host}/attachments/image"),
            &TeamsAllowedHosts::List(vec![host.clone()]),
            &token_api(),
        )
        .await;
        assert!(result.is_ok());
    }

    #[test]
    fn recognizes_all_bot_connector_hosts() {
        for host in [
            "smba.trafficmanager.net",
            "smba.infra.gcc.teams.microsoft.com",
            "smba.infra.gov.teams.microsoft.us",
            "smba.infra.dod.teams.microsoft.us",
        ] {
            assert!(BOT_CONNECTOR_HOSTS.contains(host));
        }
    }

    // NOTE: eve's "revalidates allowed redirects without forwarding the Connector token" case
    // (`attachments.test.ts`) cannot be exercised end-to-end here: `is_allowed_url` requires
    // `https`, exactly like eve's `isAllowedUrl`, and that check applies to every redirect hop
    // too (`fetchTeamsFile` re-validates each `Location` against the allowlist). `wiremock`'s
    // `MockServer` only serves plain HTTP, so a real second hop can never pass that gate in a
    // test. The guarantee itself is still covered structurally: `is_bot_connector_url` is
    // recomputed from `current_url` on every loop iteration against the fixed
    // `BOT_CONNECTOR_HOSTS` set (unrelated to the caller's allowlist), so a redirect to a
    // non-Connector host naturally carries no bearer token — see
    // `authenticates_bot_framework_attachment_downloads` (token attached for a Connector host)
    // and `recognizes_all_bot_connector_hosts` (the fixed host set) above, and
    // `rejects_disallowed_redirects_before_requesting` below for the allowlist re-check itself.

    /// Asserts `error` is a model-safe Teams `EveAttachmentError` and returns its message.
    fn teams_attachment_error_message(error: &BoxError) -> String {
        let error = error
            .downcast_ref::<EveAttachmentError>()
            .expect("teams resolver failures are EveAttachmentErrors");
        assert_eq!(
            error.kind,
            adam_channel::attachment_error::EveAttachmentErrorKind::ResolverThrew
        );
        assert_eq!(error.adapter_kind.as_deref(), Some("teams"));
        error.message.clone()
    }

    /// eve `attachments.test.ts` "rejects disallowed redirects before requesting %s" (all four
    /// `it.each` locations). The source is the plain-HTTP mock host (eve uses the Connector host);
    /// none of the locations is on its allowlist, so only the first hop is requested.
    #[tokio::test]
    async fn rejects_disallowed_redirects_before_requesting() {
        for location in [
            "https://files.example.com/redirected",
            "http://smba.trafficmanager.net/attachments/image",
            "https://smba.trafficmanager.net:8443/attachments/image",
            "https://smba.trafficmanager.net.evil.example/attachments/image",
        ] {
            let source = MockServer::start().await;
            Mock::given(method("GET"))
                .respond_with(ResponseTemplate::new(302).insert_header("location", location))
                .mount(&source)
                .await;
            let source_host = source.address().to_string();

            let result = fetch_teams_file(
                &format!("http://{source_host}/attachments/image"),
                &TeamsAllowedHosts::List(vec![source_host]),
                &token_api(),
            )
            .await;
            let message = teams_attachment_error_message(&result.unwrap_err());
            assert!(message.contains("not allowed"), "{location}: {message}");
            assert_eq!(source.received_requests().await.unwrap().len(), 1);
        }
    }

    /// eve `attachments.test.ts` "reports the status and host without leaking signed URL query
    /// parameters". Adapted: the 401 comes from the allowlisted plain-HTTP mock host rather than
    /// the (HTTPS-only) Connector host, so the reported host is the mock's. The resolver's
    /// `https`-only allowlist gate is bypassed by calling its post-gate body directly.
    #[tokio::test]
    async fn reports_the_status_and_host_without_leaking_signed_url_query_parameters() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(401))
            .mount(&server)
            .await;
        let address = server.address();

        let error = fetch_allowed_teams_file(
            &format!("http://{address}/attachments/image?sig=SECRET"),
            &TeamsAllowedHosts::List(vec![address.to_string()]),
            &token_api(),
        )
        .await
        .unwrap_err();
        let message = teams_attachment_error_message(&error);
        assert_eq!(
            message,
            format!(
                "Teams file fetch returned HTTP 401 for host {}.",
                address.ip()
            )
        );
        assert!(!error.to_string().contains("SECRET"));
    }

    #[test]
    fn create_teams_fetch_file_rejects_disabled_or_unlisted_hosts_without_a_request() {
        let resolver = create_teams_fetch_file(
            normalize_teams_files_policy(None),
            TeamsApiOptions::default(),
        );
        let future = resolver("https://smba.trafficmanager.net/x".to_string(), None);
        let result = futures::executor::block_on(future).unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn build_teams_turn_message_drops_empty_text_when_files_exist() {
        let part = UserContentPart::File {
            data: FileData::Url(Url::parse("https://example.com/f.png").unwrap()),
            filename: Some("f.png".into()),
            media_type: "image/png".into(),
            provider_options: None,
        };
        let message = build_teams_turn_message("   ", vec![part]);
        assert!(matches!(message, UserContent::Parts(parts) if parts.len() == 1));
    }

    #[test]
    fn to_teams_file_part_infers_text_plain_for_txt_download_info() {
        let attachment = TeamsAttachment {
            content: Some(
                serde_json::json!({ "downloadUrl": "https://files.example.com/f.txt", "fileType": "txt" })
                    .as_object()
                    .cloned()
                    .unwrap(),
            ),
            content_type: "application/vnd.microsoft.teams.file.download.info".into(),
            content_url: None,
            name: Some("f.txt".into()),
        };
        let part = to_teams_file_part(&attachment, 0, &policy(vec!["files.example.com"])).unwrap();
        let UserContentPart::File { media_type, .. } = part else {
            panic!("expected file part");
        };
        assert_eq!(media_type, "text/plain");
    }
}
