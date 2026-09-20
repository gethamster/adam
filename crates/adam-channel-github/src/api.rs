//! Ports eve's `public/channels/github/api.ts`.
//!
//! Minimal GitHub REST wrapper used by the GitHub channel. eve exposes channel-owned helper
//! types and functions instead of leaking a third-party SDK through public channel APIs; this
//! port does the same, using `reqwest` only as the transport underneath.

use serde_json::Map as JsonObject;
use serde_json::Value as JsonValue;

use crate::BoxError;
use crate::auth::{GitHubChannelCredentials, resolve_github_installation_token};

/// JSON object accepted by GitHub helper calls.
pub type GitHubJsonObject = JsonObject<String, JsonValue>;

/// Transport options for GitHub API calls: `apiBaseUrl` (defaults to `https://api.github.com`)
/// and a custom HTTP client (defaults to a shared `reqwest::Client`). Also carries the `Clock`
/// seam used by installation-token minting/caching.
pub type GitHubApiOptions = crate::auth::GitHubAuthApiOptions;

/// HTTP methods supported by the low-level GitHub request helper.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GitHubApiMethod {
    Delete,
    Get,
    Patch,
    Post,
    Put,
}

impl GitHubApiMethod {
    fn as_reqwest(self) -> reqwest::Method {
        match self {
            GitHubApiMethod::Delete => reqwest::Method::DELETE,
            GitHubApiMethod::Get => reqwest::Method::GET,
            GitHubApiMethod::Patch => reqwest::Method::PATCH,
            GitHubApiMethod::Post => reqwest::Method::POST,
            GitHubApiMethod::Put => reqwest::Method::PUT,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            GitHubApiMethod::Delete => "DELETE",
            GitHubApiMethod::Get => "GET",
            GitHubApiMethod::Patch => "PATCH",
            GitHubApiMethod::Post => "POST",
            GitHubApiMethod::Put => "PUT",
        }
    }
}

/// Options for one GitHub API request.
#[derive(Clone, Default)]
pub struct GitHubRequestOptions {
    pub auth: Option<bool>,
    pub headers: Option<std::collections::BTreeMap<String, String>>,
    pub installation_id: Option<i64>,
}

/// Successful (2xx) GitHub API response; non-2xx returns [`GitHubApiError`], so `ok` is always
/// true here.
#[derive(Clone, Debug)]
pub struct GitHubApiResponse {
    pub body: JsonValue,
    pub ok: bool,
    pub status: u16,
}

/// Error returned for non-2xx GitHub REST responses.
#[derive(Clone, Debug)]
pub struct GitHubApiError {
    pub body: JsonValue,
    pub method: String,
    pub path: String,
    pub status: u16,
}

impl std::fmt::Display for GitHubApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "GitHub {} {} failed with HTTP {}.",
            self.method, self.path, self.status
        )
    }
}
impl std::error::Error for GitHubApiError {}

/// Posted-comment result from thread helpers. `id` is the GitHub comment id (0 if absent),
/// `html_url`/`url` are `None` when GitHub omits them, and `raw` holds the untyped original
/// response for escape-hatch access.
#[derive(Clone, Debug)]
pub struct GitHubPostedComment {
    pub html_url: Option<String>,
    pub id: i64,
    pub raw: JsonValue,
    pub url: Option<String>,
}

/// GitHub reaction contents supported by the Reactions REST API.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GitHubReactionContent {
    ThumbsUp,
    ThumbsDown,
    Confused,
    Eyes,
    Heart,
    Hooray,
    Laugh,
    Rocket,
}

impl GitHubReactionContent {
    pub fn as_str(self) -> &'static str {
        match self {
            GitHubReactionContent::ThumbsUp => "+1",
            GitHubReactionContent::ThumbsDown => "-1",
            GitHubReactionContent::Confused => "confused",
            GitHubReactionContent::Eyes => "eyes",
            GitHubReactionContent::Heart => "heart",
            GitHubReactionContent::Hooray => "hooray",
            GitHubReactionContent::Laugh => "laugh",
            GitHubReactionContent::Rocket => "rocket",
        }
    }
}

/// Shared fields of every GitHub resource-scoped helper below.
#[derive(Clone, Default)]
pub struct GitHubResourceContext {
    pub api: Option<GitHubApiOptions>,
    pub credentials: Option<GitHubChannelCredentials>,
    pub installation_id: Option<i64>,
    pub owner: String,
    pub repo: String,
}

/// Input for [`call_github_api`].
#[derive(Clone, Default)]
pub struct CallGitHubApiInput {
    pub api: Option<GitHubApiOptions>,
    pub body: Option<GitHubJsonObject>,
    pub credentials: Option<GitHubChannelCredentials>,
    pub installation_id: Option<i64>,
    pub method: Option<GitHubApiMethod>,
    pub path: String,
    pub options: Option<GitHubRequestOptions>,
}

/// Calls a GitHub REST API path with installation-token auth by default. Pass
/// `options.auth = Some(false)` for unauthenticated reads.
pub async fn call_github_api(input: CallGitHubApiInput) -> Result<GitHubApiResponse, BoxError> {
    let method = input.method.unwrap_or(GitHubApiMethod::Get);
    let api = input.api.unwrap_or_default();
    let base_url = api.resolved_base_url();
    let client = api.client();
    let auth_enabled = input.options.as_ref().and_then(|o| o.auth).unwrap_or(true);

    let mut request = client.request(method.as_reqwest(), format!("{base_url}{}", input.path));
    request = request
        .header("accept", "application/vnd.github+json")
        .header("x-github-api-version", "2022-11-28");
    if let Some(headers) = input.options.as_ref().and_then(|o| o.headers.as_ref()) {
        for (name, value) in headers {
            request = request.header(name, value);
        }
    }
    if input.body.is_some() {
        request = request.header("content-type", "application/json; charset=utf-8");
    }
    if auth_enabled {
        let installation_id = input
            .options
            .as_ref()
            .and_then(|o| o.installation_id)
            .or(input.installation_id);
        let token =
            resolve_github_installation_token(crate::auth::ResolveGitHubInstallationTokenInput {
                api: Some(api.clone()),
                credentials: input.credentials.clone(),
                installation_id,
            })
            .await?;
        request = request.header("authorization", format!("Bearer {token}"));
    }
    if let Some(body) = &input.body {
        request = request.json(body);
    }

    let response = request.send().await?;
    let status = response.status().as_u16();
    let text = response.text().await.unwrap_or_default();
    let body = parse_response_body(&text);
    if !(200..300).contains(&status) {
        return Err(Box::new(GitHubApiError {
            body,
            method: method.as_str().to_string(),
            path: input.path,
            status,
        }));
    }
    Ok(GitHubApiResponse {
        body,
        ok: true,
        status,
    })
}

fn parse_response_body(text: &str) -> JsonValue {
    if text.is_empty() {
        return JsonValue::Null;
    }
    serde_json::from_str(text).unwrap_or_else(|_| JsonValue::String(text.to_string()))
}

fn encode_path(segment: &str) -> String {
    url::form_urlencoded::byte_serialize(segment.as_bytes()).collect()
}

/// Creates an issue or PR timeline comment.
pub async fn create_github_issue_comment(
    ctx: GitHubResourceContext,
    issue_number: i64,
    body: impl Into<String>,
) -> Result<GitHubPostedComment, BoxError> {
    let response = call_github_api(CallGitHubApiInput {
        api: ctx.api,
        body: Some(comment_body(body)),
        credentials: ctx.credentials,
        installation_id: ctx.installation_id,
        method: Some(GitHubApiMethod::Post),
        path: format!(
            "/repos/{}/{}/issues/{issue_number}/comments",
            encode_path(&ctx.owner),
            encode_path(&ctx.repo)
        ),
        options: None,
    })
    .await?;
    Ok(to_posted_comment(response.body))
}

/// Updates an issue or PR timeline comment.
pub async fn update_github_issue_comment(
    ctx: GitHubResourceContext,
    comment_id: i64,
    body: impl Into<String>,
) -> Result<GitHubPostedComment, BoxError> {
    let response = call_github_api(CallGitHubApiInput {
        api: ctx.api,
        body: Some(comment_body(body)),
        credentials: ctx.credentials,
        installation_id: ctx.installation_id,
        method: Some(GitHubApiMethod::Patch),
        path: format!(
            "/repos/{}/{}/issues/comments/{comment_id}",
            encode_path(&ctx.owner),
            encode_path(&ctx.repo)
        ),
        options: None,
    })
    .await?;
    Ok(to_posted_comment(response.body))
}

/// Replies to an inline pull-request review comment thread.
pub async fn create_github_review_comment_reply(
    ctx: GitHubResourceContext,
    pull_request_number: i64,
    comment_id: i64,
    body: impl Into<String>,
) -> Result<GitHubPostedComment, BoxError> {
    let response = call_github_api(CallGitHubApiInput {
        api: ctx.api,
        body: Some(comment_body(body)),
        credentials: ctx.credentials,
        installation_id: ctx.installation_id,
        method: Some(GitHubApiMethod::Post),
        path: format!(
            "/repos/{}/{}/pulls/{pull_request_number}/comments/{comment_id}/replies",
            encode_path(&ctx.owner),
            encode_path(&ctx.repo)
        ),
        options: None,
    })
    .await?;
    Ok(to_posted_comment(response.body))
}

/// Updates an inline pull-request review comment or reply.
pub async fn update_github_pull_request_review_comment(
    ctx: GitHubResourceContext,
    comment_id: i64,
    body: impl Into<String>,
) -> Result<GitHubPostedComment, BoxError> {
    let response = call_github_api(CallGitHubApiInput {
        api: ctx.api,
        body: Some(comment_body(body)),
        credentials: ctx.credentials,
        installation_id: ctx.installation_id,
        method: Some(GitHubApiMethod::Patch),
        path: format!(
            "/repos/{}/{}/pulls/comments/{comment_id}",
            encode_path(&ctx.owner),
            encode_path(&ctx.repo)
        ),
        options: None,
    })
    .await?;
    Ok(to_posted_comment(response.body))
}

/// Creates a pull-request review.
pub async fn create_github_pull_request_review(
    ctx: GitHubResourceContext,
    pull_request_number: i64,
    body: GitHubJsonObject,
) -> Result<GitHubApiResponse, BoxError> {
    call_github_api(CallGitHubApiInput {
        api: ctx.api,
        body: Some(body),
        credentials: ctx.credentials,
        installation_id: ctx.installation_id,
        method: Some(GitHubApiMethod::Post),
        path: format!(
            "/repos/{}/{}/pulls/{pull_request_number}/reviews",
            encode_path(&ctx.owner),
            encode_path(&ctx.repo)
        ),
        options: None,
    })
    .await
}

/// Creates an inline pull-request review comment.
pub async fn create_github_pull_request_review_comment(
    ctx: GitHubResourceContext,
    pull_request_number: i64,
    body: GitHubJsonObject,
) -> Result<GitHubPostedComment, BoxError> {
    let response = call_github_api(CallGitHubApiInput {
        api: ctx.api,
        body: Some(body),
        credentials: ctx.credentials,
        installation_id: ctx.installation_id,
        method: Some(GitHubApiMethod::Post),
        path: format!(
            "/repos/{}/{}/pulls/{pull_request_number}/comments",
            encode_path(&ctx.owner),
            encode_path(&ctx.repo)
        ),
        options: None,
    })
    .await?;
    Ok(to_posted_comment(response.body))
}

/// Minimal pull-request metadata returned by [`get_github_pull_request`].
#[derive(Clone, Debug, Default)]
pub struct GitHubPullRequestDetails {
    pub additions: Option<i64>,
    pub author: Option<GitHubPullRequestUser>,
    pub base: GitHubPullRequestRefDetails,
    pub body: Option<String>,
    pub changed_files: Option<i64>,
    pub default_branch: Option<String>,
    pub deletions: Option<i64>,
    pub draft: bool,
    pub head: GitHubPullRequestRefDetails,
    pub html_url: Option<String>,
    pub mergeable: Option<bool>,
    pub number: i64,
    pub raw: JsonValue,
    pub state: Option<String>,
    pub title: String,
}

/// Minimal pull-request author metadata.
#[derive(Clone, Debug)]
pub struct GitHubPullRequestUser {
    pub id: i64,
    pub login: String,
    pub r#type: String,
}

/// Minimal pull-request branch metadata.
#[derive(Clone, Debug, Default)]
pub struct GitHubPullRequestRefDetails {
    pub r#ref: Option<String>,
    pub repo_full_name: Option<String>,
    pub sha: Option<String>,
}

/// Fetches pull-request metadata for context injection and checkout resolution.
pub async fn get_github_pull_request(
    ctx: GitHubResourceContext,
    pull_request_number: i64,
) -> Result<GitHubPullRequestDetails, BoxError> {
    let response = call_github_api(CallGitHubApiInput {
        api: ctx.api,
        body: None,
        credentials: ctx.credentials,
        installation_id: ctx.installation_id,
        method: Some(GitHubApiMethod::Get),
        path: format!(
            "/repos/{}/{}/pulls/{pull_request_number}",
            encode_path(&ctx.owner),
            encode_path(&ctx.repo)
        ),
        options: None,
    })
    .await?;
    Ok(to_pull_request_details(response.body))
}

/// Minimal pull-request file metadata returned by [`list_github_pull_request_files`].
#[derive(Clone, Debug, PartialEq)]
pub struct GitHubPullRequestFile {
    pub additions: Option<i64>,
    pub changes: Option<i64>,
    pub deletions: Option<i64>,
    pub filename: String,
    pub patch: Option<String>,
    pub status: Option<String>,
}

/// Lists files changed by a pull request.
pub async fn list_github_pull_request_files(
    ctx: GitHubResourceContext,
    pull_request_number: i64,
    per_page: Option<u32>,
) -> Result<Vec<GitHubPullRequestFile>, BoxError> {
    let suffix = per_page
        .map(|value| format!("?per_page={}", value.min(100)))
        .unwrap_or_default();
    let response = call_github_api(CallGitHubApiInput {
        api: ctx.api,
        body: None,
        credentials: ctx.credentials,
        installation_id: ctx.installation_id,
        method: Some(GitHubApiMethod::Get),
        path: format!(
            "/repos/{}/{}/pulls/{pull_request_number}/files{suffix}",
            encode_path(&ctx.owner),
            encode_path(&ctx.repo)
        ),
        options: None,
    })
    .await?;
    Ok(response
        .body
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .map(to_pull_request_file)
        .collect())
}

/// Lists files changed between two commits (three-dot compare).
pub async fn list_github_compare_files(
    ctx: GitHubResourceContext,
    base_sha: &str,
    head_sha: &str,
) -> Result<Vec<GitHubPullRequestFile>, BoxError> {
    let response = call_github_api(CallGitHubApiInput {
        api: ctx.api,
        body: None,
        credentials: ctx.credentials,
        installation_id: ctx.installation_id,
        method: Some(GitHubApiMethod::Get),
        path: format!(
            "/repos/{}/{}/compare/{base_sha}...{head_sha}",
            encode_path(&ctx.owner),
            encode_path(&ctx.repo)
        ),
        options: None,
    })
    .await?;
    let files = response
        .body
        .as_object()
        .and_then(|body| body.get("files"))
        .and_then(JsonValue::as_array)
        .cloned()
        .unwrap_or_default();
    Ok(files.into_iter().map(to_pull_request_file).collect())
}

/// Creates a reaction on a GitHub issue or review comment.
pub async fn create_github_reaction(
    ctx: GitHubResourceContext,
    comment_id: i64,
    content: GitHubReactionContent,
    subject: GitHubReactionSubject,
) -> Result<GitHubApiResponse, BoxError> {
    let segment = match subject {
        GitHubReactionSubject::IssueComment => "issues/comments",
        GitHubReactionSubject::PullRequestReviewComment => "pulls/comments",
    };
    let mut body = GitHubJsonObject::new();
    body.insert(
        "content".to_string(),
        JsonValue::String(content.as_str().to_string()),
    );
    let mut headers = std::collections::BTreeMap::new();
    headers.insert(
        "accept".to_string(),
        "application/vnd.github+json".to_string(),
    );
    call_github_api(CallGitHubApiInput {
        api: ctx.api,
        body: Some(body),
        credentials: ctx.credentials,
        installation_id: ctx.installation_id,
        method: Some(GitHubApiMethod::Post),
        path: format!(
            "/repos/{}/{}/{segment}/{comment_id}/reactions",
            encode_path(&ctx.owner),
            encode_path(&ctx.repo)
        ),
        options: Some(GitHubRequestOptions {
            headers: Some(headers),
            ..Default::default()
        }),
    })
    .await
}

/// Which kind of comment a reaction target is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GitHubReactionSubject {
    IssueComment,
    PullRequestReviewComment,
}

/// Fetches repository metadata, primarily to resolve `repository.id` for `receive()`.
pub struct GitHubRepositoryLookup {
    pub id: i64,
    pub default_branch: Option<String>,
}

pub async fn get_github_repository(
    ctx: GitHubResourceContext,
    auth: Option<bool>,
) -> Result<GitHubRepositoryLookup, BoxError> {
    let auth_enabled = auth.unwrap_or(ctx.installation_id.is_some());
    let response = call_github_api(CallGitHubApiInput {
        api: ctx.api,
        body: None,
        credentials: ctx.credentials,
        installation_id: ctx.installation_id,
        method: Some(GitHubApiMethod::Get),
        path: format!(
            "/repos/{}/{}",
            encode_path(&ctx.owner),
            encode_path(&ctx.repo)
        ),
        options: Some(GitHubRequestOptions {
            auth: Some(auth_enabled),
            ..Default::default()
        }),
    })
    .await?;
    let body = response.body.as_object().cloned().unwrap_or_default();
    Ok(GitHubRepositoryLookup {
        id: body.get("id").and_then(JsonValue::as_i64).unwrap_or(0),
        default_branch: body
            .get("default_branch")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
    })
}

fn comment_body(body: impl Into<String>) -> GitHubJsonObject {
    let mut object = GitHubJsonObject::new();
    object.insert("body".to_string(), JsonValue::String(body.into()));
    object
}

fn to_posted_comment(raw: JsonValue) -> GitHubPostedComment {
    let body = raw.as_object().cloned().unwrap_or_default();
    GitHubPostedComment {
        html_url: body
            .get("html_url")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
        id: body.get("id").and_then(JsonValue::as_i64).unwrap_or(0),
        raw,
        url: body
            .get("url")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
    }
}

fn to_pull_request_file(raw: JsonValue) -> GitHubPullRequestFile {
    let file = raw.as_object().cloned().unwrap_or_default();
    GitHubPullRequestFile {
        additions: file.get("additions").and_then(JsonValue::as_i64),
        changes: file.get("changes").and_then(JsonValue::as_i64),
        deletions: file.get("deletions").and_then(JsonValue::as_i64),
        filename: file
            .get("filename")
            .and_then(JsonValue::as_str)
            .unwrap_or("")
            .to_string(),
        patch: file
            .get("patch")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
        status: file
            .get("status")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
    }
}

fn to_pull_request_details(raw: JsonValue) -> GitHubPullRequestDetails {
    let body = raw.as_object().cloned().unwrap_or_default();
    let base = to_pull_request_ref_details(body.get("base"));
    GitHubPullRequestDetails {
        additions: body.get("additions").and_then(JsonValue::as_i64),
        author: to_pull_request_user(body.get("user")),
        default_branch: read_default_branch(body.get("base")),
        base,
        body: body
            .get("body")
            .and_then(JsonValue::as_str)
            .filter(|value| !value.is_empty())
            .map(str::to_string),
        changed_files: body.get("changed_files").and_then(JsonValue::as_i64),
        deletions: body.get("deletions").and_then(JsonValue::as_i64),
        draft: body
            .get("draft")
            .and_then(JsonValue::as_bool)
            .unwrap_or(false),
        head: to_pull_request_ref_details(body.get("head")),
        html_url: body
            .get("html_url")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
        mergeable: body.get("mergeable").and_then(JsonValue::as_bool),
        number: body.get("number").and_then(JsonValue::as_i64).unwrap_or(0),
        raw,
        state: body
            .get("state")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
        title: body
            .get("title")
            .and_then(JsonValue::as_str)
            .unwrap_or("")
            .to_string(),
    }
}

fn to_pull_request_ref_details(raw: Option<&JsonValue>) -> GitHubPullRequestRefDetails {
    let reference = raw.and_then(JsonValue::as_object);
    let repo = reference
        .and_then(|r| r.get("repo"))
        .and_then(JsonValue::as_object);
    GitHubPullRequestRefDetails {
        r#ref: reference
            .and_then(|r| r.get("ref"))
            .and_then(JsonValue::as_str)
            .map(str::to_string),
        repo_full_name: repo
            .and_then(|r| r.get("full_name"))
            .and_then(JsonValue::as_str)
            .map(str::to_string),
        sha: reference
            .and_then(|r| r.get("sha"))
            .and_then(JsonValue::as_str)
            .map(str::to_string),
    }
}

fn to_pull_request_user(raw: Option<&JsonValue>) -> Option<GitHubPullRequestUser> {
    let object = raw.and_then(JsonValue::as_object)?;
    let login = object.get("login").and_then(JsonValue::as_str)?;
    Some(GitHubPullRequestUser {
        id: object.get("id").and_then(JsonValue::as_i64).unwrap_or(0),
        login: login.to_string(),
        r#type: object
            .get("type")
            .and_then(JsonValue::as_str)
            .unwrap_or("User")
            .to_string(),
    })
}

fn read_default_branch(raw: Option<&JsonValue>) -> Option<String> {
    let reference = raw.and_then(JsonValue::as_object);
    let repo = reference
        .and_then(|r| r.get("repo"))
        .and_then(JsonValue::as_object);
    repo.and_then(|r| r.get("default_branch"))
        .and_then(JsonValue::as_str)
        .map(str::to_string)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::{
        SeedGitHubInstallationTokenInput, clear_github_installation_token_cache,
        seed_github_installation_token_for_tests,
    };
    use pretty_assertions::assert_eq;
    use wiremock::matchers::{header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    async fn seeded_server() -> MockServer {
        clear_github_installation_token_cache();
        let server = MockServer::start().await;
        seed_github_installation_token_for_tests(SeedGitHubInstallationTokenInput {
            api_base_url: Some(&server.uri()),
            app_id: None,
            installation_id: 123,
            token: "ghs_test",
            clock: None,
        });
        server
    }

    fn api_options(server: &MockServer) -> GitHubApiOptions {
        GitHubApiOptions {
            api_base_url: Some(server.uri()),
            ..Default::default()
        }
    }

    fn ctx(server: &MockServer) -> GitHubResourceContext {
        GitHubResourceContext {
            api: Some(api_options(server)),
            credentials: Some(GitHubChannelCredentials {
                app_id: Some(crate::auth::GitHubAppId::value("test-app")),
                ..Default::default()
            }),
            installation_id: Some(123),
            owner: "vercel".to_string(),
            repo: "eve".to_string(),
        }
    }

    #[tokio::test]
    async fn creates_issue_comments_with_installation_token_auth_and_api_overrides() {
        let _guard = crate::auth::installation_token_test_lock().await;
        let server = seeded_server().await;
        Mock::given(method("POST"))
            .and(path("/repos/vercel/eve/issues/5/comments"))
            .and(header("authorization", "Bearer ghs_test"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "html_url": "https://html", "id": 10
            })))
            .expect(1)
            .mount(&server)
            .await;

        let posted = create_github_issue_comment(ctx(&server), 5, "hello")
            .await
            .unwrap();
        assert_eq!(posted.id, 10);
    }

    #[tokio::test]
    async fn routes_review_thread_replies_through_the_pull_request_comments_api() {
        let _guard = crate::auth::installation_token_test_lock().await;
        let server = seeded_server().await;
        Mock::given(method("POST"))
            .and(path("/repos/vercel/eve/pulls/7/comments/99/replies"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({ "id": 11 })))
            .expect(1)
            .mount(&server)
            .await;

        let posted = create_github_review_comment_reply(ctx(&server), 7, 99, "inline reply")
            .await
            .unwrap();
        assert_eq!(posted.id, 11);
    }

    #[tokio::test]
    async fn creates_inline_pull_request_review_comments_through_the_pull_comments_api() {
        let _guard = crate::auth::installation_token_test_lock().await;
        let server = seeded_server().await;
        Mock::given(method("POST"))
            .and(path("/repos/vercel/eve/pulls/7/comments"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({ "id": 12 })))
            .expect(1)
            .mount(&server)
            .await;

        let mut body = GitHubJsonObject::new();
        body.insert(
            "body".to_string(),
            JsonValue::String("inline comment".to_string()),
        );
        body.insert(
            "commit_id".to_string(),
            JsonValue::String("abc123".to_string()),
        );
        body.insert("line".to_string(), JsonValue::from(10));
        body.insert(
            "path".to_string(),
            JsonValue::String("src/file.ts".to_string()),
        );
        let posted = create_github_pull_request_review_comment(ctx(&server), 7, body)
            .await
            .unwrap();
        assert_eq!(posted.id, 12);
    }

    #[tokio::test]
    async fn updates_review_thread_comments_through_the_pull_request_comments_api() {
        let _guard = crate::auth::installation_token_test_lock().await;
        let server = seeded_server().await;
        Mock::given(method("PATCH"))
            .and(path("/repos/vercel/eve/pulls/comments/99"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({ "id": 11 })))
            .expect(1)
            .mount(&server)
            .await;

        let posted =
            update_github_pull_request_review_comment(ctx(&server), 99, "updated inline reply")
                .await
                .unwrap();
        assert_eq!(posted.id, 11);
    }

    #[tokio::test]
    async fn creates_reactions_on_issue_comments_and_throws_owned_api_errors_for_non_2xx() {
        let _guard = crate::auth::installation_token_test_lock().await;
        let server = seeded_server().await;
        Mock::given(method("POST"))
            .and(path("/repos/vercel/eve/issues/comments/44/reactions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({ "id": 12 })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/repos/vercel/eve"))
            .respond_with(
                ResponseTemplate::new(401)
                    .set_body_json(serde_json::json!({ "message": "bad credentials" })),
            )
            .expect(1)
            .mount(&server)
            .await;

        create_github_reaction(
            ctx(&server),
            44,
            GitHubReactionContent::Eyes,
            GitHubReactionSubject::IssueComment,
        )
        .await
        .unwrap();

        let error = call_github_api(CallGitHubApiInput {
            api: Some(api_options(&server)),
            credentials: Some(GitHubChannelCredentials {
                app_id: Some(crate::auth::GitHubAppId::value("test-app")),
                ..Default::default()
            }),
            installation_id: Some(123),
            method: Some(GitHubApiMethod::Get),
            path: "/repos/vercel/eve".to_string(),
            ..Default::default()
        })
        .await
        .unwrap_err();
        assert!(error.downcast_ref::<GitHubApiError>().is_some());
    }

    #[tokio::test]
    async fn fetches_pull_request_metadata_and_bounded_file_lists() {
        let _guard = crate::auth::installation_token_test_lock().await;
        let server = seeded_server().await;
        Mock::given(method("GET"))
            .and(path("/repos/vercel/eve/pulls/7"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "base": { "ref": "main", "repo": { "default_branch": "main", "full_name": "vercel/eve" }, "sha": "base-sha" },
                "changed_files": 1,
                "draft": true,
                "head": { "ref": "feature", "repo": { "full_name": "octocat/eve" }, "sha": "head-sha" },
                "number": 7,
                "title": "Add feature",
                "user": { "id": 42, "login": "octocat", "type": "User" },
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/repos/vercel/eve/pulls/7/files"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([
                { "additions": 2, "deletions": 1, "filename": "src/file.ts", "patch": "@@ patch", "status": "modified" }
            ])))
            .expect(1)
            .mount(&server)
            .await;

        let details = get_github_pull_request(ctx(&server), 7).await.unwrap();
        assert_eq!(details.title, "Add feature");
        assert_eq!(details.base.r#ref.as_deref(), Some("main"));
        assert_eq!(details.head.sha.as_deref(), Some("head-sha"));
        assert!(details.draft);
        assert_eq!(details.number, 7);
        assert_eq!(details.default_branch.as_deref(), Some("main"));
        assert_eq!(details.author.unwrap().login, "octocat");

        let files = list_github_pull_request_files(ctx(&server), 7, Some(5))
            .await
            .unwrap();
        assert_eq!(
            files,
            vec![GitHubPullRequestFile {
                additions: Some(2),
                changes: None,
                deletions: Some(1),
                filename: "src/file.ts".to_string(),
                patch: Some("@@ patch".to_string()),
                status: Some("modified".to_string()),
            }]
        );
    }
}
