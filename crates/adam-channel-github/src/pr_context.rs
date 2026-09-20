//! Ports eve's `public/channels/github/pr-context.ts`.

use crate::BoxError;
use crate::api::{
    GitHubApiOptions, GitHubPullRequestDetails, GitHubPullRequestFile, GitHubResourceContext,
    get_github_pull_request, list_github_compare_files, list_github_pull_request_files,
};
use crate::auth::GitHubChannelCredentials;

const MAX_FILES: u32 = 50;
const MAX_PATCH_BYTES: usize = 20_000;
const PR_BODY_MAX_LENGTH: usize = 4_000;

/// Built-in glob patterns excluded from the diff loaded into model context.
///
/// These files are large and generated; their patch text seldom helps the model and consumes
/// context budget. They are still listed with their stats so the agent knows they changed, and
/// the full file is always available from the checkout.
pub const GITHUB_DEFAULT_EXCLUDED_DIFF_FILES: &[&str] = &[
    "**/pnpm-lock.yaml",
    "**/package-lock.json",
    "**/npm-shrinkwrap.json",
    "**/yarn.lock",
    "**/bun.lockb",
    "**/Cargo.lock",
    "**/go.sum",
    "**/poetry.lock",
    "**/Pipfile.lock",
    "**/uv.lock",
    "**/composer.lock",
    "**/Gemfile.lock",
    "**/*.min.js",
    "**/*.min.css",
    "**/*.map",
    "**/*.snap",
];

/// Controls the pull-request diff injected into GitHub-triggered turns.
#[derive(Clone, Default)]
pub struct GitHubPullRequestContextConfig {
    /// Additional glob patterns excluded from the diff loaded into model context. Extends the
    /// built-in [`GITHUB_DEFAULT_EXCLUDED_DIFF_FILES`] list; it does not replace it. Excluded
    /// files are still listed with their stats; only the patch body is omitted.
    pub excluded_files: Vec<String>,
}

/// Input for [`build_github_pull_request_context`].
#[derive(Clone, Default)]
pub struct GitHubPullRequestContextInput {
    pub api: Option<GitHubApiOptions>,
    /// When set with `head_sha`, file patches load via the compare API for this exact base/head
    /// pair instead of `/pulls/{number}/files` (current head).
    pub base_sha: Option<String>,
    pub config: Option<GitHubPullRequestContextConfig>,
    pub credentials: Option<GitHubChannelCredentials>,
    /// Webhook-resolved head SHA for this turn. When set, metadata and diffs pin to this commit
    /// so injected context matches sandbox checkout.
    pub head_sha: Option<String>,
    pub installation_id: Option<i64>,
    pub owner: String,
    pub pull_request_number: Option<i64>,
    pub repo: String,
}

/// Builds bounded, one-shot pull-request background for a GitHub turn: PR metadata plus the
/// changed-file diff (noisy files excluded from the patch).
///
/// The returned strings are intended for a send operation's `context`; each is appended as a
/// `role: "user"` message to session history before the delivery message.
pub async fn build_github_pull_request_context(
    input: GitHubPullRequestContextInput,
) -> Result<Option<Vec<String>>, BoxError> {
    let Some(pull_request_number) = input.pull_request_number else {
        return Ok(None);
    };

    let ctx = GitHubResourceContext {
        api: input.api.clone(),
        credentials: input.credentials.clone(),
        installation_id: input.installation_id,
        owner: input.owner.clone(),
        repo: input.repo.clone(),
    };
    let details = with_pinned_pull_request_shas(
        get_github_pull_request(ctx.clone(), pull_request_number).await?,
        input.base_sha.as_deref(),
        input.head_sha.as_deref(),
    );
    let mut lines = render_pull_request_metadata(&details);

    let pinned_base_sha =
        non_empty(input.base_sha.as_deref()).or(non_empty(details.base.sha.as_deref()));
    let pinned_head_sha =
        non_empty(input.head_sha.as_deref()).or(non_empty(details.head.sha.as_deref()));
    let files = if non_empty(input.head_sha.as_deref()).is_some()
        && let (Some(head_sha), Some(base_sha)) = (&pinned_head_sha, &pinned_base_sha)
    {
        let mut files = list_github_compare_files(ctx.clone(), base_sha, head_sha).await?;
        files.truncate(MAX_FILES as usize);
        files
    } else {
        list_github_pull_request_files(ctx, pull_request_number, Some(MAX_FILES)).await?
    };

    let mut excluded: Vec<String> = GITHUB_DEFAULT_EXCLUDED_DIFF_FILES
        .iter()
        .map(|pattern| pattern.to_string())
        .collect();
    if let Some(config) = &input.config {
        excluded.extend(config.excluded_files.iter().cloned());
    }
    lines.push(String::new());
    lines.extend(render_pull_request_files(&files, &excluded));

    Ok(Some(vec![format!(
        "GitHub pull request context for the current turn. \nUse this as background for the user's GitHub comment.\n\n{}",
        lines.join("\n")
    )]))
}

/// Merges channel-generated PR context before hook-provided context.
pub fn merge_github_context(
    github: Option<Vec<String>>,
    hook: Option<Vec<String>>,
) -> Option<Vec<String>> {
    let github = github.unwrap_or_default();
    let hook = hook.unwrap_or_default();
    if github.is_empty() && hook.is_empty() {
        return None;
    }
    Some(github.into_iter().chain(hook).collect())
}

fn with_pinned_pull_request_shas(
    mut details: GitHubPullRequestDetails,
    base_sha: Option<&str>,
    head_sha: Option<&str>,
) -> GitHubPullRequestDetails {
    let head_sha = non_empty(head_sha);
    let base_sha = non_empty(base_sha);
    if head_sha.is_none() && base_sha.is_none() {
        return details;
    }
    if let Some(base_sha) = base_sha {
        details.base.sha = Some(base_sha.to_string());
    }
    if let Some(head_sha) = head_sha {
        details.head.sha = Some(head_sha.to_string());
    }
    details
}

fn non_empty(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(str::to_string)
}

fn render_pull_request_metadata(details: &GitHubPullRequestDetails) -> Vec<String> {
    let mut lines = vec![
        "<github_pull_request>".to_string(),
        format!("number: {}", details.number),
        format!("title: {}", details.title),
        format!("state: {}", details.state.as_deref().unwrap_or("unknown")),
        format!("draft: {}", if details.draft { "true" } else { "false" }),
    ];
    if let Some(author) = &details.author {
        lines.push(format!("author: {}", author.login));
    }
    if let Some(html_url) = &details.html_url {
        lines.push(format!("url: {html_url}"));
    }
    if let Some(base_ref) = &details.base.r#ref {
        lines.push(format!("base_ref: {base_ref}"));
    }
    if let Some(base_sha) = &details.base.sha {
        lines.push(format!("base_sha: {base_sha}"));
    }
    if let Some(head_ref) = &details.head.r#ref {
        lines.push(format!("head_ref: {head_ref}"));
    }
    if let Some(head_sha) = &details.head.sha {
        lines.push(format!("head_sha: {head_sha}"));
    }
    if let Some(mergeable) = details.mergeable {
        lines.push(format!(
            "mergeable: {}",
            if mergeable { "true" } else { "false" }
        ));
    }
    if let Some(changed_files) = details.changed_files {
        lines.push(format!("changed_files: {changed_files}"));
    }
    if let Some(additions) = details.additions {
        lines.push(format!("additions: {additions}"));
    }
    if let Some(deletions) = details.deletions {
        lines.push(format!("deletions: {deletions}"));
    }
    if let Some(body) = &details.body {
        lines.push(String::new());
        lines.push("body:".to_string());
        lines.push(indent(&truncate_text(body, PR_BODY_MAX_LENGTH)));
    }
    lines.push("</github_pull_request>".to_string());
    lines
}

fn render_pull_request_files(
    files: &[GitHubPullRequestFile],
    excluded_patterns: &[String],
) -> Vec<String> {
    if files.is_empty() {
        return vec![
            "<github_pull_request_files>".to_string(),
            "none".to_string(),
            "</github_pull_request_files>".to_string(),
        ];
    }

    let mut lines = vec!["<github_pull_request_files>".to_string()];
    let mut remaining_patch_bytes: i64 = MAX_PATCH_BYTES as i64;
    let mut truncated = false;

    for file in files {
        lines.push(render_file_summary(file));

        if file_matches_any_glob(&file.filename, excluded_patterns) {
            lines.push("  patch omitted (excluded)".to_string());
            continue;
        }
        let Some(patch) = &file.patch else { continue };

        if remaining_patch_bytes <= 0 {
            truncated = true;
            continue;
        }

        let result = truncate_by_bytes(patch, remaining_patch_bytes as usize);
        lines.push("patch:".to_string());
        lines.push(indent(&result.text));
        remaining_patch_bytes -= result.bytes as i64;
        if result.truncated {
            truncated = true;
            remaining_patch_bytes = 0;
        }
    }

    if truncated {
        lines.push(String::new());
        lines.push("patches_truncated: true".to_string());
        lines.push(format!("max_patch_bytes: {MAX_PATCH_BYTES}"));
    }
    lines.push("</github_pull_request_files>".to_string());
    lines
}

fn render_file_summary(file: &GitHubPullRequestFile) -> String {
    let mut stats = Vec::new();
    stats.push(
        file.status
            .clone()
            .unwrap_or_else(|| "modified".to_string()),
    );
    if let Some(additions) = file.additions {
        stats.push(format!("+{additions}"));
    }
    if let Some(deletions) = file.deletions {
        stats.push(format!("-{deletions}"));
    }
    format!("- {}{}", file.filename, format_stats(&stats))
}

fn format_stats(stats: &[String]) -> String {
    if stats.is_empty() {
        String::new()
    } else {
        format!(" ({})", stats.join(", "))
    }
}

/// Returns true when a file path matches any of the provided glob patterns.
pub fn file_matches_any_glob(filename: &str, patterns: &[String]) -> bool {
    patterns
        .iter()
        .any(|pattern| glob_matches(pattern, filename))
}

/// One compiled glob token: eve's `globToRegExp` never emits more than these three constructs
/// (a literal character, `[^/]*` for a lone `*`, or `.*` for `**`).
#[derive(Clone, Copy)]
enum GlobToken {
    Literal(char),
    AnyExceptSlash,
    Any,
}

/// Minimal glob matcher supporting `*`, `**/`, and literal segments — enough for the lockfile /
/// generated-file exclusion patterns this module and its callers use, ported from eve's
/// `globToRegExp` without a `regex` crate dependency. Not a general-purpose glob engine.
fn glob_matches(pattern: &str, filename: &str) -> bool {
    let pattern_chars: Vec<char> = pattern.chars().collect();
    let mut tokens = Vec::new();
    let mut index = 0;
    while index < pattern_chars.len() {
        let ch = pattern_chars[index];
        if ch == '*' {
            if pattern_chars.get(index + 1) == Some(&'*') {
                tokens.push(GlobToken::Any);
                index += 1;
                if pattern_chars.get(index + 1) == Some(&'/') {
                    index += 1;
                }
            } else {
                tokens.push(GlobToken::AnyExceptSlash);
            }
        } else {
            tokens.push(GlobToken::Literal(ch));
        }
        index += 1;
    }
    let text_chars: Vec<char> = filename.chars().collect();
    matches_glob_tokens(&tokens, &text_chars)
}

fn matches_glob_tokens(tokens: &[GlobToken], text: &[char]) -> bool {
    match tokens.split_first() {
        None => text.is_empty(),
        Some((GlobToken::Literal(c), rest)) => {
            !text.is_empty() && text[0] == *c && matches_glob_tokens(rest, &text[1..])
        }
        Some((GlobToken::AnyExceptSlash, rest)) => {
            for split in 0..=text.len() {
                if text[..split].contains(&'/') {
                    break;
                }
                if matches_glob_tokens(rest, &text[split..]) {
                    return true;
                }
            }
            false
        }
        Some((GlobToken::Any, rest)) => {
            for split in 0..=text.len() {
                if matches_glob_tokens(rest, &text[split..]) {
                    return true;
                }
            }
            false
        }
    }
}

struct TruncateResult {
    bytes: usize,
    text: String,
    truncated: bool,
}

fn truncate_by_bytes(text: &str, max_bytes: usize) -> TruncateResult {
    if text.len() <= max_bytes {
        return TruncateResult {
            bytes: text.len(),
            text: text.to_string(),
            truncated: false,
        };
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    TruncateResult {
        bytes: max_bytes,
        text: format!("{}\n[truncated]", &text[..end]),
        truncated: true,
    }
}

fn truncate_text(text: &str, max_length: usize) -> String {
    if text.chars().count() <= max_length {
        return text.to_string();
    }
    let truncated: String = text.chars().take(max_length).collect();
    format!("{truncated}\n[truncated]")
}

fn indent(text: &str) -> String {
    text.split('\n')
        .map(|line| format!("  {line}"))
        .collect::<Vec<_>>()
        .join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::{
        SeedGitHubInstallationTokenInput, clear_github_installation_token_cache,
        seed_github_installation_token_for_tests,
    };
    use pretty_assertions::assert_eq;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    async fn seeded_server() -> MockServer {
        clear_github_installation_token_cache();
        let server = MockServer::start().await;
        seed_github_installation_token_for_tests(SeedGitHubInstallationTokenInput {
            api_base_url: Some(&server.uri()),
            app_id: None,
            installation_id: 55,
            token: "ghs_test",
            clock: None,
        });
        server
    }

    fn pull_request_json(overrides: serde_json::Value) -> serde_json::Value {
        let mut base = serde_json::json!({
            "additions": 12,
            "base": { "ref": "main", "repo": { "default_branch": "main", "full_name": "vercel/eve" }, "sha": "base-sha" },
            "body": "This PR adds GitHub context.",
            "changed_files": 2,
            "deletions": 3,
            "draft": false,
            "head": { "ref": "feature/github", "repo": { "full_name": "octocat/eve" }, "sha": "head-sha" },
            "html_url": "https://github.test/vercel/eve/pull/7",
            "mergeable": true,
            "number": 7,
            "state": "open",
            "title": "Add GitHub context",
            "user": { "id": 42, "login": "octocat", "type": "User" },
        });
        for (key, value) in overrides.as_object().unwrap() {
            base[key] = value.clone();
        }
        base
    }

    fn base_input(server: &MockServer) -> GitHubPullRequestContextInput {
        GitHubPullRequestContextInput {
            api: Some(GitHubApiOptions {
                api_base_url: Some(server.uri()),
                ..Default::default()
            }),
            credentials: Some(GitHubChannelCredentials {
                app_id: Some(crate::auth::GitHubAppId::value("test-app")),
                ..Default::default()
            }),
            installation_id: Some(55),
            owner: "vercel".to_string(),
            pull_request_number: Some(7),
            repo: "eve".to_string(),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn keeps_webhook_sha_when_live_pr_head_is_different_at_context_build_time() {
        let _guard = crate::auth::installation_token_test_lock().await;
        let server = seeded_server().await;
        let webhook_head = "abc111fromwebhook";
        let webhook_base = "base999fromwebhook";
        let live_head = "xyz999alreadyongithub";

        Mock::given(method("GET"))
            .and(path("/repos/vercel/eve/pulls/7"))
            .respond_with(ResponseTemplate::new(200).set_body_json(pull_request_json(serde_json::json!({
                "base": { "ref": "main", "repo": { "full_name": "vercel/eve" }, "sha": "other-live-base" },
                "head": { "ref": "feature/github", "repo": { "full_name": "octocat/eve" }, "sha": live_head },
            }))))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path(format!("/repos/vercel/eve/compare/{webhook_base}...{webhook_head}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "files": [{ "additions": 1, "deletions": 0, "filename": "packages/eve/src/at-abc.ts", "patch": "@@ diff for abc111", "status": "added" }]
            })))
            .expect(1)
            .mount(&server)
            .await;

        let mut input = base_input(&server);
        input.base_sha = Some(webhook_base.to_string());
        input.head_sha = Some(webhook_head.to_string());
        let messages = build_github_pull_request_context(input)
            .await
            .unwrap()
            .unwrap();
        let text = &messages[0];
        assert!(text.contains(&format!("head_sha: {webhook_head}")));
        assert!(text.contains(&format!("base_sha: {webhook_base}")));
        assert!(!text.contains(live_head));
        assert!(text.contains("- packages/eve/src/at-abc.ts"));
        assert!(text.contains("@@ diff for abc111"));
    }

    #[tokio::test]
    async fn builds_metadata_and_the_changed_file_diff_by_default() {
        let _guard = crate::auth::installation_token_test_lock().await;
        let server = seeded_server().await;
        Mock::given(method("GET"))
            .and(path("/repos/vercel/eve/pulls/7"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(pull_request_json(serde_json::json!({}))),
            )
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/repos/vercel/eve/pulls/7/files"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([
                { "additions": 4, "deletions": 1, "filename": "packages/eve/src/github.ts", "patch": "@@ real patch", "status": "modified" }
            ])))
            .expect(1)
            .mount(&server)
            .await;

        let messages = build_github_pull_request_context(base_input(&server))
            .await
            .unwrap()
            .unwrap();
        let text = &messages[0];
        assert!(text.contains("title: Add GitHub context"));
        assert!(text.contains("head_sha: head-sha"));
        assert!(text.contains("<github_pull_request_files>"));
        assert!(text.contains("- packages/eve/src/github.ts (modified, +4, -1)"));
        assert!(text.contains("@@ real patch"));
    }

    #[tokio::test]
    async fn lists_built_in_excluded_lock_files_but_omits_their_patch() {
        let _guard = crate::auth::installation_token_test_lock().await;
        let server = seeded_server().await;
        Mock::given(method("GET"))
            .and(path("/repos/vercel/eve/pulls/7"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(pull_request_json(serde_json::json!({}))),
            )
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/repos/vercel/eve/pulls/7/files"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([
                { "additions": 900, "deletions": 12, "filename": "pnpm-lock.yaml", "patch": "MASSIVE LOCK DIFF", "status": "modified" }
            ])))
            .expect(1)
            .mount(&server)
            .await;

        let messages = build_github_pull_request_context(base_input(&server))
            .await
            .unwrap()
            .unwrap();
        let text = &messages[0];
        assert!(text.contains("- pnpm-lock.yaml (modified, +900, -12)"));
        assert!(text.contains("patch omitted (excluded)"));
        assert!(!text.contains("MASSIVE LOCK DIFF"));
    }

    #[tokio::test]
    async fn extends_the_exclusion_list_with_config_excluded_files() {
        let _guard = crate::auth::installation_token_test_lock().await;
        let server = seeded_server().await;
        Mock::given(method("GET"))
            .and(path("/repos/vercel/eve/pulls/7"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(pull_request_json(serde_json::json!({}))),
            )
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/repos/vercel/eve/pulls/7/files"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([
                { "filename": "src/api.generated.ts", "patch": "GENERATED OUTPUT", "status": "modified" }
            ])))
            .expect(1)
            .mount(&server)
            .await;

        let mut input = base_input(&server);
        input.config = Some(GitHubPullRequestContextConfig {
            excluded_files: vec!["**/*.generated.ts".to_string()],
        });
        let messages = build_github_pull_request_context(input)
            .await
            .unwrap()
            .unwrap();
        let text = &messages[0];
        assert!(text.contains("- src/api.generated.ts"));
        assert!(text.contains("patch omitted (excluded)"));
        assert!(!text.contains("GENERATED OUTPUT"));
    }

    #[tokio::test]
    async fn truncates_patch_context_past_the_byte_budget() {
        let _guard = crate::auth::installation_token_test_lock().await;
        let server = seeded_server().await;
        Mock::given(method("GET"))
            .and(path("/repos/vercel/eve/pulls/7"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(pull_request_json(serde_json::json!({}))),
            )
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/repos/vercel/eve/pulls/7/files"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([
                { "filename": "src/a.ts", "patch": "x".repeat(25_000), "status": "modified" }
            ])))
            .expect(1)
            .mount(&server)
            .await;

        let messages = build_github_pull_request_context(base_input(&server))
            .await
            .unwrap()
            .unwrap();
        let text = &messages[0];
        assert!(text.contains("[truncated]"));
        assert!(text.contains("patches_truncated: true"));
        assert!(text.contains("max_patch_bytes: 20000"));
    }

    #[tokio::test]
    async fn returns_none_when_there_is_no_pull_request() {
        let _guard = crate::auth::installation_token_test_lock().await;
        let server = seeded_server().await;
        let mut input = base_input(&server);
        input.pull_request_number = None;
        let messages = build_github_pull_request_context(input).await.unwrap();
        assert_eq!(messages, None);
    }

    #[test]
    fn glob_matching_supports_double_star_and_single_star_segments() {
        assert!(file_matches_any_glob(
            "pnpm-lock.yaml",
            &["**/pnpm-lock.yaml".to_string()]
        ));
        assert!(file_matches_any_glob(
            "packages/eve/pnpm-lock.yaml",
            &["**/pnpm-lock.yaml".to_string()]
        ));
        assert!(file_matches_any_glob(
            "src/api.generated.ts",
            &["**/*.generated.ts".to_string()]
        ));
        assert!(!file_matches_any_glob(
            "src/api.ts",
            &["**/*.generated.ts".to_string()]
        ));
    }
}
