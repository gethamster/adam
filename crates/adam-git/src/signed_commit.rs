//! Publish exactly the Git index through GitHub's signed-commit mutation.
//!
//! Tokens remain in the host HTTP client. Git receives only the caller's placeholder
//! environment while the integration holds its credential lease.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use adam_definitions::BoxError;
use adam_definitions::context::CancelToken;
use adam_definitions::sandbox::{SandboxCommandResult, SandboxRunOptions, SandboxSession};
use base64::Engine;
use reqwest::{Client, Method};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use url::Url;

const MAX_API_BYTES: usize = 2 * 1024 * 1024;
const MAX_INDEX_BYTES: usize = 2 * 1024 * 1024;
const MAX_BLOB_BYTES: usize = 25 * 1024 * 1024;
const MAX_TOTAL_BLOB_BYTES: usize = 50 * 1024 * 1024;
const PUBLISHED_WARNING: &str = "GitHub may already have published the signed commit. The local index and worktree were preserved; check the remote branch before retrying.";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SignedCommitInput {
    pub repository: String,
    pub branch: String,
    pub base: Option<String>,
    pub headline: String,
    pub body: Option<String>,
}

/// Host-owned options. `git_env` must contain only opaque placeholders, never a real token.
pub struct SignedCommitOptions {
    pub input: SignedCommitInput,
    pub working_directory: String,
    pub git_binary: String,
    pub git_env: BTreeMap<String, String>,
    pub api_base: String,
    pub token: String,
    pub abort: CancelToken,
}

impl std::fmt::Debug for SignedCommitOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SignedCommitOptions")
            .field("input", &self.input)
            .field("working_directory", &self.working_directory)
            .field("git_binary", &self.git_binary)
            .finish_non_exhaustive()
    }
}

/// Parses arguments after the `gh-signed-commit` executable.
pub fn parse_signed_commit_args(args: &[String]) -> Result<SignedCommitInput, BoxError> {
    let mut values = BTreeMap::new();
    let (chunks, remainder) = args.as_chunks::<2>();
    for pair in chunks {
        let key = pair[0].as_str();
        if !matches!(key, "--repo" | "--branch" | "--base" | "-m" | "-b")
            || values.insert(key, pair[1].clone()).is_some()
        {
            return Err("Unknown or repeated signed-commit argument.".into());
        }
    }
    if !remainder.is_empty() {
        return Err("A signed-commit argument is missing its value.".into());
    }
    let input = SignedCommitInput {
        repository: values
            .remove("--repo")
            .ok_or("--repo owner/name is required.")?,
        branch: values.remove("--branch").ok_or("--branch is required.")?,
        base: values.remove("--base"),
        headline: values.remove("-m").ok_or("-m headline is required.")?,
        body: values.remove("-b"),
    };
    validate_input(&input)?;
    Ok(input)
}

fn validate_input(input: &SignedCommitInput) -> Result<(), BoxError> {
    repository_parts(&input.repository)?;
    if !valid_ref(&input.branch) || input.base.as_deref().is_some_and(|base| !valid_ref(base)) {
        return Err("Signed-commit branch and base must be valid Git refs.".into());
    }
    if input.headline.trim().is_empty()
        || input.headline.len() > 20_000
        || input.body.as_ref().is_some_and(|body| body.len() > 20_000)
    {
        return Err("Signed-commit message is empty or exceeds the command limit.".into());
    }
    Ok(())
}

fn repository_parts(repository: &str) -> Result<(&str, &str), BoxError> {
    let mut parts = repository.split('/');
    let (Some(owner), Some(name), None) = (parts.next(), parts.next(), parts.next()) else {
        return Err("Signed commits require --repo owner/name.".into());
    };
    if owner.is_empty()
        || !owner.as_bytes()[0].is_ascii_alphanumeric()
        || !owner
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'-')
        || name.is_empty()
        || matches!(name, "." | "..")
        || !name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'_' | b'-'))
    {
        return Err("Signed commits require a valid GitHub owner/name.".into());
    }
    Ok((owner, name))
}

pub(crate) fn valid_ref(value: &str) -> bool {
    !value.is_empty()
        && !value.starts_with('-')
        && !value.ends_with('.')
        && !value.ends_with('/')
        && !value.contains("..")
        && !value.contains("//")
        && !value.contains("@{")
        && !value
            .split('/')
            .any(|p| p.starts_with('.') || p.ends_with(".lock"))
        && !value
            .chars()
            .any(|c| c <= '\u{20}' || c == '\u{7f}' || "~^:?*[\\".contains(c))
}

fn oid(value: &str) -> bool {
    value.len() == 40 && value.bytes().all(|c| c.is_ascii_hexdigit())
}

fn valid_path(path: &str) -> bool {
    path.starts_with('/') && !path.chars().any(char::is_control)
}

fn within(workspace: &str, path: &str) -> bool {
    workspace == "/"
        || path == workspace
        || path
            .strip_prefix(workspace)
            .is_some_and(|s| s.starts_with('/'))
}

async fn canonical_directory(
    sandbox: &dyn SandboxSession,
    path: &str,
    abort: &CancelToken,
) -> Result<String, BoxError> {
    if !valid_path(path) {
        return Err("Repository paths must be absolute and contain no control characters.".into());
    }
    let result = sandbox
        .run(SandboxRunOptions {
            cmd: "/bin/pwd".into(),
            args: vec!["-P".into()],
            cwd: Some(path.into()),
            abort: Some(abort.clone()),
            timeout_ms: Some(30_000),
            ..Default::default()
        })
        .await
        .map_err(|_| "Repository directory could not be resolved.")?;
    let path = result.stdout.strip_suffix('\n').unwrap_or(&result.stdout);
    if result.exit_code != 0 || !valid_path(path) {
        return Err("Repository directory could not be resolved.".into());
    }
    Ok(path.into())
}

fn git_environment(options: &SignedCommitOptions) -> BTreeMap<String, String> {
    let mut environment = options.git_env.clone();
    environment.insert("GIT_OPTIONAL_LOCKS".into(), "0".into());
    environment
}

fn git_args(cwd: &str, args: &[String]) -> Vec<String> {
    [
        "-c",
        "core.hooksPath=/dev/null",
        "-c",
        "core.fsmonitor=false",
        "-c",
        "protocol.allow=never",
        "-c",
        "protocol.https.allow=always",
        "-C",
        cwd,
    ]
    .into_iter()
    .map(str::to_string)
    .chain(args.iter().cloned())
    .collect()
}

async fn git(
    sandbox: &dyn SandboxSession,
    options: &SignedCommitOptions,
    cwd: &str,
    args: &[String],
) -> Result<SandboxCommandResult, BoxError> {
    if options.abort.is_cancelled() {
        return Err("Signed commit cancelled.".into());
    }
    sandbox
        .run(SandboxRunOptions {
            cmd: options.git_binary.clone(),
            args: git_args(cwd, args),
            cwd: Some(cwd.into()),
            env: git_environment(options),
            abort: Some(options.abort.clone()),
            timeout_ms: Some(30_000),
            ..Default::default()
        })
        .await
        .map_err(|_| "Signed-commit Git command failed.".into())
}

fn arguments(values: &[&str]) -> Vec<String> {
    values.iter().map(|v| (*v).into()).collect()
}

/// Verifies both the physical worktree root and its Git metadata are inside the workspace.
pub async fn validate_repository_root(
    sandbox: &dyn SandboxSession,
    cwd: &str,
    git_binary: &str,
    abort: &CancelToken,
) -> Result<String, BoxError> {
    if !valid_path(git_binary) {
        return Err("A trusted absolute Git executable is required.".into());
    }
    let workspace = canonical_directory(sandbox, &sandbox.resolve_path(""), abort).await?;
    let root = canonical_directory(sandbox, cwd, abort).await?;
    if !within(&workspace, &root) {
        return Err("Repository root resolves outside the sandbox workspace.".into());
    }
    let options = SignedCommitOptions {
        input: SignedCommitInput {
            repository: "a/b".into(),
            branch: "main".into(),
            base: None,
            headline: "check".into(),
            body: None,
        },
        working_directory: root.clone(),
        git_binary: git_binary.into(),
        git_env: BTreeMap::new(),
        api_base: String::new(),
        token: String::new(),
        abort: abort.clone(),
    };
    let top = git(
        sandbox,
        &options,
        &root,
        &arguments(&["rev-parse", "--show-toplevel"]),
    )
    .await?;
    if top.exit_code != 0 || top.stdout.trim_end_matches('\n') != root {
        return Err("Working directory must be the Git worktree root.".into());
    }
    let metadata = git(
        sandbox,
        &options,
        &root,
        &arguments(&["rev-parse", "--absolute-git-dir"]),
    )
    .await?;
    if metadata.exit_code != 0 {
        return Err("Git metadata could not be resolved.".into());
    }
    let directory =
        canonical_directory(sandbox, metadata.stdout.trim_end_matches('\n'), abort).await?;
    if !within(&workspace, &directory) {
        return Err("Git metadata resolves outside the sandbox workspace.".into());
    }
    Ok(root)
}

async fn git_bytes(
    sandbox: &dyn SandboxSession,
    options: &SignedCommitOptions,
    cwd: &str,
    args: &[String],
    limit: usize,
) -> Result<Vec<u8>, BoxError> {
    // Sandbox stdout is UTF-8 text. Base64 preserves exact index bytes, including binary files.
    // All command values are positional arguments; no model-controlled shell text is evaluated.
    let script = "limit=\"$1\"; shift; \"$@\" | /usr/bin/head -c \"$limit\" | /usr/bin/base64";
    let mut command = arguments(&["-o", "pipefail", "-c", script, "adam-git-index"]);
    command.push((limit + 1).to_string());
    command.push(options.git_binary.clone());
    command.extend(git_args(cwd, args));
    let result = sandbox
        .run(SandboxRunOptions {
            cmd: "/bin/bash".into(),
            args: command,
            cwd: Some(cwd.into()),
            env: git_environment(options),
            abort: Some(options.abort.clone()),
            timeout_ms: Some(30_000),
            ..Default::default()
        })
        .await
        .map_err(|_| "Git index bytes could not be read.")?;
    if result.exit_code != 0 || result.stdout.len() > (limit + 1) * 2 {
        return Err("Git index data could not be read within its size bound.".into());
    }
    let encoded: String = result
        .stdout
        .chars()
        .filter(|c| !c.is_ascii_whitespace())
        .collect();
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .map_err(|_| "Git index returned invalid encoded bytes.")?;
    if bytes.len() > limit {
        return Err("Git index data exceeds its size bound.".into());
    }
    Ok(bytes)
}

async fn staged_changes(
    sandbox: &dyn SandboxSession,
    options: &SignedCommitOptions,
    root: &str,
) -> Result<Value, BoxError> {
    let quiet = git(
        sandbox,
        options,
        root,
        &arguments(&["diff", "--no-ext-diff", "--no-textconv", "--quiet"]),
    )
    .await?;
    if quiet.exit_code != 0 {
        return Err("Unstaged tracked changes would be unsafe; preserve them or stage only authorized changes. The index and worktree were not changed.".into());
    }
    let raw = git_bytes(
        sandbox,
        options,
        root,
        &arguments(&[
            "diff",
            "--cached",
            "--no-renames",
            "--no-ext-diff",
            "--no-textconv",
            "--raw",
            "--no-abbrev",
            "-z",
            "HEAD",
        ]),
        MAX_INDEX_BYTES,
    )
    .await?;
    let tokens: Vec<_> = raw.split(|c| *c == 0).filter(|v| !v.is_empty()).collect();
    if tokens.len() % 2 != 0 {
        return Err("Unexpected staged Git diff output.".into());
    }
    let mut additions = Vec::new();
    let mut deletions = Vec::new();
    let mut total = 0usize;
    let mut paths = BTreeSet::new();
    for pair in tokens.as_chunks::<2>().0 {
        let header = std::str::from_utf8(pair[0]).map_err(|_| "Invalid staged Git diff header.")?;
        let path = std::str::from_utf8(pair[1])
            .map_err(|_| "Signed commits require UTF-8 file names; the index is preserved.")?;
        if path.is_empty()
            || path.starts_with('/')
            || path.split('/').any(|p| matches!(p, "." | ".." | ".git"))
            || !paths.insert(path)
        {
            return Err("Unsafe or duplicate staged path; the index is preserved.".into());
        }
        let fields: Vec<_> = header
            .strip_prefix(':')
            .ok_or("Unexpected staged Git diff header.")?
            .split(' ')
            .collect();
        if fields.len() != 5 || !oid(fields[2]) || !oid(fields[3]) {
            return Err("Unexpected staged Git diff header.".into());
        }
        match fields[4] {
            "A" | "M" | "T" => {
                if fields[1] != "100644" || !matches!(fields[0], "000000" | "100644") {
                    return Err("Signed commits only add or update non-executable regular files; staged modes and contents were preserved.".into());
                }
                let bytes = git_bytes(
                    sandbox,
                    options,
                    root,
                    &arguments(&["cat-file", "blob", fields[3]]),
                    MAX_BLOB_BYTES,
                )
                .await?;
                total = total
                    .checked_add(bytes.len())
                    .ok_or("Staged content exceeds its size bound.")?;
                if total > MAX_TOTAL_BLOB_BYTES {
                    return Err(
                        "Staged content exceeds its size bound; the index is preserved.".into(),
                    );
                }
                additions.push(json!({"path":path,"contents":base64::engine::general_purpose::STANDARD.encode(bytes)}));
            }
            "D" => deletions.push(json!({"path":path})),
            _ => {
                return Err(
                    "Unsupported or unmerged staged change; the index is preserved.".into(),
                );
            }
        }
    }
    if additions.is_empty() && deletions.is_empty() {
        return Err(
            "No staged changes; stage authorized files before running a signed commit.".into(),
        );
    }
    Ok(json!({"additions":additions,"deletions":deletions}))
}

#[derive(Debug)]
pub(crate) struct SignedCredentialRejected;
impl std::fmt::Display for SignedCredentialRejected {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("GitHub rejected the signed-commit credential with HTTP 401. The command may have remote effects; sign in and inspect remote state before retrying.")
    }
}
impl std::error::Error for SignedCredentialRejected {}

struct Api<'a> {
    client: Client,
    base: Url,
    token: &'a str,
    abort: &'a CancelToken,
}
impl<'a> Api<'a> {
    fn new(options: &'a SignedCommitOptions) -> Result<Self, BoxError> {
        let base = Url::parse(&options.api_base).map_err(|_| "Invalid GitHub API base.")?;
        if !matches!(base.scheme(), "http" | "https")
            || base.host_str().is_none()
            || !base.username().is_empty()
            || base.password().is_some()
            || base.query().is_some()
            || base.fragment().is_some()
        {
            return Err("Invalid GitHub API base.".into());
        }
        let client = Client::builder()
            .user_agent(concat!("adam-git/", env!("CARGO_PKG_VERSION")))
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|_| "GitHub HTTP client could not be initialized.")?;
        Ok(Self {
            client,
            base,
            token: &options.token,
            abort: &options.abort,
        })
    }
    async fn request(
        &self,
        method: Method,
        segments: &[&str],
        body: Option<Value>,
        optional: bool,
    ) -> Result<Option<Value>, BoxError> {
        let mutation = method != Method::GET;
        let mut url = self.base.clone();
        {
            let mut path = url
                .path_segments_mut()
                .map_err(|_| "Invalid GitHub API base.")?;
            path.pop_if_empty();
            path.extend(segments);
        }
        let mut request = self
            .client
            .request(method, url)
            .bearer_auth(self.token)
            .header("accept", "application/vnd.github+json")
            .header("x-github-api-version", "2022-11-28");
        if let Some(body) = body {
            request = request.json(&body);
        }
        let mut response = tokio::select! { biased;
            _ = self.abort.cancelled() => return Err(if mutation { PUBLISHED_WARNING } else { "Signed commit cancelled." }.into()),
            response = request.send() => response.map_err(|_| if mutation { PUBLISHED_WARNING } else { "GitHub request failed." })?,
        };
        if optional && response.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if response.status() == reqwest::StatusCode::UNAUTHORIZED {
            return Err(Box::new(SignedCredentialRejected));
        }
        if !response.status().is_success() {
            return Err(format!(
                "GitHub request was rejected with HTTP {}. The local index was preserved.",
                response.status().as_u16()
            )
            .into());
        }
        if response
            .content_length()
            .is_some_and(|n| n > MAX_API_BYTES as u64)
        {
            return Err(if mutation {
                PUBLISHED_WARNING
            } else {
                "GitHub response exceeds its size bound."
            }
            .into());
        }
        let mut bytes = Vec::new();
        loop {
            let chunk = tokio::select! { biased;
                _ = self.abort.cancelled() => return Err(if mutation { PUBLISHED_WARNING } else { "Signed commit cancelled." }.into()),
                chunk = response.chunk() => chunk.map_err(|_| if mutation { PUBLISHED_WARNING } else { "GitHub response could not be read." })?,
            };
            let Some(chunk) = chunk else { break };
            if chunk.len() > MAX_API_BYTES - bytes.len() {
                return Err(if mutation {
                    PUBLISHED_WARNING
                } else {
                    "GitHub response exceeds its size bound."
                }
                .into());
            }
            bytes.extend_from_slice(&chunk);
        }
        serde_json::from_slice(&bytes).map(Some).map_err(|_| {
            if mutation {
                PUBLISHED_WARNING.into()
            } else {
                "GitHub returned invalid JSON.".into()
            }
        })
    }
    async fn head(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
    ) -> Result<Option<String>, BoxError> {
        let reference = format!("heads/{branch}");
        let Some(value) = self
            .request(
                Method::GET,
                &["repos", owner, repo, "git", "ref", &reference],
                None,
                true,
            )
            .await?
        else {
            return Ok(None);
        };
        let sha = value
            .pointer("/object/sha")
            .and_then(Value::as_str)
            .filter(|sha| oid(sha))
            .ok_or("GitHub returned an invalid branch object id.")?;
        Ok(Some(sha.to_ascii_lowercase()))
    }
}

/// Publishes an immutable private snapshot to an existing branch exactly once.
/// The caller persists its operation-specific dispatch intent before allowing the mutation.
pub(crate) async fn publish_private_snapshot<F, Fut>(
    sandbox: &dyn SandboxSession,
    options: &SignedCommitOptions,
    before_publish: F,
) -> Result<String, BoxError>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Result<(), BoxError>>,
{
    validate_input(&options.input)?;
    if options.input.base.is_some() {
        return Err(
            "Mounted signed commits require an existing branch; --base is not supported.".into(),
        );
    }
    let changes = staged_changes(sandbox, options, &options.working_directory).await?;
    let api = Api::new(options)?;
    let (owner, repo) = repository_parts(&options.input.repository)?;
    let head = api
        .head(owner, repo, &options.input.branch)
        .await?
        .ok_or("The signed-commit branch must already exist.")?;
    // Comparing remote HEAD with the snapshotted local HEAD prevents applying an unrelated index.
    let local = git(
        sandbox,
        options,
        &options.working_directory,
        &arguments(&["rev-parse", "HEAD"]),
    )
    .await?;
    if local.exit_code != 0 || local.stdout.trim() != head {
        return Err(
            "The remote branch changed from the snapshotted local HEAD; no commit was published."
                .into(),
        );
    }
    let mut message = json!({"headline":options.input.headline});
    if let Some(body) = &options.input.body {
        message["body"] = Value::String(body.clone());
    }
    let payload = json!({"query":"mutation CreateCommitOnBranch($input: CreateCommitOnBranchInput!) { createCommitOnBranch(input: $input) { commit { oid } } }",
        "variables":{"input":{"branch":{"repositoryNameWithOwner":options.input.repository,"branchName":options.input.branch},
        "expectedHeadOid":head,"message":message,"fileChanges":changes}}});
    before_publish().await?;
    let response = api
        .request(Method::POST, &["graphql"], Some(payload), false)
        .await?
        .ok_or(PUBLISHED_WARNING)?;
    if response
        .get("errors")
        .and_then(Value::as_array)
        .is_some_and(|errors| !errors.is_empty())
    {
        return Err(PUBLISHED_WARNING.into());
    }
    response
        .pointer("/data/createCommitOnBranch/commit/oid")
        .and_then(Value::as_str)
        .filter(|sha| oid(sha))
        .map(str::to_ascii_lowercase)
        .ok_or_else(|| PUBLISHED_WARNING.into())
}

/// Fetches only into the immutable private repository, never the shared source metadata.
pub(crate) async fn fetch_private_publication(
    sandbox: &dyn SandboxSession,
    options: &SignedCommitOptions,
    accepted: &str,
) -> Result<(), BoxError> {
    let (owner, repo) = repository_parts(&options.input.repository)?;
    let remote = format!("https://github.com/{owner}/{repo}.git");
    let result = git(
        sandbox,
        options,
        &options.working_directory,
        &arguments(&[
            "fetch",
            "--no-tags",
            "--",
            &remote,
            &format!("refs/heads/{}", options.input.branch),
        ]),
    )
    .await?;
    if result.exit_code != 0 {
        return Err(PUBLISHED_WARNING.into());
    }
    let result = git(
        sandbox,
        options,
        &options.working_directory,
        &arguments(&["rev-parse", "FETCH_HEAD"]),
    )
    .await?;
    if result.exit_code != 0 || result.stdout.trim() != accepted {
        return Err(PUBLISHED_WARNING.into());
    }
    Ok(())
}

/// Publishes once. Any inconclusive mutation or post-publication local failure forbids blind retry.
pub async fn execute_signed_commit(
    sandbox: &dyn SandboxSession,
    options: &SignedCommitOptions,
) -> Result<SandboxCommandResult, BoxError> {
    validate_input(&options.input)?;
    if options.token.is_empty() {
        return Err("Signed commits require an authorized GitHub token.".into());
    }
    let root = validate_repository_root(
        sandbox,
        &options.working_directory,
        &options.git_binary,
        &options.abort,
    )
    .await?;
    let changes = staged_changes(sandbox, options, &root).await?;
    let api = Api::new(options)?;
    let (owner, repo) = repository_parts(&options.input.repository)?;
    let head = match api.head(owner, repo, &options.input.branch).await? {
        Some(head) => head,
        None => {
            let base = match options.input.base.as_deref() {
                Some(base) => base.to_string(),
                None => api
                    .request(Method::GET, &["repos", owner, repo], None, false)
                    .await?
                    .and_then(|v| {
                        v.get("default_branch")
                            .and_then(Value::as_str)
                            .map(str::to_string)
                    })
                    .filter(|base| valid_ref(base))
                    .ok_or("GitHub returned an invalid default branch.")?,
            };
            let head = api
                .head(owner, repo, &base)
                .await?
                .ok_or("Signed-commit base branch does not exist.")?;
            api.request(
                Method::POST,
                &["repos", owner, repo, "git", "refs"],
                Some(json!({"ref":format!("refs/heads/{}",options.input.branch),"sha":head})),
                false,
            )
            .await?;
            head
        }
    };
    let mut message = json!({"headline":options.input.headline});
    if let Some(body) = &options.input.body {
        message["body"] = Value::String(body.clone());
    }
    let query = "mutation CreateCommitOnBranch($input: CreateCommitOnBranchInput!) { createCommitOnBranch(input: $input) { commit { oid } } }";
    let payload = api.request(Method::POST, &["graphql"], Some(json!({"query":query,"variables":{"input":{"branch":{"repositoryNameWithOwner":options.input.repository,"branchName":options.input.branch},"expectedHeadOid":head,"message":message,"fileChanges":changes}}})), false).await?.ok_or(PUBLISHED_WARNING)?;
    if payload
        .get("errors")
        .and_then(Value::as_array)
        .is_some_and(|errors| !errors.is_empty())
    {
        return Err(PUBLISHED_WARNING.into());
    }
    let accepted = payload
        .pointer("/data/createCommitOnBranch/commit/oid")
        .and_then(Value::as_str)
        .filter(|sha| oid(sha))
        .ok_or(PUBLISHED_WARNING)?
        .to_ascii_lowercase();
    let remote = format!("https://github.com/{owner}/{repo}.git");
    let fetched = git(
        sandbox,
        options,
        &root,
        &arguments(&[
            "fetch",
            "--no-tags",
            "--",
            &remote,
            &format!("refs/heads/{}", options.input.branch),
        ]),
    )
    .await
    .map_err(|_| PUBLISHED_WARNING)?;
    if fetched.exit_code != 0 {
        return Err(PUBLISHED_WARNING.into());
    }
    let fetched_head = git(
        sandbox,
        options,
        &root,
        &arguments(&["rev-parse", "FETCH_HEAD"]),
    )
    .await
    .map_err(|_| PUBLISHED_WARNING)?;
    if fetched_head.exit_code != 0 || fetched_head.stdout.trim() != accepted {
        return Err(PUBLISHED_WARNING.into());
    }
    let reset = git(
        sandbox,
        options,
        &root,
        &arguments(&["reset", "--soft", &accepted]),
    )
    .await
    .map_err(|_| PUBLISHED_WARNING)?;
    if reset.exit_code != 0 {
        return Err(PUBLISHED_WARNING.into());
    }
    Ok(SandboxCommandResult {
        exit_code: 0,
        stdout: format!("{accepted}\n"),
        stderr: String::new(),
    })
}

#[cfg(test)]
#[path = "signed_commit_tests.rs"]
mod tests;
