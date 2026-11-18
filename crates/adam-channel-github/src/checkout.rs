//! Channel checkout through an exact native event lease, private Git metadata and workspace transaction.

use std::sync::Arc;

use adam_definitions::sandbox::SandboxSession;

#[path = "checkout_credentials.rs"]
mod credentials;
pub use credentials::GITHUB_CREDENTIAL_OVERLAY_OWNER;
#[path = "checkout_noop.rs"]
mod noop;
pub(crate) use noop::checkout_current_if_clean;
#[path = "checkout_isolated.rs"]
mod isolated;
pub(crate) use isolated::checkout_with_native_boundary as checkout_for_native_event;
#[cfg(test)]
#[path = "checkout_native_tests.rs"]
mod native_tests;
#[path = "checkout_operation.rs"]
mod operation;
pub(crate) use operation::{
    recover_session as recover_checkout_session, retire_session as retire_checkout_session,
};
#[path = "checkout_private.rs"]
mod private;

use crate::BoxError;
use crate::api::{
    GitHubApiOptions, GitHubResourceContext, get_github_pull_request, get_github_repository,
};
use crate::auth::{
    GitHubChannelCredentials, ResolveGitHubInstallationTokenInput,
    resolve_github_installation_token,
};

const DEFAULT_CHECKOUT_PATH: &str = "/workspace";
const DEFAULT_CHECKOUT_DEPTH: u32 = 1;

/// Clone mode for [`GitHubCheckoutInput`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum GitHubCheckoutMode {
    #[default]
    Shallow,
    Full,
}

/// Result returned after a GitHub checkout completes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GitHubCheckout {
    pub base_ref: Option<String>,
    pub path: String,
    pub r#ref: String,
    pub sha: String,
}

/// Descriptor used by channel-owned checkout paths.
#[derive(Clone, Default)]
pub struct GitHubCheckoutInput {
    pub api: Option<GitHubApiOptions>,
    pub base_ref: Option<String>,
    pub base_sha: Option<String>,
    pub credentials: Option<GitHubChannelCredentials>,
    pub default_branch: Option<String>,
    pub depth: Option<u32>,
    pub head_ref: Option<String>,
    pub head_sha: Option<String>,
    pub include_base: bool,
    pub installation_id: Option<i64>,
    pub mode: GitHubCheckoutMode,
    pub owner: Option<String>,
    pub path: Option<String>,
    pub pull_request_number: Option<i64>,
    pub r#ref: Option<String>,
    pub repo: Option<String>,
}

/// A raw sandbox does not carry native channel-event or strict source-access authority.
/// Callers without those capabilities fail before any probe or credential resolution.
pub async fn checkout_github_repository(
    _sandbox: &Arc<dyn SandboxSession>,
    _input: GitHubCheckoutInput,
) -> Result<GitHubCheckout, BoxError> {
    Err(checkout_boundary_error())
}

/// Also used before the default handler looks up a sandbox: lookup may restore old authority.
pub(crate) fn checkout_boundary_error() -> BoxError {
    Box::new(adam_channel::ChannelBoundaryError::new(
        "GitHub checkout requires verified clean credential state and isolated credential execution.",
    ))
}

fn checkout_identity(input: &GitHubCheckoutInput) -> Result<(String, String, i64), BoxError> {
    let owner = non_empty(input.owner.as_deref())
        .ok_or("GitHub checkout requires a repository owner and name.")?;
    let repo = non_empty(input.repo.as_deref())
        .ok_or("GitHub checkout requires a repository owner and name.")?;
    let installation_id = input
        .installation_id
        .ok_or("GitHub checkout requires a GitHub App installation id.")?;
    Ok((owner, repo, installation_id))
}

struct ResolvedCheckoutDescriptor {
    base_ref: Option<String>,
    base_sha: Option<String>,
    default_branch: Option<String>,
    head_ref: Option<String>,
    head_sha: Option<String>,
    installation_id: i64,
    owner: String,
    pull_request_number: Option<i64>,
    repo: String,
}

async fn resolve_checkout_descriptor(
    input: &GitHubCheckoutInput,
) -> Result<ResolvedCheckoutDescriptor, BoxError> {
    let (owner, repo, installation_id) = checkout_identity(input)?;

    let pull_request_number = input.pull_request_number;
    let explicit_ref = non_empty(input.r#ref.as_deref());

    let needs_pull_request = pull_request_number.is_some()
        && ((explicit_ref.is_none()
            && ((input.head_sha.is_none() && input.head_ref.is_none())
                || input.default_branch.is_none()))
            || (input.include_base && input.base_sha.is_none())
            || (input.include_base && input.base_ref.is_none()));

    let pull_request = if needs_pull_request {
        let ctx = GitHubResourceContext {
            api: input.api.clone(),
            credentials: input.credentials.clone(),
            installation_id: Some(installation_id),
            owner: owner.clone(),
            repo: repo.clone(),
        };
        Some(get_github_pull_request(ctx, pull_request_number.unwrap()).await?)
    } else {
        None
    };

    let default_branch = match non_empty(input.default_branch.as_deref()) {
        Some(value) => Some(value),
        None => match pull_request
            .as_ref()
            .and_then(|pr| pr.default_branch.clone())
        {
            Some(value) => Some(value),
            None => {
                resolve_repository_default_branch(input, &owner, &repo, pull_request_number).await?
            }
        },
    };

    Ok(ResolvedCheckoutDescriptor {
        base_ref: input
            .base_ref
            .clone()
            .or_else(|| pull_request.as_ref().and_then(|pr| pr.base.r#ref.clone())),
        base_sha: input
            .base_sha
            .clone()
            .or_else(|| pull_request.as_ref().and_then(|pr| pr.base.sha.clone())),
        default_branch,
        head_ref: input
            .head_ref
            .clone()
            .or_else(|| pull_request.as_ref().and_then(|pr| pr.head.r#ref.clone())),
        head_sha: input
            .head_sha
            .clone()
            .or_else(|| pull_request.as_ref().and_then(|pr| pr.head.sha.clone())),
        installation_id,
        owner,
        pull_request_number,
        repo,
    })
}

async fn resolve_repository_default_branch(
    input: &GitHubCheckoutInput,
    owner: &str,
    repo: &str,
    pull_request_number: Option<i64>,
) -> Result<Option<String>, BoxError> {
    if pull_request_number.is_some() {
        return Ok(None);
    }
    if non_empty(input.r#ref.as_deref()).is_some() {
        return Ok(None);
    }
    if non_empty(input.head_sha.as_deref()).is_some() {
        return Ok(None);
    }
    if non_empty(input.head_ref.as_deref()).is_some() {
        return Ok(None);
    }
    let ctx = GitHubResourceContext {
        api: input.api.clone(),
        credentials: input.credentials.clone(),
        installation_id: input.installation_id,
        owner: owner.to_string(),
        repo: repo.to_string(),
    };
    Ok(get_github_repository(ctx, None).await?.default_branch)
}

fn resolve_checkout_ref(
    explicit_ref: Option<&str>,
    descriptor: &ResolvedCheckoutDescriptor,
) -> Result<String, BoxError> {
    if let Some(explicit_ref) = non_empty(explicit_ref) {
        return Ok(explicit_ref);
    }
    if let Some(head_sha) = &descriptor.head_sha {
        return Ok(head_sha.clone());
    }
    if let Some(pull_request_number) = descriptor.pull_request_number {
        return Ok(format!("refs/pull/{pull_request_number}/head"));
    }
    if let Some(head_ref) = &descriptor.head_ref {
        return Ok(head_ref.clone());
    }
    if let Some(default_branch) = &descriptor.default_branch {
        return Ok(default_branch.clone());
    }
    Err("GitHub checkout could not resolve a ref to fetch.".into())
}

async fn read_checkout_head(
    sandbox: &Arc<dyn SandboxSession>,
    checkout_path: &str,
) -> Option<String> {
    let mut options = credentials::probe_options(format!(
        "cd {} && /usr/bin/git rev-parse HEAD 2>/dev/null",
        shell_quote(checkout_path),
    ));
    options.timeout_ms = Some(5_000);
    let result = sandbox.run(options).await.ok()?;
    if result.exit_code != 0 {
        return None;
    }
    let head = result.stdout.trim();
    if is_full_git_sha(head) {
        Some(head.to_string())
    } else {
        None
    }
}

fn normalize_checkout_depth(value: Option<u32>) -> Result<u32, BoxError> {
    match value {
        None => Ok(DEFAULT_CHECKOUT_DEPTH),
        Some(0) => Err("GitHub checkout depth must be a positive number.".into()),
        Some(value) => Ok(value),
    }
}

fn non_empty(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(str::to_string)
}

/// Returns whether a value is a complete Git object SHA (`shared/git.ts`'s `isFullGitSha`).
pub fn is_full_git_sha(value: &str) -> bool {
    value.len() == 40 && value.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Builds the token-free HTTPS remote used by GitHub fetches (`shared/git.ts`'s
/// `gitHubRemoteUrl`).
pub fn github_remote_url(owner: &str, repo: &str) -> String {
    format!("https://github.com/{owner}/{repo}.git")
}

/// Wraps a value in POSIX single quotes, escaping embedded single quotes (`shared/shell-quote.ts`).
pub fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

#[cfg(test)]
#[path = "checkout_tests.rs"]
mod tests;
