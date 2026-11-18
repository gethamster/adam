//! Ports eve's `public/channels/github/checkout.ts`.
//!
//! Trait seam: eve's `checkoutGitHubRepository(sandbox, input)` takes eve's own
//! `SandboxSession` (`shared/sandbox-session.ts`). This port uses the equivalent trait already
//! defined at the framework layer — `adam_definitions::sandbox::SandboxSession` — rather than
//! inventing a duplicate one. `adam-channel-github` does not depend on `adam-sandbox`; a real
//! sandbox backend crate implements `SandboxSession` and hands a `dyn SandboxSession` in here
//! (typically via `SessionContext::get_sandbox()`, called from `crate::defaults`'s
//! `turn.started` handler). This module never performs sandbox execution itself, only issues
//! `run`/`resolve_path`/`set_network_policy` calls against the trait object.

use std::sync::Arc;

use adam_definitions::sandbox::SandboxSession;

#[path = "checkout_credentials.rs"]
mod credentials;
pub use credentials::GITHUB_CREDENTIAL_OVERLAY_OWNER;
#[path = "checkout_noop.rs"]
mod noop;
pub(crate) use noop::checkout_current_if_clean;
// The credentialed path stays unactivated until its combined native journey is qualified.
#[allow(dead_code)]
#[path = "checkout_isolated.rs"]
mod isolated;
#[cfg(test)]
#[path = "checkout_native_tests.rs"]
mod native_tests;
#[allow(dead_code)]
#[path = "checkout_operation.rs"]
mod operation;
#[allow(dead_code)]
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
const GITHUB_CHECKOUT_NETWORK_HINT: &str =
    "Verify the GitHub App installation has access to this repository.";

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

/// Clones a described GitHub repository ref into the given sandbox.
///
/// The default channel handler refuses before sandbox lookup, which could restart a source
/// and restore old credential authority. This entry point also fails critically before any
/// probe or token mint. Its private implementation stays disabled until legacy restoration
/// and shared workspace synchronization have verified boundaries.
///
/// Checkout credentials belong only to an exact ephemeral overlay. The supported isolated
/// `gh api` command path is separate from this fixed checkout workflow.
///
/// Channel-internal; not part of the public GitHub channel API.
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

// Kept separate so the token-free immutable-target path can be restored when the host supplies
// the required boundary attestation. This is not an author-configurable escape hatch.
#[cfg_attr(not(test), allow(dead_code))]
async fn checkout_after_credential_boundary(
    sandbox: &Arc<dyn SandboxSession>,
    input: GitHubCheckoutInput,
    control_path: &str,
) -> Result<GitHubCheckout, BoxError> {
    checkout_identity(&input)?;
    let checkout_path =
        sandbox.resolve_path(input.path.as_deref().unwrap_or(DEFAULT_CHECKOUT_PATH));
    // Resolve a supplied immutable target without fetching metadata or credentials. This also
    // keeps already-complete work usable on a backend that cannot install a credential overlay.
    let local_ref = non_empty(input.r#ref.as_deref()).or_else(|| input.head_sha.clone());
    if let Some(checkout_ref) = local_ref.filter(|value| is_full_git_sha(value))
        && let Some(current_head) = read_checkout_head(sandbox, &checkout_path).await
        && current_head == checkout_ref
    {
        return Ok(GitHubCheckout {
            base_ref: input.base_ref,
            path: checkout_path,
            r#ref: checkout_ref,
            sha: current_head,
        });
    }

    credentials::require_checkout_sandbox(sandbox.as_ref()).await?;
    let descriptor = resolve_checkout_descriptor(&input).await?;
    let checkout_ref = resolve_checkout_ref(input.r#ref.as_deref(), &descriptor)?;
    if is_full_git_sha(&checkout_ref)
        && let Some(current_head) = read_checkout_head(sandbox, &checkout_path).await
        && current_head == checkout_ref
    {
        return Ok(GitHubCheckout {
            base_ref: descriptor.base_ref,
            path: checkout_path,
            r#ref: checkout_ref,
            sha: current_head,
        });
    }
    let depth = normalize_checkout_depth(input.depth)?;
    let fetch_depth = if input.mode == GitHubCheckoutMode::Full {
        String::new()
    } else {
        format!(" --depth {depth}")
    };
    let token = resolve_github_installation_token(ResolveGitHubInstallationTokenInput {
        api: input.api.clone(),
        credentials: input.credentials.clone(),
        installation_id: Some(descriptor.installation_id),
    })
    .await
    .map_err(|_| "GitHub checkout could not resolve its installation credential.")?;
    let work = CheckoutWork {
        descriptor,
        checkout_path,
        checkout_ref,
        fetch_depth,
        include_base: input.include_base,
    };
    credentials::with_checkout_credentials(
        sandbox,
        control_path,
        &token,
        &adam_definitions::context::CancelToken::new(),
        |commands| async move { run_checkout_work(sandbox, commands, work).await },
    )
    .await
}

struct CheckoutWork {
    descriptor: ResolvedCheckoutDescriptor,
    checkout_path: String,
    checkout_ref: String,
    fetch_depth: String,
    include_base: bool,
}

async fn run_checkout_work(
    sandbox: &Arc<dyn SandboxSession>,
    commands: credentials::CheckoutCommands,
    work: CheckoutWork,
) -> Result<GitHubCheckout, BoxError> {
    let CheckoutWork {
        descriptor,
        checkout_path,
        checkout_ref,
        fetch_depth,
        include_base,
    } = work;
    let remote = github_remote_url(&descriptor.owner, &descriptor.repo);
    let fetched_ref = if is_full_git_sha(&checkout_ref) {
        checkout_ref.clone()
    } else {
        "FETCH_HEAD".into()
    };
    for (command, label) in [
        (
            format!("/bin/mkdir -p {}", shell_quote(&checkout_path)),
            "create checkout directory",
        ),
        (
            format!("cd {} && /usr/bin/git init", shell_quote(&checkout_path)),
            "initialize git repository",
        ),
        (
            format!(
                "cd {} && /usr/bin/git remote remove origin >/dev/null 2>&1 || true",
                shell_quote(&checkout_path)
            ),
            "reset git remote",
        ),
        (
            format!(
                "cd {} && /usr/bin/git remote add origin {}",
                shell_quote(&checkout_path),
                shell_quote(&remote)
            ),
            "configure git remote",
        ),
        (
            format!(
                "cd {} && /usr/bin/git fetch{fetch_depth} origin {}",
                shell_quote(&checkout_path),
                shell_quote(&checkout_ref)
            ),
            "fetch GitHub ref",
        ),
        (
            format!(
                "cd {} && /usr/bin/git checkout --detach {}",
                shell_quote(&checkout_path),
                shell_quote(&fetched_ref)
            ),
            "checkout GitHub ref",
        ),
    ] {
        run_checkout_command(sandbox, &commands, &command, label).await?;
    }
    if include_base && let Some(base_sha) = &descriptor.base_sha {
        run_checkout_command(
            sandbox,
            &commands,
            &format!(
                "cd {} && /usr/bin/git fetch{fetch_depth} origin {}",
                shell_quote(&checkout_path),
                shell_quote(base_sha)
            ),
            "fetch GitHub base ref",
        )
        .await?;
    }
    let head = run_checkout_command(
        sandbox,
        &commands,
        &format!(
            "cd {} && /usr/bin/git rev-parse HEAD",
            shell_quote(&checkout_path)
        ),
        "resolve checked out commit",
    )
    .await?;
    let sha = if head.trim().is_empty() {
        descriptor.head_sha.unwrap_or_else(|| checkout_ref.clone())
    } else {
        head.trim().to_owned()
    };
    Ok(GitHubCheckout {
        base_ref: descriptor.base_ref,
        path: checkout_path,
        r#ref: checkout_ref,
        sha,
    })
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

async fn run_checkout_command(
    sandbox: &Arc<dyn SandboxSession>,
    commands: &credentials::CheckoutCommands,
    command: &str,
    label: &str,
) -> Result<String, BoxError> {
    let result = sandbox
        .run(commands.options(command))
        .await
        .map_err(|_| "GitHub checkout command transport failed.")?;
    if result.exit_code == 0 {
        return Ok(commands.redact(&result.stdout));
    }
    let mut parts = vec![format!(
        "GitHub checkout failed during {label} (exit {}).",
        result.exit_code
    )];
    if !result.stderr.is_empty() {
        parts.push(format!("stderr: {}", commands.redact(&result.stderr)));
    }
    if !result.stdout.is_empty() {
        parts.push(format!("stdout: {}", commands.redact(&result.stdout)));
    }
    parts.push(GITHUB_CHECKOUT_NETWORK_HINT.to_string());
    Err(parts.join(" ").into())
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
