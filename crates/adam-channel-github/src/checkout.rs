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

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_definitions::sandbox::{
    DomainRule, HeaderTransform, SandboxNetworkPolicy, SandboxRunOptions, SandboxSession,
};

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
/// Runs on every turn via the channel's `turn.started` handler, which resolves the session
/// sandbox from its `ctx` and passes it in. The sandbox persists for the session, so when the
/// workspace is already at the target commit this is a no-op probe — no token is minted and
/// nothing is fetched.
///
/// The installation token is brokered at the sandbox firewall (`sandbox.set_network_policy`)
/// rather than embedded in the remote URL, so it never enters the sandbox process. Requires a
/// firewall-capable backend; a local/no-op backend that rejects `set_network_policy` cannot run
/// this path against a private repository.
///
/// Channel-internal; not part of the public GitHub channel API.
pub async fn checkout_github_repository(
    sandbox: &Arc<dyn SandboxSession>,
    input: GitHubCheckoutInput,
) -> Result<GitHubCheckout, BoxError> {
    let descriptor = resolve_checkout_descriptor(&input).await?;
    let checkout_path =
        sandbox.resolve_path(input.path.as_deref().unwrap_or(DEFAULT_CHECKOUT_PATH));
    let checkout_ref = resolve_checkout_ref(input.r#ref.as_deref(), &descriptor)?;

    if is_full_git_sha(&checkout_ref)
        && let Some(current_head) = read_checkout_head(sandbox, &checkout_path).await
        && current_head == checkout_ref
    {
        return Ok(GitHubCheckout {
            base_ref: descriptor.base_ref.clone(),
            path: checkout_path,
            r#ref: checkout_ref,
            sha: current_head,
        });
    }

    let depth = normalize_checkout_depth(input.depth)?;
    let full = input.mode == GitHubCheckoutMode::Full;
    let fetch_depth = if full {
        String::new()
    } else {
        format!(" --depth {depth}")
    };
    let token = resolve_github_installation_token(ResolveGitHubInstallationTokenInput {
        api: input.api.clone(),
        credentials: input.credentials.clone(),
        installation_id: Some(descriptor.installation_id),
    })
    .await?;
    let remote = github_remote_url(&descriptor.owner, &descriptor.repo);
    let fetched_ref = if is_full_git_sha(&checkout_ref) {
        checkout_ref.clone()
    } else {
        "FETCH_HEAD".to_string()
    };

    // Broker the installation token at the sandbox firewall: git fetches a clean (token-free)
    // URL and the platform injects `Authorization` on egress to GitHub, so the token never
    // enters the sandbox process. The `"*"` rule keeps the agent's other egress open.
    sandbox
        .set_network_policy(github_git_broker_network_policy(token))
        .await?;

    run_checkout_command(
        sandbox,
        &format!("mkdir -p {}", shell_quote(&checkout_path)),
        "create checkout directory",
    )
    .await?;
    run_checkout_command(
        sandbox,
        &format!("cd {} && git init", shell_quote(&checkout_path)),
        "initialize git repository",
    )
    .await?;
    run_checkout_command(
        sandbox,
        &format!(
            "cd {} && git remote remove origin >/dev/null 2>&1 || true",
            shell_quote(&checkout_path)
        ),
        "reset git remote",
    )
    .await?;
    run_checkout_command(
        sandbox,
        &format!(
            "cd {} && git remote add origin {}",
            shell_quote(&checkout_path),
            shell_quote(&remote)
        ),
        "configure git remote",
    )
    .await?;
    run_checkout_command(
        sandbox,
        &format!(
            "cd {} && GIT_TERMINAL_PROMPT=0 git fetch{fetch_depth} origin {}",
            shell_quote(&checkout_path),
            shell_quote(&checkout_ref)
        ),
        "fetch GitHub ref",
    )
    .await?;
    run_checkout_command(
        sandbox,
        &format!(
            "cd {} && git checkout --detach {}",
            shell_quote(&checkout_path),
            shell_quote(&fetched_ref)
        ),
        "checkout GitHub ref",
    )
    .await?;
    if input.include_base
        && let Some(base_sha) = &descriptor.base_sha
    {
        run_checkout_command(
            sandbox,
            &format!(
                "cd {} && GIT_TERMINAL_PROMPT=0 git fetch{fetch_depth} origin {}",
                shell_quote(&checkout_path),
                shell_quote(base_sha)
            ),
            "fetch GitHub base ref",
        )
        .await?;
    }

    let head = run_checkout_command(
        sandbox,
        &format!("cd {} && git rev-parse HEAD", shell_quote(&checkout_path)),
        "resolve checked out commit",
    )
    .await?;
    let sha = {
        let trimmed = head.trim();
        if !trimmed.is_empty() {
            trimmed.to_string()
        } else {
            descriptor
                .head_sha
                .clone()
                .unwrap_or_else(|| checkout_ref.clone())
        }
    };
    Ok(GitHubCheckout {
        base_ref: descriptor.base_ref,
        path: checkout_path,
        r#ref: checkout_ref,
        sha,
    })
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
    let owner = non_empty(input.owner.as_deref())
        .ok_or("GitHub checkout requires a repository owner and name.")?;
    let repo = non_empty(input.repo.as_deref())
        .ok_or("GitHub checkout requires a repository owner and name.")?;
    let installation_id = input
        .installation_id
        .ok_or("GitHub checkout requires a GitHub App installation id.")?;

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
    let result = sandbox
        .run(SandboxRunOptions::shell(format!(
            "cd {} && git rev-parse HEAD 2>/dev/null",
            shell_quote(checkout_path)
        )))
        .await
        .ok()?;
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
    command: &str,
    label: &str,
) -> Result<String, BoxError> {
    let result = sandbox.run(SandboxRunOptions::shell(command)).await?;
    if result.exit_code == 0 {
        return Ok(result.stdout);
    }
    let mut parts = vec![format!(
        "GitHub checkout failed during {label} (exit {}).",
        result.exit_code
    )];
    if !result.stderr.is_empty() {
        parts.push(format!("stderr: {}", result.stderr));
    }
    if !result.stdout.is_empty() {
        parts.push(format!("stdout: {}", result.stdout));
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

/// Brokers a GitHub installation token at the sandbox firewall without exposing it to the
/// process running git. `codeload.github.com` is required for redirects from shallow fetches
/// (`shared/git.ts`'s `gitHubGitBrokerNetworkPolicy`).
pub fn github_git_broker_network_policy(token: String) -> SandboxNetworkPolicy {
    use base64::Engine as _;
    let authorization = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode(format!("x-access-token:{token}"))
    );
    let rule = vec![DomainRule {
        match_: None,
        transform: Some(vec![HeaderTransform {
            headers: BTreeMap::from([("Authorization".to_string(), authorization)]),
        }]),
    }];
    let mut allow = BTreeMap::new();
    allow.insert("*".to_string(), Vec::new());
    allow.insert("github.com".to_string(), rule.clone());
    allow.insert("codeload.github.com".to_string(), rule);
    SandboxNetworkPolicy::Allow { allow }
}

/// Wraps a value in POSIX single quotes, escaping embedded single quotes (`shared/shell-quote.ts`).
pub fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::{
        SeedGitHubInstallationTokenInput, clear_github_installation_token_cache,
        seed_github_installation_token_for_tests,
    };
    use adam_definitions::sandbox::{
        SandboxCommandResult, SandboxProcess, SandboxReadTextFileOptions, SandboxRemovePathOptions,
    };
    use adam_definitions::{BoxFuture, BoxStream};
    use bytes::Bytes;
    use parking_lot::Mutex;
    use pretty_assertions::assert_eq;
    use std::sync::Arc;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    type RunHandler = Arc<dyn Fn(&SandboxRunOptions) -> SandboxCommandResult + Send + Sync>;

    struct MockSandbox {
        run_handler: RunHandler,
        command_log: Mutex<Vec<String>>,
        network_policy_updates: Mutex<Vec<SandboxNetworkPolicy>>,
    }

    impl SandboxSession for MockSandbox {
        fn id(&self) -> &str {
            "mock"
        }
        fn resolve_path(&self, path: &str) -> String {
            path.to_string()
        }
        fn run(
            &self,
            options: SandboxRunOptions,
        ) -> BoxFuture<'_, Result<SandboxCommandResult, BoxError>> {
            Box::pin(async move {
                let command = options.shell_command().unwrap_or_default().to_string();
                self.command_log.lock().push(command);
                Ok((self.run_handler)(&options))
            })
        }
        fn spawn(
            &self,
            _options: SandboxRunOptions,
        ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
            Box::pin(async { Err("not supported".into()) })
        }
        fn read_file(
            &self,
            _path: &str,
        ) -> BoxFuture<'_, Result<Option<BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>>
        {
            Box::pin(async { Ok(None) })
        }
        fn read_binary_file(&self, _path: &str) -> BoxFuture<'_, Result<Option<Bytes>, BoxError>> {
            Box::pin(async { Ok(None) })
        }
        fn read_text_file(
            &self,
            _options: SandboxReadTextFileOptions,
        ) -> BoxFuture<'_, Result<Option<String>, BoxError>> {
            Box::pin(async { Ok(None) })
        }
        fn write_file(
            &self,
            _path: &str,
            _data: BoxStream<'static, Result<Bytes, BoxError>>,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
        fn write_binary_file(
            &self,
            _path: &str,
            _data: Bytes,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
        fn write_text_file(
            &self,
            _path: &str,
            _text: String,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
        fn remove_path(
            &self,
            _options: SandboxRemovePathOptions,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
        fn set_network_policy(
            &self,
            policy: SandboxNetworkPolicy,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            self.network_policy_updates.lock().push(policy);
            Box::pin(async { Ok(()) })
        }
    }

    fn mock_sandbox(
        run_handler: impl Fn(&SandboxRunOptions) -> SandboxCommandResult + Send + Sync + 'static,
    ) -> Arc<MockSandbox> {
        Arc::new(MockSandbox {
            run_handler: Arc::new(run_handler),
            command_log: Mutex::new(Vec::new()),
            network_policy_updates: Mutex::new(Vec::new()),
        })
    }

    async fn seed_tokens() {
        clear_github_installation_token_cache();
        seed_github_installation_token_for_tests(SeedGitHubInstallationTokenInput {
            api_base_url: Some("https://api.github.com"),
            app_id: None,
            installation_id: 55,
            token: "ghs_checkout",
            clock: None,
        });
    }

    fn test_credentials() -> GitHubChannelCredentials {
        GitHubChannelCredentials {
            app_id: Some(crate::auth::GitHubAppId::value("test-app")),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn fetches_and_checks_out_a_shallow_commit_brokering_the_token_at_the_firewall() {
        let _guard = crate::auth::installation_token_test_lock().await;
        seed_tokens().await;
        let head_sha = "a".repeat(40);
        let base_sha = "b".repeat(40);
        let head_sha_clone = head_sha.clone();
        let sandbox = mock_sandbox(move |options| {
            let command = options.shell_command().unwrap_or_default();
            if command.contains("git rev-parse HEAD 2>/dev/null") {
                SandboxCommandResult {
                    exit_code: 128,
                    stderr: String::new(),
                    stdout: String::new(),
                }
            } else if command.contains("git rev-parse HEAD") {
                SandboxCommandResult {
                    exit_code: 0,
                    stderr: String::new(),
                    stdout: format!("{head_sha_clone}\n"),
                }
            } else {
                SandboxCommandResult {
                    exit_code: 0,
                    stderr: String::new(),
                    stdout: String::new(),
                }
            }
        });
        let sandbox_dyn: Arc<dyn SandboxSession> = sandbox.clone();

        let checkout = checkout_github_repository(
            &sandbox_dyn,
            GitHubCheckoutInput {
                base_ref: Some("main".to_string()),
                base_sha: Some(base_sha.clone()),
                credentials: Some(test_credentials()),
                head_sha: Some(head_sha.clone()),
                include_base: true,
                installation_id: Some(55),
                owner: Some("vercel".to_string()),
                repo: Some("eve".to_string()),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        assert_eq!(
            checkout,
            GitHubCheckout {
                base_ref: Some("main".to_string()),
                path: "/workspace".to_string(),
                r#ref: head_sha.clone(),
                sha: head_sha.clone(),
            }
        );
        let log = sandbox.command_log.lock().clone();
        assert!(log.contains(&format!(
            "cd '/workspace' && GIT_TERMINAL_PROMPT=0 git fetch --depth 1 origin '{head_sha}'"
        )));
        assert!(log.contains(&format!(
            "cd '/workspace' && git checkout --detach '{head_sha}'"
        )));
        assert!(log.contains(&format!(
            "cd '/workspace' && GIT_TERMINAL_PROMPT=0 git fetch --depth 1 origin '{base_sha}'"
        )));
        assert!(
            log.contains(
                &"cd '/workspace' && git remote add origin 'https://github.com/vercel/eve.git'"
                    .to_string()
            )
        );
        assert!(
            !log.iter()
                .any(|command| command.contains("git remote set-url"))
        );
        assert!(!log.iter().any(|command| command.contains("ghs_checkout")));

        let policies = sandbox.network_policy_updates.lock().clone();
        assert_eq!(policies.len(), 1);
        match &policies[0] {
            SandboxNetworkPolicy::Allow { allow } => {
                assert_eq!(allow.get("*"), Some(&Vec::new()));
                assert!(allow.contains_key("github.com"));
                assert!(allow.contains_key("codeload.github.com"));
            }
            _ => panic!("expected an Allow policy"),
        }
    }

    #[tokio::test]
    async fn skips_fetch_when_the_workspace_is_already_at_the_target_commit() {
        let _guard = crate::auth::installation_token_test_lock().await;
        seed_tokens().await;
        let head_sha = "a".repeat(40);
        let head_sha_clone = head_sha.clone();
        let sandbox = mock_sandbox(move |options| {
            let command = options.shell_command().unwrap_or_default();
            if command.contains("git rev-parse HEAD 2>/dev/null") {
                SandboxCommandResult {
                    exit_code: 0,
                    stderr: String::new(),
                    stdout: format!("{head_sha_clone}\n"),
                }
            } else {
                SandboxCommandResult {
                    exit_code: 0,
                    stderr: String::new(),
                    stdout: String::new(),
                }
            }
        });
        let sandbox_dyn: Arc<dyn SandboxSession> = sandbox.clone();

        let checkout = checkout_github_repository(
            &sandbox_dyn,
            GitHubCheckoutInput {
                base_ref: Some("main".to_string()),
                credentials: Some(test_credentials()),
                head_sha: Some(head_sha.clone()),
                include_base: true,
                installation_id: Some(55),
                owner: Some("vercel".to_string()),
                repo: Some("eve".to_string()),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        assert_eq!(
            checkout,
            GitHubCheckout {
                base_ref: Some("main".to_string()),
                path: "/workspace".to_string(),
                r#ref: head_sha.clone(),
                sha: head_sha,
            }
        );
        assert!(
            !sandbox
                .command_log
                .lock()
                .iter()
                .any(|c| c.contains("git fetch"))
        );
        assert!(sandbox.network_policy_updates.lock().is_empty());
    }

    #[tokio::test]
    async fn falls_back_to_refs_pull_when_pr_metadata_lacks_a_head_sha() {
        let _guard = crate::auth::installation_token_test_lock().await;
        seed_tokens().await;
        let server = MockServer::start().await;
        seed_github_installation_token_for_tests(SeedGitHubInstallationTokenInput {
            api_base_url: Some(&server.uri()),
            app_id: Some("test-app"),
            installation_id: 55,
            token: "ghs_checkout",
            clock: None,
        });
        Mock::given(method("GET"))
            .and(path("/repos/vercel/eve/pulls/7"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "base": { "ref": "main", "repo": { "default_branch": "main", "full_name": "vercel/eve" }, "sha": "b".repeat(40) },
                "head": { "ref": "feature", "repo": { "full_name": "octocat/eve" }, "sha": null },
                "number": 7,
                "title": "Checkout",
            })))
            .expect(1)
            .mount(&server)
            .await;
        let resolved_sha = "c".repeat(40);
        let resolved_sha_clone = resolved_sha.clone();
        let sandbox = mock_sandbox(move |options| {
            let command = options.shell_command().unwrap_or_default();
            if command.contains("git rev-parse HEAD") {
                SandboxCommandResult {
                    exit_code: 0,
                    stderr: String::new(),
                    stdout: format!("{resolved_sha_clone}\n"),
                }
            } else {
                SandboxCommandResult {
                    exit_code: 0,
                    stderr: String::new(),
                    stdout: String::new(),
                }
            }
        });
        let sandbox_dyn: Arc<dyn SandboxSession> = sandbox.clone();

        let checkout = checkout_github_repository(
            &sandbox_dyn,
            GitHubCheckoutInput {
                api: Some(crate::api::GitHubApiOptions {
                    api_base_url: Some(server.uri()),
                    ..Default::default()
                }),
                credentials: Some(test_credentials()),
                installation_id: Some(55),
                owner: Some("vercel".to_string()),
                pull_request_number: Some(7),
                repo: Some("eve".to_string()),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        assert_eq!(checkout.r#ref, "refs/pull/7/head");
        let log = sandbox.command_log.lock().clone();
        assert!(log.contains(
            &"cd '/workspace' && GIT_TERMINAL_PROMPT=0 git fetch --depth 1 origin 'refs/pull/7/head'".to_string()
        ));
    }

    #[tokio::test]
    async fn surfaces_fetch_failures_with_an_installation_access_hint() {
        let _guard = crate::auth::installation_token_test_lock().await;
        seed_tokens().await;
        let sandbox = mock_sandbox(|options| {
            let command = options.shell_command().unwrap_or_default();
            if command.contains("git fetch") {
                SandboxCommandResult {
                    exit_code: 128,
                    stderr: "fatal: could not read from remote repository".to_string(),
                    stdout: String::new(),
                }
            } else {
                SandboxCommandResult {
                    exit_code: 0,
                    stderr: String::new(),
                    stdout: String::new(),
                }
            }
        });
        let sandbox_dyn: Arc<dyn SandboxSession> = sandbox;

        let error = checkout_github_repository(
            &sandbox_dyn,
            GitHubCheckoutInput {
                credentials: Some(test_credentials()),
                head_sha: Some("e".repeat(40)),
                installation_id: Some(55),
                owner: Some("vercel".to_string()),
                repo: Some("eve".to_string()),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("Verify the GitHub App installation has access to this repository")
        );
    }

    #[test]
    fn shell_quote_escapes_embedded_single_quotes() {
        assert_eq!(shell_quote("it's"), "'it'\\''s'");
    }

    #[test]
    fn is_full_git_sha_requires_forty_hex_characters() {
        assert!(is_full_git_sha(&"a".repeat(40)));
        assert!(!is_full_git_sha("abc123"));
    }
}
