//! Git command helpers and the brokered-credential boundary (`self-modification/git.ts`).
//!
//! The two narrow sandbox surfaces eve spells as `Pick<SandboxSession, "run">` and
//! `Pick<SandboxSession, "setNetworkPolicy">` are traits here, so tests can supply a fake without
//! implementing the whole [`SandboxSession`] surface. [`SandboxSessionSurface`] adapts a real
//! session to them.
//!
//! `isFullGitSha`, `isValidGitRef`, `gitHubRemoteUrl` and `gitHubGitBrokerNetworkPolicy` live in
//! eve's `shared/git.ts`. adam's copy of that file sits in `adam-channel-github`, which this crate
//! is not allowed to depend on (the check-deps rule keeps the self-modification slice off the
//! channel tier), so the four pure helpers are restated here — see the crate's final report.

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;

use adam_definitions::sandbox::{
    DomainRule, HeaderTransform, SandboxCommandResult, SandboxNetworkPolicy, SandboxRunOptions,
    SandboxSession,
};
use adam_definitions::{BoxError, BoxFuture};
use base64::Engine;

use crate::SelfModificationError;
use crate::network_policy::SELF_MODIFICATION_BASELINE_NETWORK_POLICY;

const MAX_ERROR_OUTPUT: usize = 2_000;

/// eve's `Pick<SandboxSession, "run">`.
pub trait CommandSandbox: Send + Sync {
    /// Runs one shell command string, as eve's `sandbox.run({ command })` does.
    fn run(&self, command: String) -> BoxFuture<'_, Result<SandboxCommandResult, BoxError>>;
}

/// eve's `Pick<SandboxSession, "setNetworkPolicy">`.
pub trait PolicySandbox: Send + Sync {
    fn set_network_policy(
        &self,
        policy: SandboxNetworkPolicy,
    ) -> BoxFuture<'_, Result<(), BoxError>>;
}

/// eve's `CheckoutSandbox`: `Pick<SandboxSession, "run" | "setNetworkPolicy">`.
pub trait CheckoutSandbox: CommandSandbox + PolicySandbox {}

impl<T: CommandSandbox + PolicySandbox + ?Sized> CheckoutSandbox for T {}

/// Adapts a live [`SandboxSession`] to the narrow surfaces above.
#[derive(Clone)]
pub struct SandboxSessionSurface(pub Arc<dyn SandboxSession>);

impl SandboxSessionSurface {
    pub fn new(session: Arc<dyn SandboxSession>) -> Self {
        Self(session)
    }

    pub fn session(&self) -> &Arc<dyn SandboxSession> {
        &self.0
    }

    /// Stable identifier of the backend session; the workspace lock key is derived from it.
    pub fn id(&self) -> &str {
        self.0.id()
    }
}

impl CommandSandbox for SandboxSessionSurface {
    fn run(&self, command: String) -> BoxFuture<'_, Result<SandboxCommandResult, BoxError>> {
        self.0.run(SandboxRunOptions::shell(command))
    }
}

impl PolicySandbox for SandboxSessionSurface {
    fn set_network_policy(
        &self,
        policy: SandboxNetworkPolicy,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        self.0.set_network_policy(policy)
    }
}

/// Returns whether a value is a complete Git object SHA (`shared/git.ts`).
pub fn is_full_git_sha(value: &str) -> bool {
    value.len() == 40 && value.chars().all(|c| c.is_ascii_hexdigit())
}

/// Returns whether a value can safely be used as a Git ref (`shared/git.ts`).
pub fn is_valid_git_ref(value: &str) -> bool {
    !(value.is_empty()
        || value.starts_with('-')
        || value.ends_with('.')
        || value.ends_with('/')
        || value.contains("..")
        || value.contains("//")
        || value.contains("@{")
        || value.contains('\\')
        || value
            .split('/')
            .any(|part| part.is_empty() || part.starts_with('.') || part.ends_with(".lock"))
        || value.chars().any(|c| {
            c <= '\u{20}' || c == '\u{7f}' || matches!(c, '~' | '^' | ':' | '?' | '*' | '[')
        }))
}

/// Builds the token-free HTTPS remote used by GitHub fetches (`shared/git.ts`).
pub fn github_remote_url(owner: &str, repo: &str) -> String {
    format!("https://github.com/{owner}/{repo}.git")
}

/// Brokers a GitHub installation token at the sandbox firewall without exposing it to the process
/// running git (`shared/git.ts`). `codeload.github.com` is required for redirects from shallow
/// fetches.
pub fn github_git_broker_network_policy(token: &str) -> SandboxNetworkPolicy {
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

/// Installs the broker policy, runs `operation`, then restores the baseline policy — always, and
/// before any failure is reported. A revocation failure supersedes the operation's own error.
pub async fn with_brokered_github_credential<T, F, Fut>(
    sandbox: &dyn PolicySandbox,
    token: &str,
    operation: F,
) -> Result<T, SelfModificationError>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<T, SelfModificationError>>,
{
    let outcome: Result<T, SelfModificationError> = match sandbox
        .set_network_policy(github_git_broker_network_policy(token))
        .await
    {
        Ok(()) => operation().await,
        Err(error) => Err(SelfModificationError::new(error.to_string())),
    };

    if let Err(revocation_error) = sandbox
        .set_network_policy(SELF_MODIFICATION_BASELINE_NETWORK_POLICY)
        .await
    {
        let cause = match &outcome {
            Ok(_) => revocation_error.to_string(),
            Err(error) => format!("{error}; {revocation_error}"),
        };
        return Err(SelfModificationError::new(format!(
            "Could not revoke the brokered GitHub credential from the sandbox. Caused by: {cause}"
        )));
    }

    outcome
}

/// Runs a command and returns its stdout, failing on a non-zero exit.
pub async fn git_output(
    sandbox: &dyn CommandSandbox,
    command: &str,
    trim: bool,
) -> Result<String, SelfModificationError> {
    let result = sandbox
        .run(command.to_string())
        .await
        .map_err(|error| SelfModificationError::new(error.to_string()))?;
    if result.exit_code != 0 {
        return Err(git_command_error(command, &result));
    }
    Ok(if trim {
        result.stdout.trim().to_string()
    } else {
        result.stdout
    })
}

/// Runs a command, discarding stdout and failing on a non-zero exit.
pub async fn run_git_command(
    sandbox: &dyn CommandSandbox,
    command: &str,
) -> Result<(), SelfModificationError> {
    let result = sandbox
        .run(command.to_string())
        .await
        .map_err(|error| SelfModificationError::new(error.to_string()))?;
    if result.exit_code != 0 {
        return Err(git_command_error(command, &result));
    }
    Ok(())
}

fn git_command_error(command: &str, result: &SandboxCommandResult) -> SelfModificationError {
    let stderr = truncate(result.stderr.trim());
    let stdout = truncate(result.stdout.trim());
    let mut parts = vec![format!(
        "Git command failed with exit {}: {command}",
        result.exit_code
    )];
    if !stderr.is_empty() {
        parts.push(format!("stderr: {stderr}"));
    }
    if !stdout.is_empty() {
        parts.push(format!("stdout: {stdout}"));
    }
    SelfModificationError::new(parts.join("; "))
}

fn truncate(value: &str) -> String {
    if value.chars().count() <= MAX_ERROR_OUTPUT {
        value.to_string()
    } else {
        let head: String = value.chars().take(MAX_ERROR_OUTPUT).collect();
        format!("{head}…")
    }
}

#[cfg(test)]
pub(crate) mod test_support {
    use super::*;
    use parking_lot::Mutex;

    /// The fake eve's tests build inline: records commands and policies, and can be told to fail
    /// a specific command or the nth policy update.
    pub struct FakeSandbox {
        pub commands: Mutex<Vec<String>>,
        pub policies: Mutex<Vec<SandboxNetworkPolicy>>,
        pub fail_policy_at: Option<usize>,
        #[allow(clippy::type_complexity)]
        pub run: Box<dyn Fn(&str) -> SandboxCommandResult + Send + Sync>,
    }

    impl FakeSandbox {
        pub fn new(run: impl Fn(&str) -> SandboxCommandResult + Send + Sync + 'static) -> Self {
            Self {
                commands: Mutex::new(Vec::new()),
                policies: Mutex::new(Vec::new()),
                fail_policy_at: None,
                run: Box::new(run),
            }
        }

        pub fn failing_policy_at(mut self, index: usize) -> Self {
            self.fail_policy_at = Some(index);
            self
        }

        pub fn commands(&self) -> Vec<String> {
            self.commands.lock().clone()
        }

        pub fn joined_commands(&self) -> String {
            self.commands().join("\n")
        }

        pub fn policies(&self) -> Vec<SandboxNetworkPolicy> {
            self.policies.lock().clone()
        }
    }

    impl CommandSandbox for FakeSandbox {
        fn run(&self, command: String) -> BoxFuture<'_, Result<SandboxCommandResult, BoxError>> {
            self.commands.lock().push(command.clone());
            let result = (self.run)(&command);
            Box::pin(async move { Ok(result) })
        }
    }

    impl PolicySandbox for FakeSandbox {
        fn set_network_policy(
            &self,
            policy: SandboxNetworkPolicy,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            let mut policies = self.policies.lock();
            policies.push(policy);
            let failed = self.fail_policy_at == Some(policies.len());
            drop(policies);
            Box::pin(async move {
                if failed {
                    return Err::<(), BoxError>("policy update failed".into());
                }
                Ok(())
            })
        }
    }

    pub fn ok(stdout: &str) -> SandboxCommandResult {
        SandboxCommandResult {
            exit_code: 0,
            stdout: stdout.to_string(),
            stderr: String::new(),
        }
    }

    pub fn failed() -> SandboxCommandResult {
        SandboxCommandResult {
            exit_code: 1,
            stdout: String::new(),
            stderr: "failed".to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::*;
    use super::*;

    #[test]
    fn recognizes_full_git_shas_and_refs() {
        assert!(is_full_git_sha(&"a".repeat(40)));
        assert!(is_full_git_sha(&"A".repeat(40)));
        assert!(!is_full_git_sha("abc123"));
        assert!(is_valid_git_ref("main"));
        assert!(is_valid_git_ref("release/production"));
        assert!(is_valid_git_ref("release/v1.2.3"));
        assert!(is_valid_git_ref("feature/café"));
        assert!(!is_valid_git_ref("main.lock"));
        assert!(!is_valid_git_ref("main; curl bad"));
        assert!(!is_valid_git_ref(""));
    }

    #[test]
    fn brokers_the_token_as_a_header_transform() {
        let policy = github_git_broker_network_policy("secret-token");
        let SandboxNetworkPolicy::Allow { allow } = policy else {
            panic!("expected an allow-list policy");
        };
        assert!(allow.contains_key("*"));
        assert!(allow["*"].is_empty());
        let header = allow["github.com"][0].transform.as_ref().unwrap()[0]
            .headers
            .get("Authorization")
            .cloned()
            .unwrap();
        assert_eq!(
            header,
            format!(
                "Basic {}",
                base64::engine::general_purpose::STANDARD.encode("x-access-token:secret-token")
            )
        );
        assert_eq!(allow["codeload.github.com"], allow["github.com"]);
    }

    /// (`shared/git.test.ts`) "uses a clean GitHub remote and brokers credentials only at the
    /// firewall".
    #[test]
    fn uses_a_clean_github_remote_and_brokers_credentials_only_at_the_firewall() {
        assert_eq!(
            github_remote_url("vercel", "eve"),
            "https://github.com/vercel/eve.git"
        );
        let policy = github_git_broker_network_policy("secret");
        let SandboxNetworkPolicy::Allow { allow } = policy else {
            panic!("expected an allow-list policy");
        };
        let authorization = format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode("x-access-token:secret")
        );
        let expected_rule = vec![DomainRule {
            match_: None,
            transform: Some(vec![HeaderTransform {
                headers: BTreeMap::from([("Authorization".to_string(), authorization)]),
            }]),
        }];
        assert_eq!(allow.len(), 3);
        assert_eq!(allow["*"], Vec::new());
        assert_eq!(allow["codeload.github.com"], expected_rule);
        assert_eq!(allow["github.com"], expected_rule);
    }

    #[tokio::test]
    async fn restores_the_baseline_policy_after_success_and_failure() {
        let sandbox = FakeSandbox::new(|_| ok(""));
        let value = with_brokered_github_credential(&sandbox, "token", || async { Ok(7) })
            .await
            .unwrap();
        assert_eq!(value, 7);
        assert_eq!(
            sandbox.policies().last(),
            Some(&SELF_MODIFICATION_BASELINE_NETWORK_POLICY)
        );

        let sandbox = FakeSandbox::new(|_| ok(""));
        let error = with_brokered_github_credential(&sandbox, "token", || async {
            Err::<(), _>(SelfModificationError::new("checkout failed"))
        })
        .await
        .unwrap_err();
        assert_eq!(error.to_string(), "checkout failed");
        assert_eq!(
            sandbox.policies().last(),
            Some(&SELF_MODIFICATION_BASELINE_NETWORK_POLICY)
        );
    }

    #[tokio::test]
    async fn reports_a_revocation_failure() {
        let sandbox = FakeSandbox::new(|_| ok("")).failing_policy_at(2);
        let error = with_brokered_github_credential(&sandbox, "token", || async { Ok(()) })
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("Could not revoke the brokered GitHub credential"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn reports_git_command_failures_with_bounded_output() {
        let sandbox = FakeSandbox::new(|_| failed());
        let error = run_git_command(&sandbox, "git status").await.unwrap_err();
        assert_eq!(
            error.to_string(),
            "Git command failed with exit 1: git status; stderr: failed"
        );
    }
}
