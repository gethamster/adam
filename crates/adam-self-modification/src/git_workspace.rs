//! The disposable proposal checkout (`self-modification/git-workspace.ts`).

use adam_tools::shell_quote;

use crate::SelfModificationError;
use crate::config::GitHubRepository;
use crate::git::{
    CheckoutSandbox, CommandSandbox, git_output, github_remote_url, run_git_command,
    with_brokered_github_credential,
};
use crate::identifiers::{DEFAULT_GIT_REF_LABEL, assert_full_sha, assert_git_ref};

/// The mount's own configuration file: never editable by the agent (`proposal.rs` protects it).
pub const SELF_MODIFICATION_CONFIG_PATH: &str = "agent/extensions/self-modification/extension.rs";
pub const WORKSPACE_PATH: &str = "/workspace";
pub const REPOSITORY_PATH: &str = "/workspace/repository";
/// eve's `refs/eve-self-modification/base`.
pub const BASE_REF: &str = "refs/adam-self-modification/base";

const GIT_FETCH_ENV: &str =
    "GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null GIT_LFS_SKIP_SMUDGE=1 GIT_TERMINAL_PROMPT=0";

/// Trusted workspace metadata: every field is derived by the framework, never from tool input.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreparedSelfModificationWorkspace {
    pub base_sha: String,
    pub directory: String,
    pub repository: GitHubRepository,
    pub repository_path: String,
    pub target_branch: String,
}

/// Inputs to [`prepare_self_modification_workspace`].
pub struct PrepareSelfModificationWorkspaceInput<'a> {
    pub directory: &'a str,
    pub repository: GitHubRepository,
    pub sandbox: &'a dyn CheckoutSandbox,
    pub target_branch: &'a str,
    pub token: &'a str,
}

/// Prepares a token-free remote and immutable target-branch checkout for one child session.
pub async fn prepare_self_modification_workspace(
    input: PrepareSelfModificationWorkspaceInput<'_>,
) -> Result<PreparedSelfModificationWorkspace, SelfModificationError> {
    assert_git_ref(input.target_branch, DEFAULT_GIT_REF_LABEL)?;
    let remote = github_remote_url(&input.repository.owner, &input.repository.repo);
    let repository_path = shell_quote(REPOSITORY_PATH);
    let sandbox = input.sandbox;
    let target_branch = input.target_branch;
    with_brokered_github_credential(sandbox, input.token, || async {
        run_git_command(
            sandbox,
            &format!("rm -rf {repository_path} && mkdir -p {repository_path}"),
        )
        .await?;
        run_git_command(sandbox, &format!("git -C {repository_path} init")).await?;
        run_git_command(
            sandbox,
            &format!(
                "git -C {repository_path} remote add origin {}",
                shell_quote(&remote)
            ),
        )
        .await?;
        run_git_command(
            sandbox,
            &format!(
                "{GIT_FETCH_ENV} git -C {repository_path} fetch --no-tags origin {}",
                shell_quote(&format!("refs/heads/{target_branch}"))
            ),
        )
        .await?;
        run_git_command(
            sandbox,
            &format!("git -C {repository_path} update-ref {BASE_REF} FETCH_HEAD"),
        )
        .await?;
        run_git_command(
            sandbox,
            &format!("git -C {repository_path} checkout --detach {BASE_REF}"),
        )
        .await
    })
    .await?;

    let base_sha = git_output(
        sandbox,
        &format!("git -C {repository_path} rev-parse {BASE_REF}"),
        true,
    )
    .await?;
    assert_full_sha(&base_sha, "target branch revision")?;
    verify_application_root(sandbox, input.directory).await?;
    Ok(PreparedSelfModificationWorkspace {
        base_sha,
        directory: input.directory.to_string(),
        repository: input.repository,
        repository_path: REPOSITORY_PATH.to_string(),
        target_branch: input.target_branch.to_string(),
    })
}

/// Reconstructs trusted workspace metadata after the session checkout preflight.
pub async fn read_prepared_self_modification_workspace(
    sandbox: &dyn CommandSandbox,
    directory: &str,
    repository: GitHubRepository,
    target_branch: &str,
) -> Result<PreparedSelfModificationWorkspace, SelfModificationError> {
    let base_sha = git_output(
        sandbox,
        &format!(
            "git -C {} rev-parse {BASE_REF}",
            shell_quote(REPOSITORY_PATH)
        ),
        true,
    )
    .await?;
    assert_full_sha(&base_sha, "target branch revision")?;
    verify_application_root(sandbox, directory).await?;
    Ok(PreparedSelfModificationWorkspace {
        base_sha,
        directory: directory.to_string(),
        repository,
        repository_path: REPOSITORY_PATH.to_string(),
        target_branch: target_branch.to_string(),
    })
}

/// The application root inside the checkout (`/workspace/repository[/directory]`).
pub fn application_root(repository_path: &str, directory: &str) -> String {
    if directory == "." {
        repository_path.to_string()
    } else {
        format!("{repository_path}/{directory}")
    }
}

pub async fn verify_application_root(
    sandbox: &dyn CommandSandbox,
    directory: &str,
) -> Result<(), SelfModificationError> {
    let root = application_root(REPOSITORY_PATH, directory);
    let result = sandbox
        .run(format!("test -d {}", shell_quote(&format!("{root}/agent"))))
        .await
        .map_err(|error| SelfModificationError::new(error.to_string()))?;
    if result.exit_code != 0 {
        return Err(SelfModificationError::new(format!(
            "Self-modification source directory does not contain agent/: {directory}"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::git::test_support::{FakeSandbox, failed, ok};
    use crate::network_policy::SELF_MODIFICATION_BASELINE_NETWORK_POLICY;
    use adam_definitions::sandbox::SandboxNetworkPolicy;

    fn sandbox(fail_run: fn(&str) -> bool) -> FakeSandbox {
        FakeSandbox::new(move |command| {
            if fail_run(command) {
                return failed();
            }
            if command.contains("rev-parse") {
                return ok(&"a".repeat(40));
            }
            ok("")
        })
    }

    fn input<'a>(
        session: &'a FakeSandbox,
        target_branch: &'a str,
    ) -> PrepareSelfModificationWorkspaceInput<'a> {
        PrepareSelfModificationWorkspaceInput {
            directory: "apps/weather",
            repository: GitHubRepository {
                owner: "vercel".into(),
                repo: "eve".into(),
            },
            sandbox: session,
            target_branch,
            token: "secret-token",
        }
    }

    #[tokio::test]
    async fn fetches_the_configured_target_branch_through_a_temporary_credential_boundary() {
        let session = sandbox(|_| false);
        let workspace = prepare_self_modification_workspace(input(&session, "main"))
            .await
            .unwrap();
        assert_eq!(workspace.base_sha, "a".repeat(40));
        assert_eq!(workspace.directory, "apps/weather");
        let commands = session.joined_commands();
        assert!(commands.contains("refs/heads/main"), "{commands}");
        assert!(!commands.contains("secret-token"), "{commands}");

        let policies = session.policies();
        assert_eq!(policies.len(), 2);
        let SandboxNetworkPolicy::Allow { allow } = &policies[0] else {
            panic!("expected the broker policy first");
        };
        assert!(allow.contains_key("*"));
        assert!(allow.contains_key("github.com"));
        assert!(allow.contains_key("codeload.github.com"));
        assert_eq!(policies[1], SELF_MODIFICATION_BASELINE_NETWORK_POLICY);
    }

    #[tokio::test]
    async fn revokes_credentials_after_a_failed_checkout() {
        let session = sandbox(|command| command.contains(" fetch "));
        let error = prepare_self_modification_workspace(input(&session, "main"))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("Git command failed"), "{error}");
        assert_eq!(
            session.policies().last(),
            Some(&SELF_MODIFICATION_BASELINE_NETWORK_POLICY)
        );
    }

    #[tokio::test]
    async fn attempts_revocation_when_installing_the_broker_policy_fails() {
        let session = sandbox(|_| false).failing_policy_at(1);
        let error = prepare_self_modification_workspace(input(&session, "main"))
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("policy update failed"),
            "{error}"
        );
        assert_eq!(session.policies().len(), 2);
        assert_eq!(
            session.policies().last(),
            Some(&SELF_MODIFICATION_BASELINE_NETWORK_POLICY)
        );
    }

    #[tokio::test]
    async fn reports_credential_revocation_failures() {
        let session = sandbox(|_| false).failing_policy_at(2);
        let error = prepare_self_modification_workspace(input(&session, "main"))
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
    async fn rejects_invalid_branches_before_brokering_credentials() {
        for branch in [
            "main; curl bad",
            ".hidden",
            "heads/.hidden/topic",
            "topic/\u{7f}hidden",
        ] {
            let session = sandbox(|_| false);
            let error = prepare_self_modification_workspace(input(&session, branch))
                .await
                .unwrap_err();
            assert!(
                error.to_string().contains("valid Git ref"),
                "{branch:?}: {error}"
            );
            assert!(session.policies().is_empty());
            assert!(session.commands().is_empty());
        }
    }

    #[tokio::test]
    async fn rejects_an_application_root_without_agent() {
        let session = sandbox(|command| command.starts_with("test -d"));
        let error = prepare_self_modification_workspace(input(&session, "main"))
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("does not contain agent/"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn reads_a_prepared_workspace_back() {
        let session = sandbox(|_| false);
        let workspace = read_prepared_self_modification_workspace(
            &session,
            ".",
            GitHubRepository {
                owner: "acme".into(),
                repo: "agent".into(),
            },
            "main",
        )
        .await
        .unwrap();
        assert_eq!(workspace.repository_path, REPOSITORY_PATH);
        assert_eq!(workspace.base_sha, "a".repeat(40));
        assert!(session.policies().is_empty());
    }
}
