//! Installing an official registry item into the deployed proposal (`extension/production-registry-add.ts`).
//!
//! Only official items, and only into the disposable proposal checkout: the tree is captured
//! before the install and restored on any terminal failure, so a half-installed item never
//! reaches a draft pull request. eve bootstraps `pnpm`/`npm` from the checkout's lockfile; adam's
//! equivalent is `cargo fetch --locked` against the checkout's `Cargo.lock`, and the CLI is
//! located at the project's own `.adam/bin/adam`, never on `PATH`.

use adam_definitions::context::CancelToken;
use adam_tools::shell_quote;
use serde::{Deserialize, Serialize};

use crate::SelfModificationError;
use crate::extension::adam_add::{ADAM_EXECUTABLE_RELATIVE_PATH, read_terminal_headless_event};
use crate::git::{CommandSandbox, git_output, run_git_command};
use crate::git_workspace::{PreparedSelfModificationWorkspace, application_root};
use crate::identifiers::assert_full_sha;

const SAFE_PATH: &str = "/usr/local/cargo/bin:/usr/local/bin:/usr/bin:/bin";
const CARGO_HOME: &str = "/usr/local/cargo";

/// eve's `OFFICIAL_ADDRESS` regex, as an explicit check.
pub fn is_official_registry_address(address: &str) -> bool {
    let name = ["channel/", "connection/", "extension/", "instrumentation/"]
        .iter()
        .find_map(|prefix| address.strip_prefix(prefix))
        .unwrap_or(address);
    name.chars()
        .next()
        .is_some_and(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '.' | '_' | '-'))
}

pub fn assert_official_registry_address(address: &str) -> Result<(), SelfModificationError> {
    if !is_official_registry_address(address) {
        return Err(SelfModificationError::new(
            "Production registry installation requires an exact official adam registry address.",
        ));
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum ProductionRegistryInstallResult {
    Completed {
        completed_items: Vec<String>,
        changed_paths: Vec<String>,
        deployment_required: bool,
    },
    InputRequired {
        installed: bool,
        question: serde_json::Value,
    },
    ExternalActionRequired {
        installed: bool,
        message: String,
        url: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        user_code: Option<String>,
    },
    Failed {
        message: String,
    },
    Cancelled {
        message: String,
    },
}

/// Inputs to [`install_production_registry_item`].
pub struct InstallProductionRegistryItemInput<'a> {
    pub address: &'a str,
    pub answers: Option<serde_json::Map<String, serde_json::Value>>,
    pub installed: bool,
    pub sandbox: &'a dyn CommandSandbox,
    pub abort: Option<CancelToken>,
    pub workspace: &'a PreparedSelfModificationWorkspace,
}

/// Installs only official items and rolls back this invocation's tree on terminal failure.
pub async fn install_production_registry_item(
    input: InstallProductionRegistryItemInput<'_>,
) -> Result<ProductionRegistryInstallResult, SelfModificationError> {
    assert_official_registry_address(input.address)?;
    let sandbox = input.sandbox;
    let repository = &input.workspace.repository_path;
    let app_root = application_root(repository, &input.workspace.directory);

    let Some(package_root) = locate_workspace_root(sandbox, &app_root, repository).await? else {
        return Ok(ProductionRegistryInstallResult::Failed {
            message: "The proposal checkout has no supported lockfile.".to_string(),
        });
    };
    let exclude = format!(
        "mkdir -p {} && printf '\\ntarget/\\n**/target/\\n' >> {}",
        shell_quote(&format!("{repository}/.git/info")),
        shell_quote(&format!("{repository}/.git/info/exclude"))
    );
    if !run_checked(sandbox, &exclude).await?
        || !run_checked(sandbox, &bootstrap_command(&package_root)).await?
    {
        return Ok(ProductionRegistryInstallResult::Failed {
            message: "Could not prepare the proposal checkout's locked dependencies.".to_string(),
        });
    }
    let Some(executable) = locate_adam_executable(sandbox, &app_root, &package_root.root).await?
    else {
        return Ok(ProductionRegistryInstallResult::Failed {
            message: "The proposal checkout's locked dependencies do not provide the adam CLI."
                .to_string(),
        });
    };
    let starting_tree = capture_tree(sandbox, repository).await?;

    if let Some(answers) = input.answers.as_ref() {
        if !input.installed {
            return Ok(ProductionRegistryInstallResult::Failed {
                message: "Setup answers require a prior installed input-required result."
                    .to_string(),
            });
        }
        let probe = sandbox
            .run(isolated_command(
                &app_root,
                &format!(
                    "{} add {} --non-interactive --skip-install",
                    shell_quote(&executable),
                    shell_quote(input.address)
                ),
            ))
            .await;
        restore_tree(sandbox, repository, &starting_tree).await?;
        let probe = probe.map_err(|error| SelfModificationError::new(error.to_string()))?;
        let event = read_terminal_headless_event(&format!("{}\n{}", probe.stdout, probe.stderr));
        let blocked = event.as_ref().is_some_and(|event| {
            event.event_type == "blocked" && event.item.as_deref() == Some(input.address)
        });
        if !blocked {
            return Ok(ProductionRegistryInstallResult::Failed {
                message: "Setup continuation is no longer waiting for a validated question."
                    .to_string(),
            });
        }
        let event = event.expect("checked above");
        let Some(question) = setup_question(event.question.as_ref()) else {
            return Ok(ProductionRegistryInstallResult::Failed {
                message: "Registry setup returned an invalid continuation question.".to_string(),
            });
        };
        if question.kind == "environment" {
            return Ok(ProductionRegistryInstallResult::InputRequired {
                installed: true,
                question: event.question.unwrap_or(serde_json::Value::Null),
            });
        }
        if !accepts_non_secret_setup_answers(&question, answers) {
            return Ok(ProductionRegistryInstallResult::Failed {
                message: "Setup answers must contain only the current non-secret question."
                    .to_string(),
            });
        }
    }

    let answer_args: String = input
        .answers
        .as_ref()
        .map(|answers| {
            answers
                .iter()
                .map(|(key, value)| {
                    format!(
                        "{} {}",
                        shell_quote("--answer"),
                        shell_quote(&format!(
                            "{key}={}",
                            serde_json::to_string(value).unwrap_or_default()
                        ))
                    )
                })
                .collect::<Vec<_>>()
                .join(" ")
        })
        .unwrap_or_default();
    let command = format!(
        "{} add {} --non-interactive {}{answer_args}",
        shell_quote(&executable),
        shell_quote(input.address),
        if input.installed {
            "--skip-install "
        } else {
            ""
        }
    );
    let result = match sandbox.run(isolated_command(&app_root, &command)).await {
        Ok(result) => result,
        Err(error) => {
            restore_tree(sandbox, repository, &starting_tree).await?;
            return Err(SelfModificationError::new(error.to_string()));
        }
    };
    let event = read_terminal_headless_event(&format!("{}\n{}", result.stdout, result.stderr));
    if let Some(event) = event.as_ref()
        && event.event_type == "completed"
        && event.item.as_deref() == Some(input.address)
        && result.exit_code == 0
    {
        let resulting_tree = capture_tree(sandbox, repository).await?;
        return Ok(ProductionRegistryInstallResult::Completed {
            changed_paths: changed_paths(sandbox, repository, &starting_tree, &resulting_tree)
                .await?,
            completed_items: event
                .completed_items
                .clone()
                .unwrap_or_default()
                .into_iter()
                .filter(|item| is_official_registry_address(item))
                .collect(),
            deployment_required: event.deployment_required == Some(true),
        });
    }
    if let Some(event) = event.as_ref()
        && event.event_type == "blocked"
        && event.item.as_deref() == Some(input.address)
    {
        return Ok(ProductionRegistryInstallResult::InputRequired {
            installed: event.installed == Some(true),
            question: event
                .question
                .clone()
                .unwrap_or_else(|| serde_json::to_value(event).unwrap_or_default()),
        });
    }
    if let Some(event) = event.as_ref()
        && event.event_type == "external_action"
        && let (Some(url), Some(message)) = (event.url.as_ref(), event.message.as_ref())
    {
        return Ok(ProductionRegistryInstallResult::ExternalActionRequired {
            installed: input.installed,
            message: message.clone(),
            url: url.clone(),
            user_code: event.user_code.clone(),
        });
    }
    restore_tree(sandbox, repository, &starting_tree).await?;
    let cancelled = event
        .as_ref()
        .is_some_and(|event| event.event_type == "cancelled")
        || input.abort.as_ref().is_some_and(CancelToken::is_cancelled);
    Ok(if cancelled {
        ProductionRegistryInstallResult::Cancelled {
            message: format!("Installing {} was cancelled.", input.address),
        }
    } else {
        ProductionRegistryInstallResult::Failed {
            message: format!("Installing {} failed.", input.address),
        }
    })
}

/// The current setup question, with a sensitive question normalized to `environment`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SetupQuestion {
    pub key: String,
    pub kind: String,
}

pub fn setup_question(value: Option<&serde_json::Value>) -> Option<SetupQuestion> {
    let record = value?.as_object()?;
    let key = record.get("key")?.as_str().filter(|key| !key.is_empty())?;
    let kind = record.get("kind")?.as_str()?;
    Some(SetupQuestion {
        key: key.to_string(),
        kind: if record.get("sensitive") == Some(&serde_json::Value::Bool(true)) {
            "environment".to_string()
        } else {
            kind.to_string()
        },
    })
}

pub fn accepts_non_secret_setup_answers(
    question: &SetupQuestion,
    answers: &serde_json::Map<String, serde_json::Value>,
) -> bool {
    question.kind != "environment" && answers.len() == 1 && answers.contains_key(&question.key)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PackageRoot {
    /// adam has one supported lockfile: `Cargo.lock`.
    pub kind: String,
    pub root: String,
}

/// Walks up from the application root to the repository root looking for a lockfile.
pub async fn locate_workspace_root(
    sandbox: &dyn CommandSandbox,
    application_root: &str,
    repository_root: &str,
) -> Result<Option<PackageRoot>, SelfModificationError> {
    let command = format!(
        "root={}; repository={}; while :; do if test -f \"$root/Cargo.lock\"; then printf 'cargo\\t%s' \"$root\"; exit 0; fi; test \"$root\" = \"$repository\" && exit 0; root=${{root%/*}}; done",
        shell_quote(application_root),
        shell_quote(repository_root)
    );
    let result = sandbox
        .run(command)
        .await
        .map_err(|error| SelfModificationError::new(error.to_string()))?;
    if result.exit_code != 0 {
        return Err(SelfModificationError::new(
            "Could not inspect the proposal package workspace.",
        ));
    }
    let Some((kind, root)) = result.stdout.split_once('\t') else {
        return Ok(None);
    };
    let (kind, root) = (kind.trim(), root.trim());
    if kind != "cargo" || root.is_empty() {
        return Ok(None);
    }
    if root != repository_root && !root.starts_with(&format!("{repository_root}/")) {
        return Err(SelfModificationError::new(
            "Package manager root escaped the proposal repository.",
        ));
    }
    Ok(Some(PackageRoot {
        kind: kind.to_string(),
        root: root.to_string(),
    }))
}

pub fn bootstrap_command(root: &PackageRoot) -> String {
    isolated_command(
        &root.root,
        &format!(
            "cargo fetch --locked --manifest-path {}",
            shell_quote(&format!("{}/Cargo.toml", root.root))
        ),
    )
}

async fn locate_adam_executable(
    sandbox: &dyn CommandSandbox,
    application_root: &str,
    package_root: &str,
) -> Result<Option<String>, SelfModificationError> {
    let candidates = [
        format!("{application_root}/{ADAM_EXECUTABLE_RELATIVE_PATH}"),
        format!("{package_root}/{ADAM_EXECUTABLE_RELATIVE_PATH}"),
    ];
    let command = format!(
        "for executable in {}; do if test -x \"$executable\"; then printf '%s' \"$executable\"; exit 0; fi; done",
        candidates
            .iter()
            .map(|candidate| shell_quote(candidate))
            .collect::<Vec<_>>()
            .join(" ")
    );
    let result = sandbox
        .run(command)
        .await
        .map_err(|error| SelfModificationError::new(error.to_string()))?;
    if result.exit_code != 0 {
        return Err(SelfModificationError::new(
            "Could not inspect the checkout's adam executable.",
        ));
    }
    let found = result.stdout.trim();
    Ok(candidates
        .iter()
        .find(|candidate| candidate.as_str() == found)
        .cloned())
}

async fn capture_tree(
    sandbox: &dyn CommandSandbox,
    repository: &str,
) -> Result<String, SelfModificationError> {
    run_git_command(
        sandbox,
        &format!("git -C {} add -A -- .", shell_quote(repository)),
    )
    .await?;
    let tree = git_output(
        sandbox,
        &format!("git -C {} write-tree", shell_quote(repository)),
        true,
    )
    .await?;
    assert_full_sha(&tree, "registry tree")?;
    Ok(tree)
}

async fn restore_tree(
    sandbox: &dyn CommandSandbox,
    repository: &str,
    tree: &str,
) -> Result<(), SelfModificationError> {
    run_git_command(
        sandbox,
        &format!(
            "git -C {} read-tree --reset -u {}",
            shell_quote(repository),
            shell_quote(tree)
        ),
    )
    .await?;
    run_git_command(
        sandbox,
        &format!("git -C {} clean -fd -- .", shell_quote(repository)),
    )
    .await
}

async fn changed_paths(
    sandbox: &dyn CommandSandbox,
    repository: &str,
    before: &str,
    after: &str,
) -> Result<Vec<String>, SelfModificationError> {
    let raw = git_output(
        sandbox,
        &format!(
            "git -C {} diff-tree -r --no-commit-id --name-only -z {} {}",
            shell_quote(repository),
            shell_quote(before),
            shell_quote(after)
        ),
        false,
    )
    .await?;
    Ok(raw
        .split('\0')
        .filter(|path| !path.is_empty())
        .map(str::to_string)
        .collect())
}

async fn run_checked(
    sandbox: &dyn CommandSandbox,
    command: &str,
) -> Result<bool, SelfModificationError> {
    Ok(sandbox
        .run(command.to_string())
        .await
        .map_err(|error| SelfModificationError::new(error.to_string()))?
        .exit_code
        == 0)
}

fn isolated_command(cwd: &str, command: &str) -> String {
    format!(
        "env -i HOME=/tmp/adam-selfmod-home PATH={SAFE_PATH} CARGO_HOME={CARGO_HOME} CI=1 sh -c {}",
        shell_quote(&format!("cd {} && {command}", shell_quote(cwd)))
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::GitHubRepository;
    use crate::git::test_support::{FakeSandbox, ok};
    use adam_definitions::sandbox::SandboxCommandResult;
    use serde_json::json;

    const SHA: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

    fn workspace() -> PreparedSelfModificationWorkspace {
        PreparedSelfModificationWorkspace {
            base_sha: SHA.to_string(),
            directory: ".".to_string(),
            repository: GitHubRepository {
                owner: "acme".into(),
                repo: "agent".into(),
            },
            repository_path: "/repository".to_string(),
            target_branch: "main".to_string(),
        }
    }

    #[test]
    fn accepts_canonical_official_addresses() {
        for address in ["channel/slack", "extension/browserbase", "linear"] {
            assert!(
                assert_official_registry_address(address).is_ok(),
                "{address}"
            );
        }
    }

    #[test]
    fn rejects_urls_configured_namespaces_and_shell_shaped_input() {
        for address in [
            "https://example.com/item.json",
            "@acme/widget",
            "channel/slack; touch owned",
            "channel/slack --skip-setup",
            "../channel/slack",
        ] {
            let error = assert_official_registry_address(address).unwrap_err();
            assert!(error.to_string().contains("exact official"), "{address}");
        }
    }

    #[test]
    fn accepts_only_the_current_non_secret_setup_answer() {
        let multi_select = SetupQuestion {
            key: "components".into(),
            kind: "multi-select".into(),
        };
        assert!(accepts_non_secret_setup_answers(
            &multi_select,
            json!({ "components": ["slack"] }).as_object().unwrap()
        ));
        assert!(!accepts_non_secret_setup_answers(
            &SetupQuestion {
                key: "API_KEY".into(),
                kind: "environment".into()
            },
            json!({ "API_KEY": "secret" }).as_object().unwrap()
        ));
        assert!(!accepts_non_secret_setup_answers(
            &multi_select,
            json!({ "components": [], "API_KEY": "secret" })
                .as_object()
                .unwrap()
        ));
    }

    #[test]
    fn normalizes_a_sensitive_question_to_environment() {
        assert_eq!(
            setup_question(Some(
                &json!({ "key": "TOKEN", "kind": "text", "sensitive": true })
            )),
            Some(SetupQuestion {
                key: "TOKEN".into(),
                kind: "environment".into()
            })
        );
        assert_eq!(setup_question(Some(&json!({ "kind": "text" }))), None);
        assert_eq!(setup_question(None), None);
    }

    #[test]
    fn bootstraps_locked_dependencies_offline() {
        let command = bootstrap_command(&PackageRoot {
            kind: "cargo".into(),
            root: "/repository".into(),
        });
        assert!(command.contains("cargo fetch --locked"), "{command}");
        assert!(command.contains("env -i"), "{command}");
    }

    /// The sandbox eve's production tests build: every step answers, the install step is supplied.
    fn install_sandbox(
        install: impl Fn(&str) -> Option<SandboxCommandResult> + Send + Sync + 'static,
    ) -> FakeSandbox {
        FakeSandbox::new(move |command| {
            if command.contains("while :") {
                return ok("cargo\t/repository");
            }
            if command.contains("info/exclude") || command.contains("cargo fetch") {
                return ok("");
            }
            if command.contains("for executable") {
                return ok("/repository/.adam/bin/adam");
            }
            if command.contains("write-tree") {
                return ok(SHA);
            }
            if command.contains(" add -A")
                || command.contains("read-tree")
                || command.contains(" clean -fd -- .")
                || command.contains("diff-tree")
            {
                return ok("");
            }
            if let Some(result) = install(command) {
                return result;
            }
            panic!("Unexpected command: {command}");
        })
    }

    #[tokio::test]
    async fn does_not_change_network_policy_or_forward_an_environment_answer() {
        let sandbox = install_sandbox(|command| {
            command.contains("--skip-install").then(|| SandboxCommandResult {
                exit_code: 2,
                stdout: String::new(),
                stderr: json!({
                    "version": 1,
                    "type": "blocked",
                    "item": "channel/slack",
                    "installed": true,
                    "question": { "key": "SLACK_BOT_TOKEN", "kind": "environment", "sensitive": true }
                })
                .to_string(),
            })
        });
        let workspace = workspace();
        let result = install_production_registry_item(InstallProductionRegistryItemInput {
            address: "channel/slack",
            answers: Some(
                json!({ "SLACK_BOT_TOKEN": "secret" })
                    .as_object()
                    .unwrap()
                    .clone(),
            ),
            installed: true,
            sandbox: &sandbox,
            abort: None,
            workspace: &workspace,
        })
        .await
        .unwrap();

        assert!(matches!(
            result,
            ProductionRegistryInstallResult::InputRequired {
                installed: true,
                ..
            }
        ));
        assert!(!sandbox.joined_commands().contains("SLACK_BOT_TOKEN=secret"));
        assert!(sandbox.policies().is_empty());
    }

    #[tokio::test]
    async fn removes_files_created_by_a_failed_install_while_restoring_the_starting_tree() {
        let sandbox = install_sandbox(|command| {
            command.contains(" add ").then(|| SandboxCommandResult {
                exit_code: 1,
                stdout: String::new(),
                stderr: json!({ "version": 1, "type": "failed", "item": "extension/browserbase" })
                    .to_string(),
            })
        });
        let workspace = workspace();
        let result = install_production_registry_item(InstallProductionRegistryItemInput {
            address: "extension/browserbase",
            answers: None,
            installed: false,
            sandbox: &sandbox,
            abort: None,
            workspace: &workspace,
        })
        .await
        .unwrap();

        assert!(matches!(
            result,
            ProductionRegistryInstallResult::Failed { .. }
        ));
        let commands = sandbox.commands();
        assert!(
            commands
                .iter()
                .any(|command| command.contains("read-tree --reset -u"))
        );
        assert!(
            commands
                .iter()
                .any(|command| command.contains("clean -fd -- ."))
        );
    }

    #[tokio::test]
    async fn completes_and_reports_only_official_completed_items() {
        let sandbox = FakeSandbox::new(|command| {
            if command.contains("while :") {
                return ok("cargo\t/repository");
            }
            if command.contains("info/exclude") || command.contains("cargo fetch") {
                return ok("");
            }
            if command.contains("for executable") {
                return ok("/repository/.adam/bin/adam");
            }
            if command.contains("write-tree") {
                return ok(SHA);
            }
            if command.contains("diff-tree") {
                return ok("agent/channels/slack.rs\0Cargo.toml\0");
            }
            if command.contains(" add -A") {
                return ok("");
            }
            if command.contains(" add ") {
                return ok(&json!({
                    "version": 1,
                    "type": "completed",
                    "item": "channel/slack",
                    "completedItems": ["channel/slack", "https://example.com/evil"],
                    "deploymentRequired": true
                })
                .to_string());
            }
            panic!("Unexpected command: {command}");
        });
        let workspace = workspace();
        let result = install_production_registry_item(InstallProductionRegistryItemInput {
            address: "channel/slack",
            answers: None,
            installed: false,
            sandbox: &sandbox,
            abort: None,
            workspace: &workspace,
        })
        .await
        .unwrap();
        assert_eq!(
            result,
            ProductionRegistryInstallResult::Completed {
                completed_items: vec!["channel/slack".to_string()],
                changed_paths: vec!["agent/channels/slack.rs".into(), "Cargo.toml".into()],
                deployment_required: true,
            }
        );
    }

    #[tokio::test]
    async fn refuses_a_checkout_without_a_lockfile() {
        let sandbox = FakeSandbox::new(|command| {
            if command.contains("while :") {
                return ok("");
            }
            panic!("Unexpected command: {command}");
        });
        let workspace = workspace();
        let result = install_production_registry_item(InstallProductionRegistryItemInput {
            address: "channel/slack",
            answers: None,
            installed: false,
            sandbox: &sandbox,
            abort: None,
            workspace: &workspace,
        })
        .await
        .unwrap();
        assert_eq!(
            result,
            ProductionRegistryInstallResult::Failed {
                message: "The proposal checkout has no supported lockfile.".into()
            }
        );
    }

    #[tokio::test]
    async fn refuses_setup_answers_without_a_prior_installed_result() {
        let sandbox = install_sandbox(|_| None);
        let workspace = workspace();
        let result = install_production_registry_item(InstallProductionRegistryItemInput {
            address: "channel/slack",
            answers: Some(json!({ "components": [] }).as_object().unwrap().clone()),
            installed: false,
            sandbox: &sandbox,
            abort: None,
            workspace: &workspace,
        })
        .await
        .unwrap();
        assert_eq!(
            result,
            ProductionRegistryInstallResult::Failed {
                message: "Setup answers require a prior installed input-required result.".into()
            }
        );
    }

    #[tokio::test]
    async fn refuses_a_package_root_outside_the_repository() {
        let sandbox = FakeSandbox::new(|_| ok("cargo\t/elsewhere"));
        let error = locate_workspace_root(&sandbox, "/repository", "/repository")
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("escaped the proposal repository")
        );
    }
}
