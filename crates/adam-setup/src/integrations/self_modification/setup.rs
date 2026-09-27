//! Self-modification integration setup (eve `setup/integrations/self-modification/setup.ts`,
//! plus the pure helpers of `self-modification/setup.ts` it depends on directly:
//! `connectorName`, `parseGitHubRemote`, `classifySelfModificationConfig`,
//! `renderSelfModificationConfig`).
//!
//! Two eve integrations share this file: `SELF_MODIFICATION_SETUP` (local editing only) and
//! `SELF_MODIFICATION_PRODUCTION_SETUP` (also offers deployed draft pull requests).
//!
//! eve's "deployed" mode issues GitHub credentials through a Vercel Connect connector
//! (`findOrCreateConnector`/`attachConnector`, implemented against `vercel connect` in
//! `self-modification/setup.ts`). Per the brief, Vercel Connect is replaced end to end by the
//! `adam-oauth` broker; this module reaches that replacement through
//! [`crate::connection_connector::setup_connection_connector`] instead of reimplementing a
//! connector directory.
//!
//! [`SelfModificationSetupOperations`] keeps eve's own injection seam; this module's default
//! implementation reimplements only the minimal, self-contained parts (git remote/branch
//! introspection via `git`, channel-name detection by scanning `agent/channels/*.rs`, and the
//! generated extension file) rather than eve's fuller `discoverAgent`-based channel discovery.
//! eve's "legacy scaffold" migration (`detectLegacySelfModificationScaffold`/
//! `removeLegacySelfModificationScaffold`) does have an adam counterpart —
//! `adam_self_modification::migration` detects and removes the retired
//! `agent/subagents/self-modification/*` scaffold — so the default operations call straight
//! through to it (`adam-setup` depends on `adam-self-modification`; that edge is acyclic and
//! permitted by `cargo xtask check-deps`'s `SELF_MODIFICATION_ALLOWED`/`SETUP_FORBIDDEN` lists).
//!
//! [`prepare_self_modification_setup`] calls `context.resolve_deploy_target("self-modification")`
//! before collecting the repository/branch answers, mirroring eve's `resolveVercelProject` call
//! (`self-modification/setup.test.ts`'s "resolves a Vercel project before configuring deployed
//! self-modification"). The resolution itself has no consumer here — unlike eve's connector,
//! which is scoped to the resolved Vercel project, adam's broker-backed connector has no project
//! scope to pass along (see above) — but the call still surfaces a missing deploy target as an
//! error before the prompts run, as it does for every other integration that calls this seam
//! (`file_memory`, `slack`).
//!
//! Ported from `setup/integrations/self-modification/setup.test.ts`: "keeps the default setup
//! local without mutation", "offers deployed and local modes before collecting deployed
//! settings", "prepares deployed configuration before applying connector effects", "resolves a
//! Vercel project before configuring deployed self-modification" (adam: deploy target), and
//! "registers the production setup separately from local setup" (already covered by
//! `registers_both_variants_with_the_expected_kind_and_label`). Adapted, no adam equivalent
//! (eve's Vercel CLI-state taxonomy — `logged-out`/`cli-missing`/`unavailable` — has no adam
//! counterpart; adam's single `Unavailable` reason never distinguishes a missing CLI): "describes
//! unavailable Vercel setup without suggesting portable credentials".
//!
//! Also ports the two integration-level cases of `self-modification/migration.integration.test.ts`
//! that drive this module's `prepare`/`apply` pair rather than `migration.ts` directly: "defaults
//! to removing a legacy scaffold without reporting customizations" and "keeps a declined legacy
//! scaffold while continuing setup" (`defaults_to_removing_a_legacy_scaffold_without_reporting_customizations`,
//! `keeps_a_declined_legacy_scaffold_while_continuing_setup` below).

use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use sha2::{Digest, Sha256};

use crate::SetupResult;
use crate::ask::{Question, ask_as};
use crate::connection_connector::{
    ConnectPrincipalType, ConnectionConnectorDeps, SetupConnectionConnectorOptions,
    setup_connection_connector,
};
use crate::integrations::shared::environment::{
    IntegrationSetupEnvironment, describe_integration_setup_environment,
};
use crate::integrations::shared::scaffold::{
    DefaultIntegrationScaffoldDeps, InstallScaffoldDependenciesInput, IntegrationScaffoldDeps,
    install_scaffold_dependencies,
};
use crate::integrations::types::{
    SetupApplyContext, SetupIntegration, SetupPrepareContext, define_setup_integration,
};
use crate::prompter::NoteTone;
use crate::registry_setup::protocol::{RegistrySetupCompletion, RegistrySetupFact};

/// Relative path of the generated self-modification extension (eve
/// `SELF_MODIFICATION_CONFIG_PATH`, renamed to adam's extension slot convention).
pub const SELF_MODIFICATION_CONFIG_PATH: &str = "agent/extensions/self-modification/extension.rs";

const GENERATED_MARKER_PREFIX: &str = "// adam-self-modification: generated-v1 digest:";
const DEFAULT_EXTENSION: &str = "// adam-self-modification: local-only\n\
adam::export!(adam_self_modification::extension::self_modification(Default::default()));\n";

/// eve `SelfModificationSetupValues`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelfModificationSetupValues {
    pub branch: String,
    pub channel_names: Vec<String>,
    pub connector: String,
    pub directory: String,
    pub repository: String,
}

/// eve `DetectedGitRepository`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DetectedGitRepository {
    pub branch: Option<String>,
    pub directory: Option<String>,
    pub owner: Option<String>,
    pub repo: Option<String>,
    pub remote_kind: GitRemoteKind,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum GitRemoteKind {
    #[default]
    Missing,
    GitHub,
    Other,
}

/// eve `classifySelfModificationConfig`'s return type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SelfModificationConfigClass {
    Missing,
    Local,
    Generated,
    Authored,
}

/// eve `connectorName`.
pub fn connector_name(owner: &str, repo: &str) -> String {
    format!("selfmod-{owner}-{repo}")
        .to_lowercase()
        .chars()
        .map(|ch| {
            if ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '-' {
                ch
            } else {
                '-'
            }
        })
        .collect()
}

/// eve `parseGitHubRemote`.
pub fn parse_github_remote(remote: &str) -> Option<(String, String)> {
    let trimmed = remote.trim();
    let rest = trimmed
        .strip_prefix("https://github.com/")
        .or_else(|| trimmed.strip_prefix("http://github.com/"))
        .or_else(|| trimmed.strip_prefix("git@github.com:"))
        .or_else(|| trimmed.strip_prefix("ssh://git@github.com/"))?;
    let rest = rest.strip_suffix(".git").unwrap_or(rest);
    let (owner, repo) = rest.split_once('/')?;
    if owner.is_empty() || repo.is_empty() || repo.contains('/') {
        return None;
    }
    Some((owner.to_string(), repo.to_string()))
}

fn digest_hex(body: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(body.as_bytes());
    hasher
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// eve `renderSelfModificationConfig`.
pub fn render_self_modification_config(values: Option<&SelfModificationSetupValues>) -> String {
    let Some(values) = values else {
        return DEFAULT_EXTENSION.to_string();
    };
    let mut channel_names: Vec<&str> = values
        .channel_names
        .iter()
        .map(String::as_str)
        .filter(|name| *name != "eve")
        .collect();
    channel_names.sort_unstable();
    channel_names.dedup();
    let body = format!(
        "adam::export!(adam_self_modification::extension::self_modification(\n    \
         adam_self_modification::extension::SelfModificationConfig {{\n        \
         repository: \"{repository}\".to_string(),\n        \
         directory: \"{directory}\".to_string(),\n        \
         branch: \"{branch}\".to_string(),\n        \
         connector: \"{connector}\".to_string(),\n        \
         trusted_channels: vec![{channels}],\n    \
         }},\n\
         ));\n",
        repository = values.repository,
        directory = values.directory,
        branch = values.branch,
        connector = values.connector,
        channels = channel_names
            .iter()
            .map(|name| format!("\"{name}\".to_string()"))
            .collect::<Vec<_>>()
            .join(", "),
    );
    format!("{GENERATED_MARKER_PREFIX}{}\n{body}", digest_hex(&body))
}

/// eve `classifySelfModificationConfig`.
pub fn classify_self_modification_config(source: Option<&str>) -> SelfModificationConfigClass {
    let Some(source) = source else {
        return SelfModificationConfigClass::Missing;
    };
    if source == render_self_modification_config(None) {
        return SelfModificationConfigClass::Local;
    }
    let Some(rest) = source.strip_prefix(GENERATED_MARKER_PREFIX) else {
        return SelfModificationConfigClass::Authored;
    };
    let Some((digest, body)) = rest.split_once('\n') else {
        return SelfModificationConfigClass::Authored;
    };
    if digest_hex(body) == digest {
        SelfModificationConfigClass::Generated
    } else {
        SelfModificationConfigClass::Authored
    }
}

/// eve `repositoryPartError`.
pub fn repository_part_error(value: &str) -> Option<String> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Some("A value is required.".to_string());
    }
    if trimmed.contains('/') || trimmed.contains(char::is_whitespace) {
        return Some("Use only the repository owner or name, without slashes.".to_string());
    }
    None
}

/// eve `gitRefError`.
pub fn git_ref_error(value: &str) -> Option<String> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Some("A branch is required.".to_string());
    }
    if trimmed.starts_with('/') || trimmed.ends_with('/') || trimmed.contains("..") {
        return Some("Enter a valid git branch name.".to_string());
    }
    None
}

/// eve `directoryError`.
pub fn directory_error(value: &str) -> Option<String> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Some("A directory is required.".to_string());
    }
    if trimmed.starts_with('/') {
        return Some("Use a path relative to the repository root.".to_string());
    }
    None
}

/// A legacy scaffold [`SelfModificationSetupOperations::detect_legacy_scaffold`] would remove
/// (eve `LegacySelfModificationScaffold`).
pub type LegacySelfModificationScaffold =
    adam_self_modification::migration::LegacySelfModificationScaffold;

/// Effects the setup flow depends on (eve `SelfModificationSetupOperations`, expanded with the
/// legacy-scaffold hooks eve keeps as free functions).
#[async_trait]
pub trait SelfModificationSetupOperations: Send + Sync {
    async fn detect_channel_names(&self) -> Vec<String>;
    async fn detect_git_repository(&self) -> DetectedGitRepository;
    async fn read_config(&self) -> Option<String>;
    async fn write_config(&self, source: &str) -> SetupResult<()>;
    async fn detect_legacy_scaffold(&self) -> Option<LegacySelfModificationScaffold>;
    async fn remove_legacy_scaffold(
        &self,
        scaffold: &LegacySelfModificationScaffold,
    ) -> SetupResult<()>;
}

/// The default effects: real git/filesystem introspection, no legacy scaffold ever found.
pub struct DefaultSelfModificationSetupOperations {
    pub app_root: PathBuf,
}

fn git_output(app_root: &Path, args: &[&str]) -> Option<String> {
    let output = std::process::Command::new("git")
        .args(args)
        .current_dir(app_root)
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8(output.stdout).ok()?;
    let trimmed = text.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_string())
}

#[async_trait]
impl SelfModificationSetupOperations for DefaultSelfModificationSetupOperations {
    async fn detect_channel_names(&self) -> Vec<String> {
        let channels_dir = self.app_root.join("agent/channels");
        let Ok(entries) = std::fs::read_dir(&channels_dir) else {
            return Vec::new();
        };
        let mut names: Vec<String> = entries
            .filter_map(|entry| entry.ok())
            .filter_map(|entry| {
                let path = entry.path();
                (path.extension().and_then(|ext| ext.to_str()) == Some("rs"))
                    .then(|| path.file_stem()?.to_str().map(str::to_string))
                    .flatten()
            })
            .collect();
        names.sort();
        names
    }

    async fn detect_git_repository(&self) -> DetectedGitRepository {
        let remote = git_output(&self.app_root, &["config", "--get", "remote.origin.url"]);
        let repository = remote.as_deref().and_then(parse_github_remote);
        let remote_head = git_output(
            &self.app_root,
            &[
                "symbolic-ref",
                "--quiet",
                "--short",
                "refs/remotes/origin/HEAD",
            ],
        );
        let branch = remote_head.map(|head| {
            head.strip_prefix("origin/")
                .map(str::to_string)
                .unwrap_or(head)
        });
        let repository_root = git_output(&self.app_root, &["rev-parse", "--show-toplevel"]);
        let directory = repository_root.and_then(|root| {
            self.app_root
                .strip_prefix(PathBuf::from(root))
                .ok()
                .map(|relative| {
                    let text = relative.display().to_string();
                    if text.is_empty() {
                        ".".to_string()
                    } else {
                        text
                    }
                })
        });
        DetectedGitRepository {
            owner: repository.as_ref().map(|(owner, _)| owner.clone()),
            repo: repository.as_ref().map(|(_, repo)| repo.clone()),
            branch,
            directory,
            remote_kind: if remote.is_none() {
                GitRemoteKind::Missing
            } else if repository.is_some() {
                GitRemoteKind::GitHub
            } else {
                GitRemoteKind::Other
            },
        }
    }

    async fn read_config(&self) -> Option<String> {
        std::fs::read_to_string(self.app_root.join(SELF_MODIFICATION_CONFIG_PATH)).ok()
    }

    async fn write_config(&self, source: &str) -> SetupResult<()> {
        let path = self.app_root.join(SELF_MODIFICATION_CONFIG_PATH);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|error| {
                crate::error::SetupError::io(format!("creating {}", parent.display()), error)
            })?;
        }
        std::fs::write(&path, source).map_err(|error| {
            crate::error::SetupError::io(format!("writing {}", path.display()), error)
        })
    }

    async fn detect_legacy_scaffold(&self) -> Option<LegacySelfModificationScaffold> {
        adam_self_modification::migration::detect_legacy_self_modification_scaffold(&self.app_root)
            .await
            .ok()
            .flatten()
    }

    async fn remove_legacy_scaffold(
        &self,
        scaffold: &LegacySelfModificationScaffold,
    ) -> SetupResult<()> {
        adam_self_modification::migration::remove_legacy_self_modification_scaffold(
            &self.app_root,
            scaffold,
        )
        .await
        .map_err(|error| {
            crate::error::SetupError::io("removing the legacy self-modification scaffold", error)
        })
    }
}

/// What either self-modification integration decided (eve `SelfModificationSetupPlan`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelfModificationSetupPlan {
    pub kind: SelfModificationSetupPlanKind,
    /// A legacy scaffold approved for removal (eve's `withLegacyScaffold`); applied before `kind`.
    pub legacy_scaffold: Option<LegacySelfModificationScaffold>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SelfModificationSetupPlanKind {
    Authored,
    Local,
    Deployed {
        connector_name: String,
        values: SelfModificationSetupValues,
    },
}

/// Detects a legacy scaffold and, if found, asks whether to remove it (eve
/// `prepareLegacyCleanup`). Declining leaves the scaffold in place and returns `None`.
async fn prepare_legacy_cleanup(
    operations: &dyn SelfModificationSetupOperations,
    context: &SetupPrepareContext,
) -> SetupResult<Option<LegacySelfModificationScaffold>> {
    let Some(scaffold) = operations.detect_legacy_scaffold().await else {
        return Ok(None);
    };
    let approved = ask_as::<bool>(
        &*context.asker,
        &Question::confirm(
            "self-modification-cleanup",
            format!(
                "A legacy self-modification scaffold was found at {}. This scaffold format is no longer supported. Do you want to remove it?",
                adam_self_modification::migration::LEGACY_SELF_MODIFICATION_ROOT,
            ),
        )
        .recommended(serde_json::json!(true)),
    )
    .await?;
    Ok(approved.then_some(scaffold))
}

/// eve `prepareLocalSelfModificationSetup`.
pub async fn prepare_local_self_modification_setup(
    context: &SetupPrepareContext,
    operations: &dyn SelfModificationSetupOperations,
) -> SetupResult<SelfModificationSetupPlan> {
    let legacy_scaffold = prepare_legacy_cleanup(operations, context).await?;
    let existing = operations.read_config().await;
    if matches!(
        classify_self_modification_config(existing.as_deref()),
        SelfModificationConfigClass::Authored
    ) {
        context.presenter.note(
            &format!(
                "The existing {SELF_MODIFICATION_CONFIG_PATH} contains authored configuration and was not overwritten."
            ),
            Some("Manual update required"),
            NoteTone::Warning,
        );
        return Ok(SelfModificationSetupPlan {
            kind: SelfModificationSetupPlanKind::Authored,
            legacy_scaffold,
        });
    }
    Ok(SelfModificationSetupPlan {
        kind: SelfModificationSetupPlanKind::Local,
        legacy_scaffold,
    })
}

/// eve `prepareSelfModificationSetup`.
pub async fn prepare_self_modification_setup(
    context: &SetupPrepareContext,
    operations: &dyn SelfModificationSetupOperations,
) -> SetupResult<SelfModificationSetupPlan> {
    let legacy_scaffold = prepare_legacy_cleanup(operations, context).await?;
    let existing = operations.read_config().await;
    if matches!(
        classify_self_modification_config(existing.as_deref()),
        SelfModificationConfigClass::Authored
    ) {
        context.presenter.note(
            &format!(
                "The existing {SELF_MODIFICATION_CONFIG_PATH} contains authored configuration and was not overwritten."
            ),
            Some("Manual update required"),
            NoteTone::Warning,
        );
        return Ok(SelfModificationSetupPlan {
            kind: SelfModificationSetupPlanKind::Authored,
            legacy_scaffold,
        });
    }

    let mode = ask_as::<String>(
        &*context.asker,
        &Question::select(
            "self-modification-mode",
            "How should self-modification be enabled?",
            vec![
                crate::ask::SelectOption::new("deployed", "Enable for deployed", "deployed"),
                crate::ask::SelectOption::new("local", "Keep local", "local"),
            ],
        )
        .recommended(serde_json::json!("local")),
    )
    .await?;
    if mode == "local" {
        return Ok(SelfModificationSetupPlan {
            kind: SelfModificationSetupPlanKind::Local,
            legacy_scaffold,
        });
    }

    let _ = (context.resolve_deploy_target)("self-modification".to_string()).await?;
    let detected = operations.detect_git_repository().await;
    let owner = ask_as::<String>(
        &*context.asker,
        &Question::text(
            "self-modification-repository-owner",
            "GitHub repository owner",
        )
        .detected(detected.owner.clone().map(|value| serde_json::json!(value))),
    )
    .await?;
    let repo = ask_as::<String>(
        &*context.asker,
        &Question::text(
            "self-modification-repository-name",
            "GitHub repository name",
        )
        .detected(detected.repo.clone().map(|value| serde_json::json!(value))),
    )
    .await?;
    let directory = ask_as::<String>(
        &*context.asker,
        &Question::text(
            "self-modification-repository-directory",
            "Application directory relative to the repository root",
        )
        .detected(Some(serde_json::json!(
            detected
                .directory
                .clone()
                .unwrap_or_else(|| ".".to_string())
        ))),
    )
    .await?;
    let branch = ask_as::<String>(
        &*context.asker,
        &Question::text("self-modification-target-branch", "Target branch").detected(Some(
            serde_json::json!(
                detected
                    .branch
                    .clone()
                    .unwrap_or_else(|| "main".to_string())
            ),
        )),
    )
    .await?;

    let channel_names = operations.detect_channel_names().await;
    let name = connector_name(&owner, &repo);
    let values = SelfModificationSetupValues {
        branch,
        channel_names,
        connector: format!("github/{name}"),
        directory,
        repository: format!("github.com/{owner}/{repo}"),
    };
    context.presenter.note(
        &render_self_modification_config(Some(&values)),
        Some(&format!("Generated {SELF_MODIFICATION_CONFIG_PATH}")),
        NoteTone::Success,
    );
    let confirmed = ask_as::<bool>(
        &*context.asker,
        &Question::confirm(
            "self-modification-confirm",
            "Authorize this GitHub credential and write this configuration?",
        )
        .recommended(serde_json::json!(false)),
    )
    .await?;
    Ok(SelfModificationSetupPlan {
        kind: if confirmed {
            SelfModificationSetupPlanKind::Deployed {
                connector_name: name,
                values,
            }
        } else {
            SelfModificationSetupPlanKind::Local
        },
        legacy_scaffold,
    })
}

/// Effects [`apply_self_modification_setup`] depends on beyond
/// [`SelfModificationSetupOperations`] and [`ConnectionConnectorDeps`] (eve
/// `SelfModificationApplyDependencies`, minus `ensurePackageDependencies`: adam has no
/// `package.json` to patch — the generated extension's `use`s are ordinary crate code the author
/// wires with `cargo add adam-self-modification` once, not a dependency this setup manages).
pub struct SelfModificationApplyDeps {
    pub scaffold: Arc<dyn IntegrationScaffoldDeps>,
}

impl Default for SelfModificationApplyDeps {
    fn default() -> Self {
        Self {
            scaffold: Arc::new(DefaultIntegrationScaffoldDeps),
        }
    }
}

/// eve `applySelfModificationSetup`.
pub async fn apply_self_modification_setup(
    plan: SelfModificationSetupPlan,
    context: &SetupApplyContext,
    operations: &dyn SelfModificationSetupOperations,
    connector_deps: &dyn ConnectionConnectorDeps,
    apply_deps: &SelfModificationApplyDeps,
) -> SetupResult<RegistrySetupCompletion> {
    if let Some(scaffold) = &plan.legacy_scaffold {
        operations.remove_legacy_scaffold(scaffold).await?;
        context
            .presenter
            .log()
            .success("Removed the retired self-modification scaffold.");
    }
    match plan.kind {
        SelfModificationSetupPlanKind::Authored => Ok(RegistrySetupCompletion {
            facts: vec![RegistrySetupFact {
                label: "Self-modification".to_string(),
                value: "manual configuration update required".to_string(),
                kind: None,
            }],
            deployment_required: false,
        }),
        SelfModificationSetupPlanKind::Local => Ok(RegistrySetupCompletion::default()),
        SelfModificationSetupPlanKind::Deployed {
            connector_name,
            values,
        } => {
            let options = SetupConnectionConnectorOptions {
                presenter: Arc::clone(&context.presenter),
                project_root: context.project_root.clone(),
                slug: connector_name,
                service: "GitHub".to_string(),
                principal_type: ConnectPrincipalType::App,
                signal: context.signal.clone(),
            };
            setup_connection_connector(&options, connector_deps).await?;
            install_scaffold_dependencies(InstallScaffoldDependenciesInput {
                changed: true,
                log: context.presenter.log(),
                project_path: &context.app_root,
                signal: context.signal.clone(),
                skip: false,
                deps: Arc::clone(&apply_deps.scaffold),
            })
            .await;
            operations
                .write_config(&render_self_modification_config(Some(&values)))
                .await?;
            context
                .presenter
                .log()
                .success(&format!("Updated {SELF_MODIFICATION_CONFIG_PATH}."));
            context.presenter.next_steps(&[
                "Install the managed GitHub App for the configured repository, then deploy or redeploy.".to_string(),
                "After deployment, try self-modification from the configured channel.".to_string(),
            ]);
            Ok(RegistrySetupCompletion {
                deployment_required: true,
                facts: vec![
                    RegistrySetupFact {
                        label: "Repository".to_string(),
                        value: values.repository,
                        kind: None,
                    },
                    RegistrySetupFact {
                        label: "Application directory".to_string(),
                        value: values.directory,
                        kind: None,
                    },
                    RegistrySetupFact {
                        label: "Target branch".to_string(),
                        value: values.branch,
                        kind: None,
                    },
                    RegistrySetupFact {
                        label: "Credential".to_string(),
                        value: values.connector,
                        kind: None,
                    },
                ],
            })
        }
    }
}

fn describe_environment(environment: &IntegrationSetupEnvironment) -> String {
    match environment {
        IntegrationSetupEnvironment::Available { .. } => {
            describe_integration_setup_environment(environment)
        }
        IntegrationSetupEnvironment::Unavailable { .. } => format!(
            "{} Local editing remains available; deployed proposals require an authorized GitHub credential.",
            describe_integration_setup_environment(environment)
        ),
    }
}

/// Fake connector deps used only when a caller has not wired a real broker-backed
/// [`ConnectionConnectorDeps`]; every call fails loudly rather than pretending to succeed.
struct UnconfiguredConnectorDeps;

#[async_trait]
impl ConnectionConnectorDeps for UnconfiguredConnectorDeps {
    async fn existing_credential(
        &self,
        _options: &SetupConnectionConnectorOptions,
    ) -> SetupResult<bool> {
        Ok(false)
    }
    async fn authorize(&self, _options: &SetupConnectionConnectorOptions) -> SetupResult<()> {
        Err(crate::error::SetupError::message(
            "Self-modification production setup needs a broker-backed connection connector; none was configured.",
        ))
    }
    async fn evict(&self, _options: &SetupConnectionConnectorOptions) -> SetupResult<()> {
        Ok(())
    }
}

fn app_root_operations(app_root: &Path) -> DefaultSelfModificationSetupOperations {
    DefaultSelfModificationSetupOperations {
        app_root: app_root.to_path_buf(),
    }
}

/// eve `SELF_MODIFICATION_SETUP`.
pub fn self_modification_setup() -> SetupIntegration {
    define_setup_integration::<SelfModificationSetupPlan, _, _, _, _>(
        "self-modification",
        "Self-modification",
        Some("Local source editing is enabled"),
        Some(Arc::new(|environment: &IntegrationSetupEnvironment| {
            describe_environment(environment)
        })),
        |context| async move {
            let operations = app_root_operations(&context.app_root);
            prepare_local_self_modification_setup(&context, &operations).await
        },
        |plan, context| async move {
            let operations = app_root_operations(&context.app_root);
            apply_self_modification_setup(
                plan,
                &context,
                &operations,
                &UnconfiguredConnectorDeps,
                &SelfModificationApplyDeps::default(),
            )
            .await
        },
    )
}

/// eve `SELF_MODIFICATION_PRODUCTION_SETUP`.
pub fn self_modification_production_setup() -> SetupIntegration {
    define_setup_integration::<SelfModificationSetupPlan, _, _, _, _>(
        "self-modification-production",
        "Self-modification production",
        Some("Configure deployed draft pull requests"),
        Some(Arc::new(|environment: &IntegrationSetupEnvironment| {
            describe_environment(environment)
        })),
        |context| async move {
            let operations = app_root_operations(&context.app_root);
            prepare_self_modification_setup(&context, &operations).await
        },
        |plan, context| async move {
            let operations = app_root_operations(&context.app_root);
            apply_self_modification_setup(
                plan,
                &context,
                &operations,
                &UnconfiguredConnectorDeps,
                &SelfModificationApplyDeps::default(),
            )
            .await
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ask::{headless_asker, with_answers};
    use crate::deploy::DeployResolution;
    use crate::env::MapEnv;
    use crate::integrations::shared::ui::{CreateSetupContextsInput, create_setup_contexts};
    use crate::step::Signal;
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    #[test]
    fn derives_a_stable_connector_name() {
        assert_eq!(connector_name("Acme", "Widgets"), "selfmod-acme-widgets");
        assert_eq!(connector_name("a_b", "c.d"), "selfmod-a-b-c-d");
    }

    #[test]
    fn parses_every_github_remote_form() {
        assert_eq!(
            parse_github_remote("https://github.com/acme/widgets.git"),
            Some(("acme".to_string(), "widgets".to_string()))
        );
        assert_eq!(
            parse_github_remote("git@github.com:acme/widgets.git"),
            Some(("acme".to_string(), "widgets".to_string()))
        );
        assert_eq!(
            parse_github_remote("ssh://git@github.com/acme/widgets"),
            Some(("acme".to_string(), "widgets".to_string()))
        );
        assert_eq!(parse_github_remote("https://gitlab.com/acme/widgets"), None);
    }

    #[test]
    fn renders_the_default_local_extension_deterministically() {
        assert_eq!(render_self_modification_config(None), DEFAULT_EXTENSION);
        assert_eq!(
            classify_self_modification_config(Some(&render_self_modification_config(None))),
            SelfModificationConfigClass::Local
        );
    }

    #[test]
    fn classifies_a_missing_config() {
        assert!(matches!(
            classify_self_modification_config(None),
            SelfModificationConfigClass::Missing
        ));
    }

    #[test]
    fn round_trips_a_generated_config_through_classification() {
        let values = SelfModificationSetupValues {
            branch: "main".to_string(),
            channel_names: vec!["eve".to_string(), "slack".to_string(), "slack".to_string()],
            connector: "github/selfmod-acme-widgets".to_string(),
            directory: ".".to_string(),
            repository: "github.com/acme/widgets".to_string(),
        };
        let rendered = render_self_modification_config(Some(&values));
        assert_eq!(
            classify_self_modification_config(Some(&rendered)),
            SelfModificationConfigClass::Generated
        );
        assert!(rendered.contains("\"slack\".to_string()"));
        assert!(
            !rendered.contains("\"eve\".to_string()"),
            "the eve channel is excluded"
        );
    }

    #[test]
    fn classifies_a_tampered_generated_config_as_authored() {
        let values = SelfModificationSetupValues {
            branch: "main".to_string(),
            channel_names: Vec::new(),
            connector: "github/x".to_string(),
            directory: ".".to_string(),
            repository: "github.com/acme/widgets".to_string(),
        };
        let mut rendered = render_self_modification_config(Some(&values));
        rendered.push_str("// tampered\n");
        assert_eq!(
            classify_self_modification_config(Some(&rendered)),
            SelfModificationConfigClass::Authored
        );
    }

    #[test]
    fn classifies_hand_authored_source() {
        assert_eq!(
            classify_self_modification_config(Some("// I wrote this myself\n")),
            SelfModificationConfigClass::Authored
        );
    }

    #[test]
    fn validates_repository_parts() {
        assert!(repository_part_error("").is_some());
        assert!(repository_part_error("has/slash").is_some());
        assert!(repository_part_error("widgets").is_none());
    }

    #[test]
    fn validates_git_refs() {
        assert!(git_ref_error("").is_some());
        assert!(git_ref_error("/bad").is_some());
        assert!(git_ref_error("main").is_none());
    }

    #[test]
    fn validates_directories() {
        assert!(directory_error("").is_some());
        assert!(directory_error("/absolute").is_some());
        assert!(directory_error(".").is_none());
    }

    #[tokio::test]
    async fn detects_no_legacy_scaffold_by_default() {
        let dir = tempfile::tempdir().expect("tempdir");
        let operations = app_root_operations(dir.path());
        assert!(operations.detect_legacy_scaffold().await.is_none());
    }

    #[tokio::test]
    async fn reads_and_writes_the_generated_config() {
        let dir = tempfile::tempdir().expect("tempdir");
        let operations = app_root_operations(dir.path());
        assert!(operations.read_config().await.is_none());
        operations.write_config("content").await.expect("writes");
        assert_eq!(operations.read_config().await.as_deref(), Some("content"));
    }

    #[tokio::test]
    async fn registers_both_variants_with_the_expected_kind_and_label() {
        let local = self_modification_setup();
        assert_eq!(local.kind, "self-modification");
        assert_eq!(local.label, "Self-modification");
        let production = self_modification_production_setup();
        assert_eq!(production.kind, "self-modification-production");
        assert_eq!(production.label, "Self-modification production");
    }

    #[tokio::test]
    async fn keeps_authored_configuration_untouched() {
        let dir = tempfile::tempdir().expect("tempdir");
        let operations = app_root_operations(dir.path());
        operations
            .write_config("// hand authored\n")
            .await
            .expect("writes");

        let (plain, _out) = crate::prompter::PlainPrompter::scripted::<_, String>([]);
        let contexts = crate::integrations::shared::ui::create_setup_contexts(
            crate::integrations::shared::ui::CreateSetupContextsInput {
                app_root: dir.path().to_path_buf(),
                project_root: None,
                asker: crate::ask::headless_asker(),
                environment: IntegrationSetupEnvironment::available(DeployResolution::Unresolved),
                prompter: Arc::new(plain),
                resolve_deploy_target: Arc::new(|_kind| {
                    Box::pin(async { Ok(DeployResolution::Unresolved) })
                }),
                signal: Signal::none(),
                force: false,
                begin_external_action: None,
            },
        );
        let plan = prepare_local_self_modification_setup(&contexts.prepare, &operations)
            .await
            .expect("prepares");
        assert_eq!(plan.kind, SelfModificationSetupPlanKind::Authored);
        assert_eq!(plan.legacy_scaffold, None);
        let completion = apply_self_modification_setup(
            plan,
            &contexts.apply,
            &operations,
            &UnconfiguredConnectorDeps,
            &SelfModificationApplyDeps::default(),
        )
        .await
        .expect("applies");
        assert_eq!(completion.facts.len(), 1);
        assert!(!completion.deployment_required);
        assert_eq!(
            operations.read_config().await.as_deref(),
            Some("// hand authored\n")
        );
    }

    /// A minimal legacy scaffold `detect_legacy_self_modification_scaffold` recognizes: only
    /// `agent.rs` is load-bearing (see `adam_self_modification::migration`'s `AGENT_MARKER`).
    async fn write_legacy_scaffold(app_root: &Path) {
        let legacy = app_root.join("agent/subagents/self-modification");
        tokio::fs::create_dir_all(&legacy)
            .await
            .expect("creates the legacy scaffold directory");
        tokio::fs::write(
            legacy.join("agent.rs"),
            "use adam_self_modification::agent::define_self_modification_agent;\n",
        )
        .await
        .expect("writes the legacy agent.rs");
    }

    // ---- eve `self-modification/migration.integration.test.ts` (setup-driven cases) ---------

    /// eve "defaults to removing a legacy scaffold without reporting customizations".
    #[tokio::test]
    async fn defaults_to_removing_a_legacy_scaffold_without_reporting_customizations() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_legacy_scaffold(dir.path()).await;
        let operations = app_root_operations(dir.path());

        // An empty line accepts the select's recommended default (`run_single_select`), the same
        // way eve's fake prompter answers "yes" to the scaffold-removal confirm's `initialValue`.
        let (plain, out) = crate::prompter::PlainPrompter::scripted([""]);
        let prompter: Arc<dyn crate::prompter::Prompter> = Arc::new(plain);
        let contexts = create_setup_contexts(CreateSetupContextsInput {
            app_root: dir.path().to_path_buf(),
            project_root: None,
            asker: crate::ask::interactive_asker(Arc::clone(&prompter)),
            environment: IntegrationSetupEnvironment::available(DeployResolution::Unresolved),
            prompter: Arc::clone(&prompter),
            resolve_deploy_target: Arc::new(|_kind| {
                Box::pin(async { Ok(DeployResolution::Unresolved) })
            }),
            signal: Signal::none(),
            force: false,
            begin_external_action: None,
        });

        let plan = prepare_local_self_modification_setup(&contexts.prepare, &operations)
            .await
            .expect("prepares");
        apply_self_modification_setup(
            plan,
            &contexts.apply,
            &operations,
            &UnconfiguredConnectorDeps,
            &SelfModificationApplyDeps::default(),
        )
        .await
        .expect("applies");

        assert!(
            adam_self_modification::migration::detect_legacy_self_modification_scaffold(dir.path())
                .await
                .expect("detects")
                .is_none(),
            "the scaffold is removed"
        );
        assert!(
            out.contents()
                .contains("Removed the retired self-modification scaffold."),
        );
    }

    /// eve "keeps a declined legacy scaffold while continuing setup".
    #[tokio::test]
    async fn keeps_a_declined_legacy_scaffold_while_continuing_setup() {
        let mut answers = BTreeMap::new();
        answers.insert(
            "self-modification-cleanup".to_string(),
            serde_json::json!(false),
        );
        let (contexts, _requested) = contexts(answers);
        write_legacy_scaffold(&contexts.prepare.app_root).await;
        let operations = app_root_operations(&contexts.prepare.app_root);

        let plan = prepare_local_self_modification_setup(&contexts.prepare, &operations)
            .await
            .expect("prepares");
        assert_eq!(
            plan.legacy_scaffold, None,
            "a declined scaffold is dropped from the plan"
        );

        apply_self_modification_setup(
            plan,
            &contexts.apply,
            &operations,
            &UnconfiguredConnectorDeps,
            &SelfModificationApplyDeps::default(),
        )
        .await
        .expect("applies");

        assert!(
            adam_self_modification::migration::detect_legacy_self_modification_scaffold(
                &contexts.apply.app_root
            )
            .await
            .expect("detects")
            .is_some(),
            "the declined scaffold is left in place"
        );
    }

    // ---- eve `setup/integrations/self-modification/setup.test.ts` ---------------------------

    #[derive(Default)]
    struct FakeOperations {
        config: Mutex<Option<String>>,
        detect_git_repository_calls: Mutex<u32>,
        detect_channel_names_calls: Mutex<u32>,
        write_config_calls: Mutex<Vec<String>>,
    }

    #[async_trait]
    impl SelfModificationSetupOperations for FakeOperations {
        async fn detect_channel_names(&self) -> Vec<String> {
            *self.detect_channel_names_calls.lock().unwrap() += 1;
            vec!["eve".to_string(), "slack".to_string()]
        }

        async fn detect_git_repository(&self) -> DetectedGitRepository {
            *self.detect_git_repository_calls.lock().unwrap() += 1;
            DetectedGitRepository {
                branch: Some("main".to_string()),
                directory: Some("apps/support".to_string()),
                owner: Some("acme".to_string()),
                repo: Some("agents".to_string()),
                remote_kind: GitRemoteKind::GitHub,
            }
        }

        async fn read_config(&self) -> Option<String> {
            self.config.lock().unwrap().clone()
        }

        async fn write_config(&self, source: &str) -> SetupResult<()> {
            self.write_config_calls
                .lock()
                .unwrap()
                .push(source.to_string());
            *self.config.lock().unwrap() = Some(source.to_string());
            Ok(())
        }

        async fn detect_legacy_scaffold(&self) -> Option<LegacySelfModificationScaffold> {
            None
        }

        async fn remove_legacy_scaffold(
            &self,
            _scaffold: &LegacySelfModificationScaffold,
        ) -> SetupResult<()> {
            Ok(())
        }
    }

    /// Records every authorization this deployed setup ran (eve's `findOrCreateConnector`);
    /// always reports no existing credential so `authorize` runs.
    #[derive(Default)]
    struct RecordingConnectorDeps {
        authorized: Mutex<Vec<(String, String, ConnectPrincipalType)>>,
    }

    #[async_trait]
    impl ConnectionConnectorDeps for RecordingConnectorDeps {
        async fn existing_credential(
            &self,
            _options: &SetupConnectionConnectorOptions,
        ) -> SetupResult<bool> {
            Ok(false)
        }
        async fn authorize(&self, options: &SetupConnectionConnectorOptions) -> SetupResult<()> {
            self.authorized.lock().unwrap().push((
                options.slug.clone(),
                options.service.clone(),
                options.principal_type,
            ));
            Ok(())
        }
        async fn evict(&self, _options: &SetupConnectionConnectorOptions) -> SetupResult<()> {
            Ok(())
        }
    }

    struct FakeScaffoldInstall;

    impl IntegrationScaffoldDeps for FakeScaffoldInstall {
        fn run_install<'a>(
            &'a self,
            _project_path: &'a Path,
            _signal: &'a Signal,
        ) -> crate::integrations::types::BoxFuture<'a, bool> {
            Box::pin(async { true })
        }
    }

    fn fake_apply_deps() -> SelfModificationApplyDeps {
        SelfModificationApplyDeps {
            scaffold: Arc::new(FakeScaffoldInstall),
        }
    }

    /// Builds `SetupContexts` over a headless asker pre-answered from `answers`, plus a spy on
    /// every kind passed to `resolve_deploy_target` (eve's `resolveVercelProject` mock).
    fn contexts(
        answers: BTreeMap<String, serde_json::Value>,
    ) -> (
        crate::integrations::types::SetupContexts,
        Arc<Mutex<Vec<String>>>,
    ) {
        let dir = tempfile::tempdir().expect("tempdir");
        let app_root = dir.keep();
        let (plain, _out) = crate::prompter::PlainPrompter::scripted::<_, String>([]);
        let asker = with_answers(headless_asker(), answers, Arc::new(MapEnv::new()));
        let requested = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&requested);
        let contexts = create_setup_contexts(CreateSetupContextsInput {
            app_root,
            project_root: None,
            asker,
            environment: IntegrationSetupEnvironment::available(DeployResolution::Unresolved),
            prompter: Arc::new(plain),
            resolve_deploy_target: Arc::new(move |kind| {
                seen.lock().unwrap().push(kind);
                Box::pin(async { Ok(DeployResolution::Unresolved) })
            }),
            signal: Signal::none(),
            force: false,
            begin_external_action: None,
        });
        (contexts, requested)
    }

    fn deployed_answers() -> BTreeMap<String, serde_json::Value> {
        let mut answers = BTreeMap::new();
        answers.insert(
            "self-modification-mode".to_string(),
            serde_json::json!("deployed"),
        );
        answers.insert(
            "self-modification-repository-owner".to_string(),
            serde_json::json!("acme"),
        );
        answers.insert(
            "self-modification-repository-name".to_string(),
            serde_json::json!("agents"),
        );
        answers.insert(
            "self-modification-repository-directory".to_string(),
            serde_json::json!("apps/support"),
        );
        answers.insert(
            "self-modification-target-branch".to_string(),
            serde_json::json!("main"),
        );
        answers.insert(
            "self-modification-confirm".to_string(),
            serde_json::json!(true),
        );
        answers
    }

    #[tokio::test]
    async fn keeps_the_default_setup_local_without_mutation() {
        let operations = FakeOperations::default();
        let (contexts, _requested) = contexts(BTreeMap::new());

        let plan = prepare_local_self_modification_setup(&contexts.prepare, &operations)
            .await
            .expect("prepares");
        let connector_deps = RecordingConnectorDeps::default();
        let completion = apply_self_modification_setup(
            plan,
            &contexts.apply,
            &operations,
            &connector_deps,
            &fake_apply_deps(),
        )
        .await
        .expect("applies");

        assert_eq!(completion.facts, Vec::new());
        assert!(!completion.deployment_required);
        assert!(connector_deps.authorized.lock().unwrap().is_empty());
        assert!(operations.write_config_calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn offers_deployed_and_local_modes_before_collecting_deployed_settings() {
        let operations = FakeOperations::default();
        let mut answers = BTreeMap::new();
        answers.insert(
            "self-modification-mode".to_string(),
            serde_json::json!("local"),
        );
        let (contexts, _requested) = contexts(answers);

        let plan = prepare_self_modification_setup(&contexts.prepare, &operations)
            .await
            .expect("prepares");

        assert_eq!(plan.kind, SelfModificationSetupPlanKind::Local);
        assert_eq!(*operations.detect_git_repository_calls.lock().unwrap(), 0);
        assert_eq!(*operations.detect_channel_names_calls.lock().unwrap(), 0);
    }

    #[tokio::test]
    async fn prepares_deployed_configuration_before_applying_connector_effects() {
        let operations = FakeOperations::default();
        let (contexts, requested) = contexts(deployed_answers());

        let plan = prepare_self_modification_setup(&contexts.prepare, &operations)
            .await
            .expect("prepares");
        assert_eq!(requested.lock().unwrap().as_slice(), ["self-modification"]);

        let connector_deps = RecordingConnectorDeps::default();
        let completion = apply_self_modification_setup(
            plan,
            &contexts.apply,
            &operations,
            &connector_deps,
            &fake_apply_deps(),
        )
        .await
        .expect("applies");

        assert!(completion.deployment_required);
        let authorized = connector_deps.authorized.lock().unwrap();
        assert_eq!(
            authorized.as_slice(),
            [(
                "selfmod-acme-agents".to_string(),
                "GitHub".to_string(),
                ConnectPrincipalType::App
            )]
        );
        drop(authorized);
        let written = operations.write_config_calls.lock().unwrap();
        assert_eq!(written.len(), 1);
        assert!(written[0].contains("repository: \"github.com/acme/agents\".to_string()"));
        assert!(written[0].contains("\"slack\".to_string()"));
        assert!(
            !written[0].contains("\"eve\".to_string()"),
            "the eve channel is excluded"
        );
    }

    #[tokio::test]
    async fn resolves_a_deploy_target_before_configuring_deployed_self_modification() {
        let operations = FakeOperations::default();
        let (contexts, requested) = contexts(deployed_answers());

        let plan = prepare_self_modification_setup(&contexts.prepare, &operations)
            .await
            .expect("prepares");
        let connector_deps = RecordingConnectorDeps::default();
        apply_self_modification_setup(
            plan,
            &contexts.apply,
            &operations,
            &connector_deps,
            &fake_apply_deps(),
        )
        .await
        .expect("applies");

        assert_eq!(requested.lock().unwrap().as_slice(), ["self-modification"]);
        let written = operations.write_config_calls.lock().unwrap();
        assert_eq!(written.len(), 1);
        assert!(written[0].contains("connector: \"github/selfmod-acme-agents\".to_string()"));
    }
}
