//! THE DEPLOY BOX (eve `setup/boxes/deploy-project.ts`).
//!
//! Owns the post-channel production deploy once channel setup has marked
//! deployment work pending: dependency install (once per state), materializing
//! the target's files, the deploy itself, and the deployment probe.
//!
//! The target was linked up front by the link box, so `perform` reuses
//! `state.project` and never triggers a second interactive link. When no
//! resolution exists (no link box ran, e.g. the `adam integration add slack`
//! composition), it falls back to the interactive link, or fails with
//! [`SetupError::HumanActionRequired`] headlessly — the same deadlock guard eve
//! documents.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;

use crate::deploy::driver::{DeployOutcome, DeployRequest, driver_for};
use crate::deploy::{
    DeployConfig, DeployLink, DeployResolution, DeployTargetKind, deploy_resolution_from_result,
    is_deploy_resolved, merge_deploy_resolution,
};
use crate::human_action::HumanAction;
use crate::package_manager::PackageManagerKind;
use crate::primitives::run::{
    PackageManagerInstallResult, RunInstallOptions, package_manager_install_succeeded,
};
use crate::prompter::Prompter;
use crate::state::{SetupState, has_deploy_target, require_project_path};
use crate::step::{GatherCtx, PerformCtx, SetupBox};
use crate::{SetupError, SetupResult};

/// What `perform` consumes. The headless flag gates interactive tool
/// invocations inside `perform`; it is fixed at composition time (the box
/// prompts for nothing).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeployProjectInput {
    pub headless: bool,
}

/// The deploy facts `apply` records: the (re)deployed target and the cleared
/// flags.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeployProjectPayload {
    pub project: DeployResolution,
    pub deployment_pending: bool,
    pub deployment_dependencies_installed: bool,
}

/// How the box may obtain a link when none exists yet (eve
/// `ensureLinkedProject`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnsureLink {
    /// Write a default link for `target` from inside `perform`.
    Interactive { target: DeployTargetKind },
}

/// Effects the box needs, injected for tests (eve `DeployProjectDeps`).
#[derive(Clone)]
pub struct DeployProjectDeps {
    pub install: Arc<
        dyn Fn(
                PackageManagerKind,
                PathBuf,
            ) -> futures::future::BoxFuture<'static, PackageManagerInstallResult>
            + Send
            + Sync,
    >,
    pub deploy: Arc<
        dyn Fn(
                DeployLink,
                PathBuf,
                bool,
            ) -> futures::future::BoxFuture<'static, SetupResult<DeployOutcome>>
            + Send
            + Sync,
    >,
    pub read_link: Arc<dyn Fn(PathBuf) -> SetupResult<Option<DeployLink>> + Send + Sync>,
    pub write_link: Arc<dyn Fn(PathBuf, DeployLink) -> SetupResult<()> + Send + Sync>,
}

impl std::fmt::Debug for DeployProjectDeps {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DeployProjectDeps")
    }
}

impl Default for DeployProjectDeps {
    fn default() -> Self {
        Self {
            install: Arc::new(|kind: PackageManagerKind, root: PathBuf| {
                Box::pin(async move {
                    crate::primitives::run::run_package_manager_install(
                        kind,
                        &root,
                        &RunInstallOptions::default(),
                    )
                    .await
                })
            }),
            deploy: Arc::new(|link: DeployLink, root: PathBuf, headless: bool| {
                Box::pin(async move {
                    let signal = crate::step::Signal::none();
                    // Stream the platform tool's output (`docker compose build`, `systemctl`)
                    // so a failure's cause is on screen, as the failure detail promises.
                    let on_output: crate::primitives::process_output::ProcessOutputHandler =
                        Arc::new(|line| eprintln!("{}", line.text));
                    let request = DeployRequest {
                        project_root: &root,
                        link: &link,
                        headless,
                        on_output: Some(on_output),
                        signal: &signal,
                    };
                    driver_for(link.target).deploy(&request).await
                })
            }),
            read_link: Arc::new(|root: PathBuf| crate::deploy::read_deploy_link(&root)),
            write_link: Arc::new(|root: PathBuf, link: DeployLink| {
                crate::deploy::write_deploy_link(&root, &link)
            }),
        }
    }
}

/// Composition-time options for the box.
pub struct DeployProjectOptions {
    /// Deploy progress and command output stream through this prompter's log.
    pub prompter: Arc<dyn Prompter>,
    /// Skip the deploy entirely (`--no-deploy`).
    pub skip: bool,
    /// Run even without a planned or detected target.
    pub ensure_link: Option<EnsureLink>,
    /// Headless mode: gates interactive tool invocations inside `perform`.
    pub headless: bool,
    pub deps: DeployProjectDeps,
}

impl DeployProjectOptions {
    pub fn new(prompter: Arc<dyn Prompter>) -> Self {
        Self {
            prompter,
            skip: false,
            ensure_link: None,
            headless: false,
            deps: DeployProjectDeps::default(),
        }
    }

    #[must_use]
    pub fn skip(mut self, skip: bool) -> Self {
        self.skip = skip;
        self
    }

    #[must_use]
    pub fn headless(mut self, headless: bool) -> Self {
        self.headless = headless;
        self
    }

    #[must_use]
    pub fn ensure_link(mut self, ensure: EnsureLink) -> Self {
        self.ensure_link = Some(ensure);
        self
    }

    #[must_use]
    pub fn with_deps(mut self, deps: DeployProjectDeps) -> Self {
        self.deps = deps;
        self
    }
}

/// The box.
pub struct DeployProject {
    options: DeployProjectOptions,
}

/// Builds the deploy box.
pub fn deploy_project(options: DeployProjectOptions) -> DeployProject {
    DeployProject { options }
}

#[async_trait]
impl SetupBox<SetupState, DeployProjectInput, DeployProjectPayload> for DeployProject {
    fn id(&self) -> &str {
        "deploy-project"
    }

    fn should_run(&self, state: &SetupState) -> bool {
        if self.options.skip || !state.deployment_pending {
            return false;
        }
        has_deploy_target(state) || self.options.ensure_link.is_some()
    }

    async fn gather(
        &self,
        _ctx: GatherCtx<'_, SetupState, DeployProjectInput>,
    ) -> SetupResult<DeployProjectInput> {
        // No questions: the deploy decision is the `should_run` gate, and the
        // headless dispatch is a composition-time fact, so one gather serves
        // every mode.
        Ok(DeployProjectInput {
            headless: self.options.headless,
        })
    }

    async fn perform(
        &self,
        ctx: PerformCtx<'_, SetupState, DeployProjectInput>,
    ) -> SetupResult<DeployProjectPayload> {
        let state = ctx.state;
        let project_root = Path::new(require_project_path(state)?).to_path_buf();
        let log = self.options.prompter.log();

        let mut project = state.project.clone();
        let mut link = (self.options.deps.read_link)(project_root.clone())?;
        if link.is_none() || !is_deploy_resolved(&project) {
            // eve throws the link human action on any headless run without a
            // resolution, before considering how an interactive run would link.
            if ctx.input.headless {
                return Err(SetupError::HumanActionRequired(Box::new(HumanAction::new(
                    "adam-link",
                    "adam link",
                    "Deployment needs this directory linked to a deploy target.",
                ))));
            }
            let Some(EnsureLink::Interactive { target }) = self.options.ensure_link else {
                return Err(SetupError::message(
                    "Deployment needs this directory linked to a deploy target. Run `adam link` first.",
                ));
            };
            log.message("Linking this directory to a deploy target before deployment...");
            let name = if state.agent_name.is_empty() {
                "agent".to_string()
            } else {
                state.agent_name.clone()
            };
            let written = DeployLink {
                target,
                name: name.clone(),
                config: super::resolve_provisioning::default_config_for(target, &name),
            };
            (self.options.deps.write_link)(project_root.clone(), written.clone())?;
            link = Some(written);
            project = merge_deploy_resolution(
                project,
                DeployResolution::Linked {
                    target,
                    name: name.clone(),
                },
            );
        }
        let Some(link) = link else {
            return Err(SetupError::message(
                "Deploy-target linking failed. Deployment did not start.",
            ));
        };
        if !is_deploy_resolved(&project) {
            project = DeployResolution::Linked {
                target: link.target,
                name: link.name.clone(),
            };
        }
        ctx.signal.throw_if_aborted()?;

        if !state.deployment_dependencies_installed {
            log.message("Fetching project dependencies before deployment (cargo fetch)...");
            let install =
                (self.options.deps.install)(PackageManagerKind::Cargo, project_root.clone()).await;
            if !package_manager_install_succeeded(&install) {
                ctx.signal.throw_if_aborted()?;
                return Err(SetupError::message(
                    "Dependency installation failed. Deployment did not start.",
                ));
            }
        }

        log.message(&format!(
            "Deploying the agent to {}...",
            link.target.label()
        ));
        let outcome =
            (self.options.deps.deploy)(link.clone(), project_root.clone(), ctx.input.headless)
                .await?;
        ctx.signal.throw_if_aborted()?;
        if !outcome.deployed {
            // Commit the captured deploy transcript so the failure is visible
            // instead of just the exit code.
            let detail = outcome
                .detail
                .unwrap_or_else(|| "The deploy output above shows the cause.".to_string());
            log.error(&detail);
            return Err(SetupError::message(
                "Deployment failed after channel setup.",
            ));
        }
        match &outcome.production_url {
            Some(url) => log.info(&format!("Production URL: {url}")),
            None => {
                log.warning("Deployment succeeded, but adam could not verify its production URL.")
            }
        }
        // Record the URL in the link so the next run reads it back without a probe.
        if let Some(url) = &outcome.production_url {
            let recorded = DeployLink {
                config: DeployConfig {
                    url: Some(url.clone()),
                    ..link.config.clone()
                },
                ..link.clone()
            };
            (self.options.deps.write_link)(project_root, recorded)?;
        }
        Ok(DeployProjectPayload {
            project: deploy_resolution_from_result(project, true, outcome.production_url),
            deployment_pending: false,
            deployment_dependencies_installed: true,
        })
    }

    fn apply(&self, mut state: SetupState, payload: DeployProjectPayload) -> SetupState {
        state.project = payload.project;
        state.deployment_pending = payload.deployment_pending;
        state.deployment_dependencies_installed = payload.deployment_dependencies_installed;
        state
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::primitives::process_result::{
        PackageManagerCommand, PackageManagerProcessResult, PackageManagerProcessTermination,
    };
    use crate::prompter::HeadlessPrompter;
    use crate::state::ResolvedProjectPath;
    use crate::step::{NullSink, Signal};

    fn installed() -> PackageManagerInstallResult {
        PackageManagerInstallResult::Installed(PackageManagerProcessResult {
            command: PackageManagerCommand {
                executable: "cargo".to_string(),
                args: vec![],
                cwd: ".".to_string(),
            },
            termination: PackageManagerProcessTermination::Exit { code: 0 },
            stdout: String::new(),
        })
    }

    fn deps(outcome: DeployOutcome) -> DeployProjectDeps {
        DeployProjectDeps {
            install: Arc::new(|_kind, _root| Box::pin(async { installed() })),
            deploy: Arc::new(move |_link, _root, _headless| {
                let outcome = outcome.clone();
                Box::pin(async move { Ok(outcome) })
            }),
            ..DeployProjectDeps::default()
        }
    }

    fn state(root: &Path, pending: bool) -> SetupState {
        SetupState {
            agent_name: "agent".to_string(),
            deployment_pending: pending,
            project: DeployResolution::Linked {
                target: DeployTargetKind::Docker,
                name: "agent".to_string(),
            },
            project_path: ResolvedProjectPath::Resolved {
                in_place: true,
                path: root.display().to_string(),
            },
            ..SetupState::default()
        }
    }

    fn linked(root: &Path) {
        crate::deploy::write_deploy_link(
            root,
            &DeployLink {
                target: DeployTargetKind::Docker,
                name: "agent".to_string(),
                config: DeployConfig::default(),
            },
        )
        .expect("write");
    }

    #[test]
    fn skips_without_pending_deployment_work() {
        let setup_box = deploy_project(DeployProjectOptions::new(Arc::new(
            HeadlessPrompter::stdout(),
        )));
        let dir = tempfile::tempdir().expect("tempdir");
        assert!(!setup_box.should_run(&state(dir.path(), false)));
        assert!(setup_box.should_run(&state(dir.path(), true)));
    }

    #[test]
    fn skips_when_told_to() {
        let setup_box = deploy_project(
            DeployProjectOptions::new(Arc::new(HeadlessPrompter::stdout())).skip(true),
        );
        let dir = tempfile::tempdir().expect("tempdir");
        assert!(!setup_box.should_run(&state(dir.path(), true)));
    }

    #[tokio::test]
    async fn deploys_and_records_the_url() {
        let dir = tempfile::tempdir().expect("tempdir");
        linked(dir.path());
        let setup_box = deploy_project(
            DeployProjectOptions::new(Arc::new(HeadlessPrompter::stdout())).with_deps(deps(
                DeployOutcome {
                    deployed: true,
                    production_url: Some("https://agent.example".to_string()),
                    detail: None,
                },
            )),
        );
        let state = state(dir.path(), true);
        let signal = Signal::none();
        let payload = setup_box
            .perform(PerformCtx {
                state: &state,
                input: &DeployProjectInput { headless: true },
                sink: &NullSink,
                signal: &signal,
            })
            .await
            .expect("perform");
        assert!(!payload.deployment_pending);
        assert!(payload.deployment_dependencies_installed);
        assert_eq!(
            payload.project,
            DeployResolution::Deployed {
                target: DeployTargetKind::Docker,
                name: "agent".to_string(),
                production_url: "https://agent.example".to_string()
            }
        );
        let text = std::fs::read_to_string(dir.path().join("adam.toml")).expect("read");
        assert!(text.contains("https://agent.example"));
    }

    #[tokio::test]
    async fn a_failed_deploy_is_an_error_with_the_driver_detail() {
        let dir = tempfile::tempdir().expect("tempdir");
        linked(dir.path());
        let setup_box = deploy_project(
            DeployProjectOptions::new(Arc::new(HeadlessPrompter::stdout())).with_deps(deps(
                DeployOutcome {
                    deployed: false,
                    production_url: None,
                    detail: Some("build failed".to_string()),
                },
            )),
        );
        let state = state(dir.path(), true);
        let signal = Signal::none();
        let error = setup_box
            .perform(PerformCtx {
                state: &state,
                input: &DeployProjectInput { headless: true },
                sink: &NullSink,
                signal: &signal,
            })
            .await
            .expect_err("failed");
        assert!(error.to_string().contains("Deployment failed"));
    }

    #[tokio::test]
    async fn a_failed_install_stops_before_deploying() {
        let dir = tempfile::tempdir().expect("tempdir");
        linked(dir.path());
        let mut deps = deps(DeployOutcome {
            deployed: true,
            production_url: None,
            detail: None,
        });
        deps.install = Arc::new(|_kind, _root| {
            Box::pin(async {
                PackageManagerInstallResult::Installed(PackageManagerProcessResult {
                    command: PackageManagerCommand {
                        executable: "cargo".to_string(),
                        args: vec![],
                        cwd: ".".to_string(),
                    },
                    termination: PackageManagerProcessTermination::Exit { code: 1 },
                    stdout: String::new(),
                })
            })
        });
        let setup_box = deploy_project(
            DeployProjectOptions::new(Arc::new(HeadlessPrompter::stdout())).with_deps(deps),
        );
        let state = state(dir.path(), true);
        let signal = Signal::none();
        let error = setup_box
            .perform(PerformCtx {
                state: &state,
                input: &DeployProjectInput { headless: true },
                sink: &NullSink,
                signal: &signal,
            })
            .await
            .expect_err("install failed");
        assert!(error.to_string().contains("Dependency installation failed"));
    }

    #[tokio::test]
    async fn an_unlinked_headless_run_asks_for_a_human_action() {
        let dir = tempfile::tempdir().expect("tempdir");
        let setup_box = deploy_project(
            DeployProjectOptions::new(Arc::new(HeadlessPrompter::stdout()))
                .headless(true)
                .ensure_link(EnsureLink::Interactive {
                    target: DeployTargetKind::Docker,
                })
                .with_deps(deps(DeployOutcome::default())),
        );
        let mut state = state(dir.path(), true);
        state.project = DeployResolution::Unresolved;
        let signal = Signal::none();
        let error = setup_box
            .perform(PerformCtx {
                state: &state,
                input: &DeployProjectInput { headless: true },
                sink: &NullSink,
                signal: &signal,
            })
            .await
            .expect_err("needs a human");
        assert!(matches!(error, SetupError::HumanActionRequired(_)));
    }

    #[tokio::test]
    async fn an_unlinked_interactive_run_writes_the_link_itself() {
        let dir = tempfile::tempdir().expect("tempdir");
        let setup_box = deploy_project(
            DeployProjectOptions::new(Arc::new(HeadlessPrompter::stdout()))
                .ensure_link(EnsureLink::Interactive {
                    target: DeployTargetKind::Docker,
                })
                .with_deps(deps(DeployOutcome {
                    deployed: true,
                    production_url: None,
                    detail: None,
                })),
        );
        let mut state = state(dir.path(), true);
        state.project = DeployResolution::Unresolved;
        let signal = Signal::none();
        let payload = setup_box
            .perform(PerformCtx {
                state: &state,
                input: &DeployProjectInput { headless: false },
                sink: &NullSink,
                signal: &signal,
            })
            .await
            .expect("perform");
        assert_eq!(payload.project.name(), Some("agent"));
        assert!(dir.path().join("adam.toml").exists());
    }

    #[tokio::test]
    async fn an_unlinked_run_without_an_ensure_link_refuses() {
        let dir = tempfile::tempdir().expect("tempdir");
        let setup_box = deploy_project(
            DeployProjectOptions::new(Arc::new(HeadlessPrompter::stdout()))
                .with_deps(deps(DeployOutcome::default())),
        );
        let mut state = state(dir.path(), true);
        state.project = DeployResolution::Unresolved;
        let signal = Signal::none();
        let error = setup_box
            .perform(PerformCtx {
                state: &state,
                input: &DeployProjectInput { headless: false },
                sink: &NullSink,
                signal: &signal,
            })
            .await
            .expect_err("refused");
        assert!(error.to_string().contains("adam link"));
    }
}
