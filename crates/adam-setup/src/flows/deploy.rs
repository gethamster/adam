//! THE DEPLOY FLOW (eve `setup/flows/deploy.ts`).
//!
//! Interactive deployment prepares CLI access before linking or deploying.
//! Non-interactive deployment never installs tools and never starts a browser
//! login: an unlinked directory is refused before any effect.

use std::path::PathBuf;
use std::sync::Arc;

use crate::boxes::deploy_project::{
    DeployProjectDeps, DeployProjectOptions, EnsureLink, deploy_project,
};
use crate::boxes::link_project::{LinkProjectDeps, LinkProjectOptions, link_project};
use crate::boxes::resolve_provisioning::{
    DEPLOY_KEY, ResolveProvisioningDeps, ResolveProvisioningOptions, resolve_provisioning,
};
use crate::deploy::driver::{DeployPreflight, DeployRequest, driver_for};
use crate::deploy::{
    DeployConfig, DeployLink, DeployResolution, DeployTargetKind, is_deploy_resolved,
    production_url,
};
use crate::project_resolution::{DeployOperationOptions, detect_deploy_resolution};
use crate::prompter::Prompter;
use crate::runner::{RunResult, RunnerOptions, run_headless, run_interactive};
use crate::state::{ProvisioningMode, SetupState};
use crate::step::{AnySetupBox, Signal, erase};
use crate::{SetupError, SetupResult};

use super::in_project::{in_project_setup_state_with, prompter_sink};
use super::install_cli::{InstallCliOptions, InstallCliResult, run_install_cli_flow};

/// How the flow ended (eve `DeployFlowResult`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeployFlowResult {
    Deployed {
        production_url: Option<String>,
    },
    Cancelled,
    /// The agent is wired to a local model, which cannot be deployed.
    LocalModel,
    /// Unlinked directory in a non-interactive run: refused before any effect.
    NeedsLink,
    /// The target's tooling is not usable on this host.
    ToolMissing {
        tool: String,
        command: String,
    },
}

/// Reads and effects the flow needs, injected for tests (eve `DeployFlowDeps`).
#[derive(Clone)]
pub struct DeployFlowDeps {
    pub detect_deploy_resolution: Arc<
        dyn Fn(PathBuf) -> futures::future::BoxFuture<'static, SetupResult<DeployResolution>>
            + Send
            + Sync,
    >,
    pub read_link: Arc<dyn Fn(PathBuf) -> SetupResult<Option<DeployLink>> + Send + Sync>,
    /// Whether the agent routes to a model that only runs locally.
    pub is_local_model:
        Arc<dyn Fn(PathBuf) -> futures::future::BoxFuture<'static, bool> + Send + Sync>,
    pub preflight: Arc<
        dyn Fn(DeployTargetKind, PathBuf) -> futures::future::BoxFuture<'static, DeployPreflight>
            + Send
            + Sync,
    >,
    pub resolve_provisioning: ResolveProvisioningDeps,
    pub link_project: LinkProjectDeps,
    pub deploy_project: DeployProjectDeps,
}

impl std::fmt::Debug for DeployFlowDeps {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DeployFlowDeps")
    }
}

impl Default for DeployFlowDeps {
    fn default() -> Self {
        Self {
            detect_deploy_resolution: Arc::new(|root: PathBuf| {
                Box::pin(async move {
                    detect_deploy_resolution(&root, &DeployOperationOptions::default()).await
                })
            }),
            read_link: Arc::new(|root: PathBuf| crate::deploy::read_deploy_link(&root)),
            // Nothing is known about the compiled model here without the
            // compiler tier, so the default never claims a local model; the dev
            // TUI injects the real probe.
            is_local_model: Arc::new(|_root| Box::pin(async { false })),
            preflight: Arc::new(|kind: DeployTargetKind, root: PathBuf| {
                Box::pin(async move {
                    let link = DeployLink {
                        target: kind,
                        name: "preflight".to_string(),
                        config: DeployConfig::default(),
                    };
                    let signal = Signal::none();
                    let request = DeployRequest {
                        project_root: &root,
                        link: &link,
                        headless: true,
                        on_output: None,
                        signal: &signal,
                    };
                    driver_for(kind)
                        .preflight(&request)
                        .await
                        .unwrap_or(DeployPreflight::Ready)
                })
            }),
            resolve_provisioning: ResolveProvisioningDeps::default(),
            link_project: LinkProjectDeps::default(),
            deploy_project: DeployProjectDeps::default(),
        }
    }
}

/// Options for one run of the flow.
pub struct DeployFlowOptions {
    pub app_root: PathBuf,
    pub prompter: Arc<dyn Prompter>,
    pub signal: Signal,
    /// False when there is no tty: an unlinked directory refuses instead of
    /// prompting.
    pub interactive: bool,
    /// The target a fresh link should use when the flow has to create one.
    pub default_target: DeployTargetKind,
    pub deps: DeployFlowDeps,
}

impl DeployFlowOptions {
    pub fn new(app_root: impl Into<PathBuf>, prompter: Arc<dyn Prompter>) -> Self {
        Self {
            app_root: app_root.into(),
            prompter,
            signal: Signal::none(),
            interactive: true,
            default_target: DeployTargetKind::Docker,
            deps: DeployFlowDeps::default(),
        }
    }

    #[must_use]
    pub fn interactive(mut self, interactive: bool) -> Self {
        self.interactive = interactive;
        self
    }

    #[must_use]
    pub fn with_default_target(mut self, target: DeployTargetKind) -> Self {
        self.default_target = target;
        self
    }

    #[must_use]
    pub fn with_deps(mut self, deps: DeployFlowDeps) -> Self {
        self.deps = deps;
        self
    }
}

/// Runs the deploy flow.
pub async fn run_deploy_flow(options: DeployFlowOptions) -> SetupResult<DeployFlowResult> {
    let DeployFlowOptions {
        app_root,
        prompter,
        signal,
        interactive,
        default_target,
        deps,
    } = options;

    if (deps.is_local_model)(app_root.clone()).await {
        return Ok(DeployFlowResult::LocalModel);
    }

    prompter.log().message("Checking the current link...");
    let project = (deps.detect_deploy_resolution)(app_root.clone()).await?;
    signal.throw_if_aborted()?;
    let linked = is_deploy_resolved(&project);
    if !linked && !interactive {
        return Ok(DeployFlowResult::NeedsLink);
    }

    let target = project.target().unwrap_or(default_target);
    if interactive {
        // eve logs into Vercel here; adam's equivalent is making the target's
        // tooling usable, which is the same gate with the same outcomes.
        match (deps.preflight)(target, app_root.clone()).await {
            DeployPreflight::Ready => {}
            DeployPreflight::ToolMissing { tool, command } if tool == "adam" => {
                let install = run_install_cli_flow(InstallCliOptions::new(
                    app_root.clone(),
                    Arc::clone(&prompter),
                ))
                .await?;
                if install == InstallCliResult::Cancelled {
                    return Ok(DeployFlowResult::Cancelled);
                }
                if let Some(message) = install.failure_message() {
                    let _ = command;
                    return Err(SetupError::message(message));
                }
            }
            DeployPreflight::ToolMissing { tool, command }
            | DeployPreflight::LoggedOut { tool, command } => {
                return Ok(DeployFlowResult::ToolMissing { tool, command });
            }
            DeployPreflight::Unavailable { reason } => {
                return Err(SetupError::message(format!(
                    "Could not reach the {} target: {reason}",
                    target.label()
                )));
            }
        }
    }

    let state = in_project_setup_state_with(&app_root, project, |state| {
        state.deployment_pending = true;
    });
    let deploy = deploy_project(
        DeployProjectOptions::new(Arc::clone(&prompter))
            .headless(!interactive)
            .ensure_link(EnsureLink::Interactive { target })
            .with_deps(deps.deploy_project.clone()),
    );
    let boxes: Vec<Arc<dyn AnySetupBox<SetupState>>> = if linked {
        vec![erase(deploy)]
    } else {
        let asker = crate::ask::with_answers(
            crate::ask::interactive_asker(Arc::clone(&prompter)),
            [(
                DEPLOY_KEY.to_string(),
                serde_json::Value::String(target.slug().to_string()),
            )]
            .into_iter()
            .collect(),
            crate::env::system_env(),
        );
        vec![
            erase(resolve_provisioning(
                ResolveProvisioningOptions::new(
                    asker,
                    Arc::clone(&prompter),
                    ProvisioningMode::Interactive,
                )
                .with_target_directory(app_root.clone())
                .with_deps(deps.resolve_provisioning.clone()),
            )),
            erase(link_project(
                LinkProjectOptions::new(Arc::clone(&prompter)).with_deps(deps.link_project.clone()),
            )),
            erase(deploy),
        ]
    };

    let sink = prompter_sink(Arc::clone(&prompter));
    let runner = RunnerOptions::new().with_signal(signal.clone());
    if !interactive {
        let final_state = run_headless(&boxes, state, &sink, &runner).await?;
        return Ok(DeployFlowResult::Deployed {
            production_url: production_url(&final_state.project).map(str::to_string),
        });
    }
    match run_interactive(&boxes, state, &sink, &runner).await? {
        RunResult::Cancelled => Ok(DeployFlowResult::Cancelled),
        RunResult::Done { state } => Ok(DeployFlowResult::Deployed {
            production_url: production_url(&state.project).map(str::to_string),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::boxes::deploy_project::DeployProjectDeps;
    use crate::deploy::driver::DeployOutcome;
    use crate::primitives::process_result::{
        PackageManagerCommand, PackageManagerProcessResult, PackageManagerProcessTermination,
    };
    use crate::primitives::run::PackageManagerInstallResult;
    use crate::prompter::HeadlessPrompter;

    fn deploy_deps(outcome: DeployOutcome) -> DeployProjectDeps {
        DeployProjectDeps {
            install: Arc::new(|_kind, _root| {
                Box::pin(async {
                    PackageManagerInstallResult::Installed(PackageManagerProcessResult {
                        command: PackageManagerCommand {
                            executable: "cargo".to_string(),
                            args: vec![],
                            cwd: ".".to_string(),
                        },
                        termination: PackageManagerProcessTermination::Exit { code: 0 },
                        stdout: String::new(),
                    })
                })
            }),
            deploy: Arc::new(move |_link, _root, _headless| {
                let outcome = outcome.clone();
                Box::pin(async move { Ok(outcome) })
            }),
            ..DeployProjectDeps::default()
        }
    }

    fn flow_deps(resolution: DeployResolution, outcome: DeployOutcome) -> DeployFlowDeps {
        DeployFlowDeps {
            detect_deploy_resolution: Arc::new(move |_root| {
                let resolution = resolution.clone();
                Box::pin(async move { Ok(resolution) })
            }),
            preflight: Arc::new(|_kind, _root| Box::pin(async { DeployPreflight::Ready })),
            deploy_project: deploy_deps(outcome),
            ..DeployFlowDeps::default()
        }
    }

    fn linked_dir() -> tempfile::TempDir {
        let dir = tempfile::tempdir().expect("tempdir");
        crate::deploy::write_deploy_link(
            dir.path(),
            &DeployLink {
                target: DeployTargetKind::Docker,
                name: "agent".to_string(),
                config: DeployConfig::default(),
            },
        )
        .expect("write");
        dir
    }

    #[tokio::test]
    async fn refuses_an_unlinked_directory_without_a_tty() {
        let dir = tempfile::tempdir().expect("tempdir");
        let result = run_deploy_flow(
            DeployFlowOptions::new(dir.path(), Arc::new(HeadlessPrompter::stdout()))
                .interactive(false)
                .with_deps(flow_deps(
                    DeployResolution::Unresolved,
                    DeployOutcome::default(),
                )),
        )
        .await
        .expect("flow");
        assert_eq!(result, DeployFlowResult::NeedsLink);
    }

    #[tokio::test]
    async fn reports_a_local_model_before_touching_anything() {
        let dir = tempfile::tempdir().expect("tempdir");
        let deps = DeployFlowDeps {
            is_local_model: Arc::new(|_root| Box::pin(async { true })),
            ..DeployFlowDeps::default()
        };
        let result = run_deploy_flow(
            DeployFlowOptions::new(dir.path(), Arc::new(HeadlessPrompter::stdout()))
                .with_deps(deps),
        )
        .await
        .expect("flow");
        assert_eq!(result, DeployFlowResult::LocalModel);
    }

    #[tokio::test]
    async fn deploys_a_linked_directory_headlessly() {
        let dir = linked_dir();
        let result = run_deploy_flow(
            DeployFlowOptions::new(dir.path(), Arc::new(HeadlessPrompter::stdout()))
                .interactive(false)
                .with_deps(flow_deps(
                    DeployResolution::Linked {
                        target: DeployTargetKind::Docker,
                        name: "agent".to_string(),
                    },
                    DeployOutcome {
                        deployed: true,
                        production_url: Some("https://agent.example".to_string()),
                        detail: None,
                    },
                )),
        )
        .await
        .expect("flow");
        assert_eq!(
            result,
            DeployFlowResult::Deployed {
                production_url: Some("https://agent.example".to_string())
            }
        );
    }

    #[tokio::test]
    async fn surfaces_a_missing_deploy_tool_instead_of_failing() {
        let dir = linked_dir();
        let mut deps = flow_deps(
            DeployResolution::Linked {
                target: DeployTargetKind::Fly,
                name: "agent".to_string(),
            },
            DeployOutcome::default(),
        );
        deps.preflight = Arc::new(|_kind, _root| {
            Box::pin(async {
                DeployPreflight::ToolMissing {
                    tool: "flyctl".to_string(),
                    command: "curl -L https://fly.io/install.sh | sh".to_string(),
                }
            })
        });
        let result = run_deploy_flow(
            DeployFlowOptions::new(dir.path(), Arc::new(HeadlessPrompter::stdout()))
                .with_deps(deps),
        )
        .await
        .expect("flow");
        assert_eq!(
            result,
            DeployFlowResult::ToolMissing {
                tool: "flyctl".to_string(),
                command: "curl -L https://fly.io/install.sh | sh".to_string()
            }
        );
    }

    #[tokio::test]
    async fn an_unreachable_target_is_an_error() {
        let dir = linked_dir();
        let mut deps = flow_deps(
            DeployResolution::Linked {
                target: DeployTargetKind::Ssh,
                name: "agent".to_string(),
            },
            DeployOutcome::default(),
        );
        deps.preflight = Arc::new(|_kind, _root| {
            Box::pin(async {
                DeployPreflight::Unavailable {
                    reason: "no host".to_string(),
                }
            })
        });
        let error = run_deploy_flow(
            DeployFlowOptions::new(dir.path(), Arc::new(HeadlessPrompter::stdout()))
                .with_deps(deps),
        )
        .await
        .expect_err("unreachable");
        assert!(error.to_string().contains("no host"));
    }
}
