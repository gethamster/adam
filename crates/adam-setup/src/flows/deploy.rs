//! THE DEPLOY FLOW (eve `setup/flows/deploy.ts`).
//!
//! Interactive deployment prepares CLI access before linking or deploying.
//! Non-interactive deployment never installs tools and never starts a browser
//! login: an unlinked directory is refused before any effect.
//!
//! Ports of eve `setup/flows/deploy.test.ts`: all 8 cases are accounted for.
//! 3 were already ported under different names (each test's doc comment
//! quotes the eve title it ports): "blocks a local ChatGPT subscription model
//! before Vercel effects" ↔ `tests::reports_a_local_model_before_touching_anything`;
//! "refuses an unlinked non-interactive run before any effect" ↔
//! `tests::refuses_an_unlinked_directory_without_a_tty`; "deploys headlessly
//! when linked, passing the non-interactive vercel flags" ↔
//! `tests::deploys_a_linked_directory_headlessly`. "does not deploy when
//! login is %s" (`failed`/`unavailable`) splits: the `unavailable` half is
//! `tests::an_unreachable_target_is_an_error` (`DeployPreflight::Unavailable`
//! → `Err`); the `failed` half has no distinct adam preflight variant, because
//! adam's `ToolMissing`/`LoggedOut` branches return a structured recoverable
//! result instead of throwing — a deliberate architecture difference (adam's
//! targets are self-hosted Docker/Fly/SSH, not a Vercel account login), not a
//! gap. 4 new tests port the remaining cases: "deploys an already-linked
//! project without asking anything" ↔
//! `tests::deploys_an_already_linked_directory_interactively_without_asking_anything`;
//! "logs in, links, and deploys from an unlinked directory" ↔
//! `tests::logs_in_links_and_deploys_from_an_unlinked_directory`; "cancels
//! before project selection when Vercel login is cancelled" ↔
//! `tests::cancels_before_provisioning_when_the_cli_install_is_cancelled`
//! (adam has no separate Vercel login step, so the closest equivalent
//! cancellation point is the CLI install that stands in for it); "installs
//! the missing CLI and logs in before deploying an already-linked project" ↔
//! `tests::installs_the_missing_cli_and_deploys_an_already_linked_project`.
//! The last two needed [`DeployFlowDeps::install_cli`], a seam threaded into
//! the flow's one [`run_install_cli_flow`] call (previously hardcoded to real
//! defaults with no signal), which also fixed a bug: a caller's cancellation
//! signal was never forwarded into the CLI-install sub-flow, so it could never
//! observe an abort. eve re-runs its login flow after a successful CLI
//! install; adam does not re-run `preflight` afterward, which is fine because
//! `run_install_cli_flow`'s own re-probe after install already confirms the
//! binary now resolves, subsuming eve's re-check (adam has no separate
//! account-login step for it to re-verify).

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
use super::install_cli::{
    InstallCliDeps, InstallCliOptions, InstallCliResult, run_install_cli_flow,
};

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
    /// Injected for the CLI-install sub-flow the `ToolMissing { tool: "adam" }`
    /// branch runs, so tests can drive it deterministically.
    pub install_cli: InstallCliDeps,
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
            install_cli: InstallCliDeps::default(),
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
                let mut install_options =
                    InstallCliOptions::new(app_root.clone(), Arc::clone(&prompter))
                        .with_deps(deps.install_cli.clone());
                install_options.signal = signal.clone();
                let install = run_install_cli_flow(install_options).await?;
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

    /// "refuses an unlinked non-interactive run before any effect"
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

    /// "blocks a local ChatGPT subscription model before Vercel effects"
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

    /// "deploys headlessly when linked, passing the non-interactive vercel flags"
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

    /// "does not deploy when login is unavailable" (half of "does not deploy
    /// when login is %s"; the `failed` half has no distinct adam preflight
    /// variant — see this module's doc comment)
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

    /// "deploys an already-linked project without asking anything"
    #[tokio::test]
    async fn deploys_an_already_linked_directory_interactively_without_asking_anything() {
        let dir = linked_dir();
        let result = run_deploy_flow(
            DeployFlowOptions::new(dir.path(), Arc::new(HeadlessPrompter::stdout()))
                .interactive(true)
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

    /// A prompter that always answers a question's own recommended value
    /// (mirrors [`crate::ask`]'s prefill: [`Prompter::text`] returns
    /// `default_value`, [`Prompter::select`] returns `initial_value`), so an
    /// unlinked target's driver questions (e.g. Docker's image tag and port)
    /// resolve deterministically without scripting an answer per question.
    #[derive(Default)]
    struct RecommendedPrompter {
        log: RecordingLog,
    }

    #[derive(Default)]
    struct RecordingLog;

    impl crate::prompter::PrompterLog for RecordingLog {
        fn message(&self, _text: &str) {}
        fn info(&self, _text: &str) {}
        fn success(&self, _text: &str) {}
        fn warning(&self, _text: &str) {}
        fn error(&self, _text: &str) {}
        fn command_output(&self, _text: &str) {}
    }

    #[async_trait::async_trait]
    impl Prompter for RecommendedPrompter {
        async fn text(&self, opts: crate::prompter::TextOptions) -> SetupResult<String> {
            Ok(opts.default_value.unwrap_or_default())
        }

        async fn password(&self, _opts: crate::prompter::PasswordOptions) -> SetupResult<String> {
            Ok(String::new())
        }

        async fn select(&self, opts: crate::prompter::SingleSelectOptions) -> SetupResult<String> {
            Ok(opts.initial_value.unwrap_or_default())
        }

        async fn select_many(
            &self,
            _opts: crate::prompter::MultiSelectOptions,
        ) -> SetupResult<Vec<String>> {
            Ok(Vec::new())
        }

        fn note(&self, _message: &str, _title: Option<&str>, _tone: crate::prompter::NoteTone) {}
        fn intro(&self, _title: &str, _subtitle: Option<&str>) {}
        fn outro(&self, _message: &str) {}

        fn log(&self) -> &dyn crate::prompter::PrompterLog {
            &self.log
        }
    }

    /// "logs in, links, and deploys from an unlinked directory"
    #[tokio::test]
    async fn logs_in_links_and_deploys_from_an_unlinked_directory() {
        let dir = tempfile::tempdir().expect("tempdir");
        let production_url = "https://agent.example".to_string();
        let deps = flow_deps(
            DeployResolution::Unresolved,
            DeployOutcome {
                deployed: true,
                production_url: Some(production_url.clone()),
                detail: None,
            },
        );
        let result = run_deploy_flow(
            DeployFlowOptions::new(dir.path(), Arc::new(RecommendedPrompter::default()))
                .interactive(true)
                .with_deps(deps),
        )
        .await
        .expect("flow");
        assert_eq!(
            result,
            DeployFlowResult::Deployed {
                production_url: Some(production_url)
            }
        );
        let link = crate::deploy::read_deploy_link(dir.path())
            .expect("read link")
            .expect("linked");
        assert_eq!(link.target, DeployTargetKind::Docker);
    }

    /// "cancels before project selection when Vercel login is cancelled"
    /// (adam has no separate Vercel login step; the closest equivalent
    /// cancellation point is the CLI install that stands in for it — see this
    /// module's doc comment)
    #[tokio::test]
    async fn cancels_before_provisioning_when_the_cli_install_is_cancelled() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (signal, aborter) = Signal::new();
        let mut deps = flow_deps(DeployResolution::Unresolved, DeployOutcome::default());
        deps.preflight = Arc::new(|_kind, _root| {
            Box::pin(async {
                DeployPreflight::ToolMissing {
                    tool: "adam".to_string(),
                    command: "cargo install adam-cli --locked".to_string(),
                }
            })
        });
        deps.install_cli = InstallCliDeps {
            probe: Arc::new(|| Box::pin(async { false })),
            install: Arc::new(move |_root, _upgrade| {
                let aborter = aborter.clone();
                Box::pin(async move {
                    aborter.abort();
                    (false, Vec::new())
                })
            }),
        };
        // Never invoked: the flow must return `Cancelled` before it builds
        // the provisioning/link/deploy box chain.
        deps.resolve_provisioning = ResolveProvisioningDeps {
            detect_deploy_resolution: Arc::new(|_root| {
                panic!("resolve_provisioning must not run once the CLI install is cancelled")
            }),
            target_ready: Arc::new(|_kind, _root| {
                panic!("resolve_provisioning must not run once the CLI install is cancelled")
            }),
        };
        deps.link_project = LinkProjectDeps {
            write_deploy_link: Arc::new(|_root, _link| {
                panic!("link_project must not run once the CLI install is cancelled")
            }),
            detect_deploy_resolution: Arc::new(|_root| {
                panic!("link_project must not run once the CLI install is cancelled")
            }),
        };
        deps.deploy_project = DeployProjectDeps {
            deploy: Arc::new(|_link, _root, _headless| {
                panic!("deploy_project must not run once the CLI install is cancelled")
            }),
            ..deps.deploy_project.clone()
        };

        let mut options = DeployFlowOptions::new(dir.path(), Arc::new(HeadlessPrompter::stdout()))
            .interactive(true)
            .with_deps(deps);
        options.signal = signal;
        let result = run_deploy_flow(options).await.expect("flow");
        assert_eq!(result, DeployFlowResult::Cancelled);
    }

    /// "installs the missing CLI and logs in before deploying an already-linked project"
    #[tokio::test]
    async fn installs_the_missing_cli_and_deploys_an_already_linked_project() {
        let dir = linked_dir();
        let production_url = "https://agent.example".to_string();
        let mut deps = flow_deps(
            DeployResolution::Linked {
                target: DeployTargetKind::Docker,
                name: "agent".to_string(),
            },
            DeployOutcome {
                deployed: true,
                production_url: Some(production_url.clone()),
                detail: None,
            },
        );
        deps.preflight = Arc::new(|_kind, _root| {
            Box::pin(async {
                DeployPreflight::ToolMissing {
                    tool: "adam".to_string(),
                    command: "cargo install adam-cli --locked".to_string(),
                }
            })
        });
        let probes = Arc::new(std::sync::Mutex::new(vec![false, true].into_iter()));
        deps.install_cli = InstallCliDeps {
            probe: Arc::new(move || {
                let next = probes.lock().expect("lock").next().unwrap_or(true);
                Box::pin(async move { next })
            }),
            install: Arc::new(|_root, _upgrade| Box::pin(async { (true, Vec::new()) })),
        };

        let result = run_deploy_flow(
            DeployFlowOptions::new(dir.path(), Arc::new(HeadlessPrompter::stdout()))
                .interactive(true)
                .with_deps(deps),
        )
        .await
        .expect("flow");
        assert_eq!(
            result,
            DeployFlowResult::Deployed {
                production_url: Some(production_url)
            }
        );
    }
}
