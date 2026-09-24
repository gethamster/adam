//! THE LINK BOX (eve `setup/boxes/link-project.ts`).
//!
//! Executes the resolved deploy plan after scaffolding, once the project
//! directory exists. Gather prompts for nothing: the target decision was made
//! in the resolve-provisioning box. The plan is authoritative — the box always
//! re-writes `adam.toml [deploy]` to the planned target so a stale or
//! mismatched link cannot silently win. Re-linking the same identity is
//! idempotent. The resolution read back from the link record lands in
//! `state.project`.
//!
//! eve threads a `headless` flag into `linkProject`'s Vercel-CLI-backed deps so a headless run
//! skips an interactive `vercel link` prompt; adam's deps ([`LinkProjectDeps`]) are pure
//! `adam.toml` file reads and writes with no interactive CLI to suppress, so `headless` on
//! [`LinkProjectOptions`] is never threaded into them. eve `link-project.test.ts` "passes
//! headless mode into project linking" is adapted: there is no CLI-prompt mode to assert on.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;

use crate::deploy::{
    DeployConfig, DeployLink, DeployResolution, merge_deploy_resolution, write_deploy_link,
};
use crate::prompter::Prompter;
use crate::state::{ResolvedDeployTarget, SetupState, require_project_path};
use crate::step::{GatherCtx, PerformCtx, SetupBox};
use crate::{SetupError, SetupResult};

/// Reads and writes the box needs, injected for tests (eve `LinkProjectDeps`).
#[derive(Clone)]
pub struct LinkProjectDeps {
    pub write_deploy_link: Arc<dyn Fn(PathBuf, DeployLink) -> SetupResult<()> + Send + Sync>,
    pub detect_deploy_resolution: Arc<
        dyn Fn(PathBuf) -> futures::future::BoxFuture<'static, SetupResult<DeployResolution>>
            + Send
            + Sync,
    >,
}

impl std::fmt::Debug for LinkProjectDeps {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("LinkProjectDeps")
    }
}

impl Default for LinkProjectDeps {
    fn default() -> Self {
        Self {
            write_deploy_link: Arc::new(|root: PathBuf, link: DeployLink| {
                write_deploy_link(&root, &link)
            }),
            detect_deploy_resolution: Arc::new(|root: PathBuf| {
                Box::pin(async move {
                    crate::project_resolution::detect_deploy_resolution(
                        &root,
                        &crate::project_resolution::DeployOperationOptions::default(),
                    )
                    .await
                })
            }),
        }
    }
}

/// Composition-time options for the box.
pub struct LinkProjectOptions {
    /// Streams link progress.
    pub prompter: Arc<dyn Prompter>,
    /// The target's settings, resolved by the provisioning box.
    pub config: DeployConfig,
    /// Headless runs must not ask follow-up questions after the plan is fixed.
    pub headless: bool,
    pub deps: LinkProjectDeps,
}

impl LinkProjectOptions {
    pub fn new(prompter: Arc<dyn Prompter>) -> Self {
        Self {
            prompter,
            config: DeployConfig::default(),
            headless: false,
            deps: LinkProjectDeps::default(),
        }
    }

    #[must_use]
    pub fn with_config(mut self, config: DeployConfig) -> Self {
        self.config = config;
        self
    }

    #[must_use]
    pub fn headless(mut self, headless: bool) -> Self {
        self.headless = headless;
        self
    }

    #[must_use]
    pub fn with_deps(mut self, deps: LinkProjectDeps) -> Self {
        self.deps = deps;
        self
    }
}

/// The box.
pub struct LinkProject {
    options: LinkProjectOptions,
}

/// Builds the link box.
pub fn link_project(options: LinkProjectOptions) -> LinkProject {
    LinkProject { options }
}

#[async_trait]
impl SetupBox<SetupState, (), DeployResolution> for LinkProject {
    fn id(&self) -> &str {
        "link-project"
    }

    fn should_run(&self, state: &SetupState) -> bool {
        state.deploy_target != ResolvedDeployTarget::None
    }

    async fn gather(&self, _ctx: GatherCtx<'_, SetupState, ()>) -> SetupResult<()> {
        Ok(())
    }

    async fn perform(&self, ctx: PerformCtx<'_, SetupState, ()>) -> SetupResult<DeployResolution> {
        let state = ctx.state;
        let (Some(target), Some(name)) = (state.deploy_target.target(), state.deploy_target.name())
        else {
            return Ok(DeployResolution::Unresolved);
        };
        let project_root = Path::new(require_project_path(state)?).to_path_buf();
        let link = DeployLink {
            target,
            name: name.to_string(),
            config: self.options.config.clone(),
        };
        ctx.sink.write(&format!(
            "Binding this directory to the {} target \"{name}\" in adam.toml.",
            target.label()
        ));
        (self.options.deps.write_deploy_link)(project_root.clone(), link)?;
        ctx.signal.throw_if_aborted()?;

        let resolution = (self.options.deps.detect_deploy_resolution)(project_root).await?;
        if matches!(resolution, DeployResolution::Unresolved) {
            return Err(SetupError::message(
                "Wrote the link, but could not resolve the deploy target back from adam.toml [deploy].",
            ));
        }
        if resolution.name() != Some(name) {
            return Err(SetupError::message(format!(
                "The linked deployment does not match the selected one: expected {name}, found {}.",
                resolution.name().unwrap_or("nothing")
            )));
        }
        Ok(resolution)
    }

    fn apply(&self, mut state: SetupState, payload: DeployResolution) -> SetupState {
        state.project = merge_deploy_resolution(state.project, payload);
        state
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::deploy::DeployTargetKind;
    use crate::prompter::HeadlessPrompter;
    use crate::state::{DeployTargetIdentity, ResolvedProjectPath};
    use crate::step::{NullSink, RecordingSink, Signal};

    fn state(target: ResolvedDeployTarget, path: &str) -> SetupState {
        SetupState {
            agent_name: "agent".to_string(),
            deploy_target: target,
            project_path: ResolvedProjectPath::Resolved {
                in_place: true,
                path: path.to_string(),
            },
            ..SetupState::default()
        }
    }

    #[test]
    fn skips_itself_without_a_plan() {
        let setup_box = link_project(LinkProjectOptions::new(
            Arc::new(HeadlessPrompter::stdout()),
        ));
        assert!(!setup_box.should_run(&SetupState::default()));
        assert!(setup_box.should_run(&state(
            ResolvedDeployTarget::New {
                target: DeployTargetKind::Docker,
                name: "agent".to_string()
            },
            "."
        )));
    }

    #[tokio::test]
    async fn writes_the_deploy_table_and_reads_it_back() {
        let dir = tempfile::tempdir().expect("tempdir");
        let setup_box = link_project(
            LinkProjectOptions::new(Arc::new(HeadlessPrompter::stdout()))
                .with_config(crate::deploy::docker::DockerDriver::default_config("agent")),
        );
        let state = state(
            ResolvedDeployTarget::New {
                target: DeployTargetKind::Docker,
                name: "agent".to_string(),
            },
            &dir.path().display().to_string(),
        );
        let sink = RecordingSink::new();
        let signal = Signal::none();
        let resolution = setup_box
            .perform(PerformCtx {
                state: &state,
                input: &(),
                sink: &sink,
                signal: &signal,
            })
            .await
            .expect("perform");
        assert_eq!(
            resolution,
            DeployResolution::Linked {
                target: DeployTargetKind::Docker,
                name: "agent".to_string()
            }
        );
        let text = std::fs::read_to_string(dir.path().join("adam.toml")).expect("read");
        assert!(text.contains("[deploy]"));
        assert!(text.contains("target = \"docker\""));
        assert!(sink.lines().iter().any(|line| line.contains("Docker")));
    }

    #[tokio::test]
    async fn re_linking_the_same_identity_is_idempotent() {
        let dir = tempfile::tempdir().expect("tempdir");
        let setup_box = link_project(LinkProjectOptions::new(
            Arc::new(HeadlessPrompter::stdout()),
        ));
        let state = state(
            ResolvedDeployTarget::Existing {
                target: DeployTargetKind::Systemd,
                identity: DeployTargetIdentity {
                    id: "agent".to_string(),
                    name: "agent".to_string(),
                },
            },
            &dir.path().display().to_string(),
        );
        let signal = Signal::none();
        for _ in 0..2 {
            setup_box
                .perform(PerformCtx {
                    state: &state,
                    input: &(),
                    sink: &NullSink,
                    signal: &signal,
                })
                .await
                .expect("perform");
        }
        let text = std::fs::read_to_string(dir.path().join("adam.toml")).expect("read");
        assert_eq!(text.matches("[deploy]").count(), 1);
    }

    /// eve `link-project.test.ts` "re-links to the planned project even when a different link
    /// already exists": the plan is authoritative, so a stale link from a prior run must not win.
    #[tokio::test]
    async fn re_links_to_the_planned_project_even_when_a_different_link_already_exists() {
        let dir = tempfile::tempdir().expect("tempdir");
        let setup_box_a = link_project(LinkProjectOptions::new(Arc::new(
            HeadlessPrompter::stdout(),
        )));
        let state_a = state(
            ResolvedDeployTarget::Existing {
                target: DeployTargetKind::Systemd,
                identity: DeployTargetIdentity {
                    id: "agent-a".to_string(),
                    name: "agent-a".to_string(),
                },
            },
            &dir.path().display().to_string(),
        );
        setup_box_a
            .perform(PerformCtx {
                state: &state_a,
                input: &(),
                sink: &NullSink,
                signal: &Signal::none(),
            })
            .await
            .expect("perform a");

        let setup_box_b = link_project(
            LinkProjectOptions::new(Arc::new(HeadlessPrompter::stdout())).with_config(
                crate::deploy::docker::DockerDriver::default_config("agent-b"),
            ),
        );
        let state_b = state(
            ResolvedDeployTarget::New {
                target: DeployTargetKind::Docker,
                name: "agent-b".to_string(),
            },
            &dir.path().display().to_string(),
        );
        let resolution = setup_box_b
            .perform(PerformCtx {
                state: &state_b,
                input: &(),
                sink: &NullSink,
                signal: &Signal::none(),
            })
            .await
            .expect("perform b");

        assert_eq!(
            resolution,
            DeployResolution::Linked {
                target: DeployTargetKind::Docker,
                name: "agent-b".to_string()
            }
        );
        let text = std::fs::read_to_string(dir.path().join("adam.toml")).expect("read");
        assert_eq!(text.matches("[deploy]").count(), 1);
        assert!(text.contains("target = \"docker\""));
        assert!(text.contains("agent-b"));
        assert!(!text.contains("agent-a"));
    }

    /// eve `link-project.test.ts` "throws when linkProject does not complete": a failure to
    /// write the link must propagate as a perform error, not a silently unresolved link.
    #[tokio::test]
    async fn propagates_an_error_when_write_deploy_link_fails() {
        let dir = tempfile::tempdir().expect("tempdir");
        let deps = LinkProjectDeps {
            write_deploy_link: Arc::new(|_root, _link| {
                Err(SetupError::message("adam.toml is not writable."))
            }),
            ..LinkProjectDeps::default()
        };
        let setup_box = link_project(
            LinkProjectOptions::new(Arc::new(HeadlessPrompter::stdout())).with_deps(deps),
        );
        let state = state(
            ResolvedDeployTarget::New {
                target: DeployTargetKind::Docker,
                name: "agent".to_string(),
            },
            &dir.path().display().to_string(),
        );
        let signal = Signal::none();
        let error = setup_box
            .perform(PerformCtx {
                state: &state,
                input: &(),
                sink: &NullSink,
                signal: &signal,
            })
            .await
            .expect_err("write failure");
        assert!(error.to_string().contains("not writable"));
    }

    #[tokio::test]
    async fn refuses_when_the_link_reads_back_as_another_deployment() {
        let dir = tempfile::tempdir().expect("tempdir");
        let deps = LinkProjectDeps {
            detect_deploy_resolution: Arc::new(|_root| {
                Box::pin(async {
                    Ok(DeployResolution::Linked {
                        target: DeployTargetKind::Docker,
                        name: "other".to_string(),
                    })
                })
            }),
            ..LinkProjectDeps::default()
        };
        let setup_box = link_project(
            LinkProjectOptions::new(Arc::new(HeadlessPrompter::stdout())).with_deps(deps),
        );
        let state = state(
            ResolvedDeployTarget::New {
                target: DeployTargetKind::Docker,
                name: "agent".to_string(),
            },
            &dir.path().display().to_string(),
        );
        let signal = Signal::none();
        let error = setup_box
            .perform(PerformCtx {
                state: &state,
                input: &(),
                sink: &NullSink,
                signal: &signal,
            })
            .await
            .expect_err("mismatch");
        assert!(error.to_string().contains("does not match"));
    }

    #[tokio::test]
    async fn refuses_when_the_link_cannot_be_read_back() {
        let dir = tempfile::tempdir().expect("tempdir");
        let deps = LinkProjectDeps {
            detect_deploy_resolution: Arc::new(|_root| {
                Box::pin(async { Ok(DeployResolution::Unresolved) })
            }),
            ..LinkProjectDeps::default()
        };
        let setup_box = link_project(
            LinkProjectOptions::new(Arc::new(HeadlessPrompter::stdout())).with_deps(deps),
        );
        let state = state(
            ResolvedDeployTarget::New {
                target: DeployTargetKind::Docker,
                name: "agent".to_string(),
            },
            &dir.path().display().to_string(),
        );
        let signal = Signal::none();
        let error = setup_box
            .perform(PerformCtx {
                state: &state,
                input: &(),
                sink: &NullSink,
                signal: &signal,
            })
            .await
            .expect_err("unresolved");
        assert!(error.to_string().contains("could not resolve"));
    }

    #[test]
    fn apply_merges_the_resolution() {
        let setup_box = link_project(LinkProjectOptions::new(
            Arc::new(HeadlessPrompter::stdout()),
        ));
        let state = setup_box.apply(
            SetupState::default(),
            DeployResolution::Linked {
                target: DeployTargetKind::Fly,
                name: "agent".to_string(),
            },
        );
        assert_eq!(state.project.name(), Some("agent"));
    }
}
