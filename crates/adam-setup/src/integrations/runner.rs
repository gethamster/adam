//! Runs one built-in integration setup flow (eve
//! `setup/integrations/runner.ts`).
//!
//! eve gathers the Vercel authentication status and the linked project in
//! parallel before folding them into [`IntegrationSetupEnvironment`]. adam
//! collapses both probes into one:
//! [`crate::project_resolution::detect_deploy_resolution`] reads
//! `adam.toml [deploy]` and (when a probe is supplied) asks the target for its
//! live URL. A [`SetupError::Cancelled`] still propagates so the caller can
//! fold the whole run into a cancelled wizard; any other error becomes
//! [`DeployUnavailableReason::DetectionFailed`] so integration setup still
//! starts (eve never lets an auth probe abort the picker either).

use std::path::PathBuf;
use std::sync::Arc;

use crate::SetupResult;
use crate::ask::{SharedAsker, interactive_asker};
use crate::deploy::DeployResolution;
use crate::error::SetupError;
use crate::project_resolution::{DeployOperationOptions, detect_deploy_resolution};
use crate::prompter::Prompter;
use crate::step::Signal;

use super::registry::setup_integration;
use super::shared::environment::{
    DeployUnavailableReason, IntegrationSetupEnvironment, describe_integration_setup_environment,
    integration_setup_environment,
};
use super::shared::prerequisite::require_command;
use super::shared::ui::{BeginExternalAction, CreateSetupContextsInput, create_setup_contexts};
use super::types::{BoxFuture, IntegrationSetupResult, ResolveDeployTarget};

/// Inputs shared by every registry-owned integration setup flow (eve
/// `RunIntegrationSetupOptions`).
pub struct RunIntegrationSetupOptions {
    /// Selected agent project where authored files are changed.
    pub app_root: PathBuf,
    /// Project root for shared dependencies and environment files.
    pub project_root: Option<PathBuf>,
    pub prompter: Arc<dyn Prompter>,
    /// Defaults to the interactive adapter; agent drivers inject an
    /// answer-backed asker.
    pub asker: Option<SharedAsker>,
    pub signal: Signal,
    pub force: bool,
    pub begin_external_action: Option<BeginExternalAction>,
    pub resolve_deploy_target: Option<ResolveDeployTarget>,
}

impl RunIntegrationSetupOptions {
    pub fn new(app_root: PathBuf, prompter: Arc<dyn Prompter>) -> Self {
        Self {
            app_root,
            project_root: None,
            prompter,
            asker: None,
            signal: Signal::none(),
            force: false,
            begin_external_action: None,
            resolve_deploy_target: None,
        }
    }
}

/// Effects shared by the built-in integration setup runner (eve
/// `IntegrationSetupRunnerDeps`).
pub struct IntegrationSetupRunnerDeps {
    pub detect_deploy_resolution: Arc<
        dyn Fn(PathBuf, Signal) -> BoxFuture<'static, SetupResult<DeployResolution>> + Send + Sync,
    >,
}

impl Default for IntegrationSetupRunnerDeps {
    fn default() -> Self {
        Self {
            detect_deploy_resolution: Arc::new(|project_root, signal| {
                Box::pin(async move {
                    detect_deploy_resolution(
                        &project_root,
                        &DeployOperationOptions {
                            signal,
                            ..DeployOperationOptions::default()
                        },
                    )
                    .await
                })
            }),
        }
    }
}

/// Runs one built-in integration setup flow selected by its registry setup
/// name (eve `runIntegrationSetup`).
pub async fn run_integration_setup(
    kind: &str,
    options: RunIntegrationSetupOptions,
    deps: &IntegrationSetupRunnerDeps,
) -> SetupResult<IntegrationSetupResult> {
    let integration = setup_integration(kind)?;
    let project_root = options
        .project_root
        .clone()
        .unwrap_or_else(|| options.app_root.clone());
    options
        .prompter
        .intro(&format!("Set up {}", integration.label), integration.hint);
    options.prompter.log().message("Checking deploy target...");

    let environment =
        match (deps.detect_deploy_resolution)(project_root.clone(), options.signal.clone()).await {
            Ok(resolution) => integration_setup_environment(resolution),
            Err(SetupError::Cancelled) => return Err(SetupError::Cancelled),
            Err(error) => IntegrationSetupEnvironment::unavailable(
                DeployUnavailableReason::DetectionFailed(error.to_string()),
            ),
        };
    options.prompter.log().info(
        &integration
            .describe_environment(&environment)
            .unwrap_or_else(|| describe_integration_setup_environment(&environment)),
    );

    let asker = options
        .asker
        .unwrap_or_else(|| interactive_asker(Arc::clone(&options.prompter)));
    // Reuses `deps.detect_deploy_resolution` — the same seam that built `environment` above —
    // instead of an independent `adam.toml [deploy]` reader, so an injected test double (or a
    // real deployed target's live-probed URL) is what `prepare`/`apply` see too, not just the
    // environment banner. `Unresolved` becomes the same "link first" prerequisite eve's
    // `resolveIntegrationVercelProject` throws for no linked project.
    let resolve_deploy_target = options.resolve_deploy_target.unwrap_or_else(|| {
        let project_root = project_root.clone();
        let signal = options.signal.clone();
        let detect_deploy_resolution = Arc::clone(&deps.detect_deploy_resolution);
        Arc::new(move |integration: String| {
            let project_root = project_root.clone();
            let signal = signal.clone();
            let detect_deploy_resolution = Arc::clone(&detect_deploy_resolution);
            Box::pin(async move {
                match detect_deploy_resolution(project_root, signal).await? {
                    DeployResolution::Unresolved => require_command(
                        "deploy-target-link",
                        format!(
                            "{integration} setup requires a linked deploy target. Run `adam link`, then retry."
                        ),
                        "adam link",
                    ),
                    resolution => Ok(resolution),
                }
            }) as BoxFuture<'static, SetupResult<DeployResolution>>
        })
    });

    let contexts = create_setup_contexts(CreateSetupContextsInput {
        app_root: options.app_root,
        project_root: Some(project_root),
        asker,
        environment,
        prompter: options.prompter,
        resolve_deploy_target,
        signal: options.signal,
        force: options.force,
        begin_external_action: options.begin_external_action,
    });
    integration.run(contexts).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::prompter::PlainPrompter;

    #[tokio::test]
    async fn checks_the_deploy_target_before_running_the_integration() {
        let (plain, out) = PlainPrompter::scripted::<_, String>([]);
        let app_root = tempfile::tempdir().expect("tempdir").keep();
        // The web setup scaffolds the Web Chat client into the project's cargo workspace.
        std::fs::write(
            app_root.join("Cargo.toml"),
            "[package]\nname = \"agent\"\nversion = \"0.1.0\"\n",
        )
        .expect("manifest");
        let options = RunIntegrationSetupOptions::new(app_root, Arc::new(plain));
        let deps = IntegrationSetupRunnerDeps {
            detect_deploy_resolution: Arc::new(|_root, _signal| {
                Box::pin(async { Ok(DeployResolution::Unresolved) })
            }),
        };
        let result = run_integration_setup("web", options, &deps).await;
        assert!(result.is_ok(), "web setup should run: {result:?}");
        assert!(out.contents().contains("Checking deploy target"));
    }

    #[tokio::test]
    async fn rejects_an_unknown_integration_before_probing_deploy() {
        let (plain, _out) = PlainPrompter::scripted::<_, String>([]);
        let options = RunIntegrationSetupOptions::new("/project".into(), Arc::new(plain));
        let deps = IntegrationSetupRunnerDeps {
            detect_deploy_resolution: Arc::new(|_root, _signal| {
                Box::pin(async { unreachable!("should not probe for an unknown integration") })
            }),
        };
        let error = run_integration_setup("unknown", options, &deps)
            .await
            .expect_err("unknown integration rejected");
        assert!(error.to_string().contains("not available"));
    }

    #[tokio::test]
    async fn downgrades_a_detection_failure_instead_of_aborting() {
        let (plain, out) = PlainPrompter::scripted::<_, String>([]);
        let app_root = tempfile::tempdir().expect("tempdir").keep();
        // The web setup scaffolds the Web Chat client into the project's cargo workspace.
        std::fs::write(
            app_root.join("Cargo.toml"),
            "[package]\nname = \"agent\"\nversion = \"0.1.0\"\n",
        )
        .expect("manifest");
        let options = RunIntegrationSetupOptions::new(app_root, Arc::new(plain));
        let deps = IntegrationSetupRunnerDeps {
            detect_deploy_resolution: Arc::new(|_root, _signal| {
                Box::pin(async { Err(SetupError::message("boom")) })
            }),
        };
        let result = run_integration_setup("web", options, &deps).await;
        assert!(
            result.is_ok(),
            "a detection failure should not abort setup: {result:?}"
        );
        assert!(out.contents().contains("boom"));
    }

    #[tokio::test]
    async fn propagates_cancellation_from_deploy_detection() {
        let (plain, _out) = PlainPrompter::scripted::<_, String>([]);
        let options = RunIntegrationSetupOptions::new("/project".into(), Arc::new(plain));
        let deps = IntegrationSetupRunnerDeps {
            detect_deploy_resolution: Arc::new(|_root, _signal| {
                Box::pin(async { Err(SetupError::Cancelled) })
            }),
        };
        let error = run_integration_setup("web", options, &deps)
            .await
            .expect_err("cancellation propagates");
        assert!(error.is_cancellation());
    }
}
