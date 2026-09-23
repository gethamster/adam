//! Web Chat integration setup (eve `setup/integrations/web/setup.ts`).
//!
//! eve delegates to `ensureChannel({ kind: "web" })`, which scaffolds a
//! Next.js chat app next to the agent. adam's default effects delegate to the
//! same orchestrator, [`crate::scaffold::update::channels::ensure_channel`]
//! with [`ChannelKind::Adam`] (eve's `"web"`): it writes the Rust/WASM Web
//! Chat client crate under `web/`, registers it as a member of the project's
//! cargo `[workspace]`, and pins the toolchain the way eve pins the Node
//! engine. No `agent/channels/*.rs` file is written, because adam's framework
//! already defaults `channels/eve` (see that module's docs).
//!
//! eve passes `skipDependencyMutation: true` because its `channel/web`
//! registry item already installed the Next.js app's files and packages. adam
//! has no registry item delivering `web/`, so this setup writes the client
//! crate itself.

use std::path::Path;

use async_trait::async_trait;

use crate::SetupResult;
use crate::integrations::shared::scaffold::report_overwritten_files;
use crate::integrations::types::SetupIntegration;
use crate::integrations::types::{
    SetupApplyContext, SetupPrepareContext, define_setup_integration,
};
use crate::package_manager::{DetectedPackageManager, detect_package_manager};
use crate::registry_setup::protocol::RegistrySetupCompletion;
use crate::scaffold::update::channels::{
    ChannelMutationAction, ChannelMutationResult, EnsureChannelOptions, SlackChannelRenderInput,
    SlackCredentials, ensure_channel,
};
use crate::state::ChannelKind;
use crate::toolchain::{RustToolchainOverride, format_rust_version_override_warning};

/// Effects `prepare_web_setup`/`apply_web_setup` depend on (eve `WebSetupDeps`).
#[async_trait]
pub trait WebSetupDeps: Send + Sync {
    async fn detect_package_manager(&self, app_root: &Path) -> DetectedPackageManager;

    async fn ensure_web_channel(
        &self,
        project_root: &Path,
        force: bool,
    ) -> SetupResult<EnsureWebChannelResult>;
}

/// The default effects: adam's own package-manager detection and the shared
/// channel scaffolder.
pub struct DefaultWebSetupDeps;

/// `ensure_channel` only calls its Slack renderer for a Slack channel.
fn no_slack_render(_input: &SlackChannelRenderInput) -> SetupResult<String> {
    Err(crate::SetupError::message(
        "The Web Chat setup never renders a Slack channel.",
    ))
}

#[async_trait]
impl WebSetupDeps for DefaultWebSetupDeps {
    async fn detect_package_manager(&self, app_root: &Path) -> DetectedPackageManager {
        detect_package_manager(app_root).await
    }

    async fn ensure_web_channel(
        &self,
        project_root: &Path,
        force: bool,
    ) -> SetupResult<EnsureWebChannelResult> {
        let result = ensure_channel(EnsureChannelOptions {
            project_root,
            environment_root: None,
            kind: ChannelKind::Adam,
            workspace_probe_directory: None,
            force,
            slack_credentials: SlackCredentials::default(),
            slack_connector_slug: None,
            adam_version: None,
            skip_dependency_mutation: false,
            render_slack_channel: no_slack_render,
        })
        .await?;
        let ChannelMutationResult::Adam(result) = result else {
            return Err(crate::SetupError::message(
                "ensure_channel returned a non-Web Chat result for the Web Chat channel.",
            ));
        };
        Ok(EnsureWebChannelResult {
            action: match result.action {
                ChannelMutationAction::Created => EnsureWebChannelAction::Created,
                ChannelMutationAction::Overwritten => EnsureWebChannelAction::Overwritten,
                ChannelMutationAction::Skipped => EnsureWebChannelAction::Skipped,
            },
            files_overwritten: result
                .files_overwritten
                .iter()
                .map(|path| path.display().to_string())
                .collect(),
            rust_version_override: result.rust_version_override,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnsureWebChannelAction {
    Created,
    Overwritten,
    Skipped,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnsureWebChannelResult {
    pub action: EnsureWebChannelAction,
    pub files_overwritten: Vec<String>,
    /// eve `nodeEngineOverride`: the toolchain pin the scaffold replaced.
    pub rust_version_override: Option<RustToolchainOverride>,
}

/// What `prepare_web_setup` decided (eve `WebSetupPlan`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WebSetupPlan {
    pub package_manager: crate::package_manager::PackageManagerKind,
    /// Whether the agent has a resolved deploy target this setup can wire up (eve
    /// `environment.vercel.kind === "available"`).
    pub configure_deploy_services: bool,
}

/// eve `prepareWebSetup`.
pub async fn prepare_web_setup(
    context: &SetupPrepareContext,
    deps: &dyn WebSetupDeps,
) -> SetupResult<WebSetupPlan> {
    let detected = deps.detect_package_manager(&context.app_root).await;
    Ok(WebSetupPlan {
        package_manager: detected.kind,
        configure_deploy_services: matches!(
            context.environment,
            crate::integrations::shared::environment::IntegrationSetupEnvironment::Available { .. }
        ),
    })
}

/// eve `applyWebSetup`.
pub async fn apply_web_setup(
    plan: WebSetupPlan,
    context: &SetupApplyContext,
    deps: &dyn WebSetupDeps,
) -> SetupResult<RegistrySetupCompletion> {
    context
        .presenter
        .log()
        .message("Scaffolding Web Chat channel files...");
    let result = deps
        .ensure_web_channel(&context.app_root, context.force)
        .await?;
    report_overwritten_files(context.presenter.log(), &result.files_overwritten);
    if result.action != EnsureWebChannelAction::Skipped
        && let Some(override_value) = &result.rust_version_override
    {
        context
            .presenter
            .log()
            .warning(&format_rust_version_override_warning(override_value));
    }
    if result.action == EnsureWebChannelAction::Skipped {
        context
            .presenter
            .log()
            .info("Web Chat client detected (web/Cargo.toml). Skipping Web Chat scaffolding.");
        return Ok(RegistrySetupCompletion::default());
    }
    context.presenter.log().success("Scaffolded channel: web");
    // The deploy target's services are configured by `adam deploy` itself;
    // the plan only records whether one is available (eve's
    // `configureVercelServices`).
    let _ = plan.package_manager;
    let _ = plan.configure_deploy_services;
    Ok(RegistrySetupCompletion {
        facts: Vec::new(),
        deployment_required: true,
    })
}

/// eve `WEB_SETUP`.
pub fn web_setup() -> SetupIntegration {
    define_setup_integration::<WebSetupPlan, _, _, _, _>(
        "web",
        "Web Chat",
        Some("Browser-based chat interface"),
        None,
        |context| async move { prepare_web_setup(&context, &DefaultWebSetupDeps).await },
        |plan, context| async move { apply_web_setup(plan, &context, &DefaultWebSetupDeps).await },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ask::headless_asker;
    use crate::deploy::DeployResolution;
    use crate::integrations::shared::environment::IntegrationSetupEnvironment;
    use crate::integrations::shared::ui::{CreateSetupContextsInput, create_setup_contexts};
    use crate::integrations::types::IntegrationSetupResult;
    use crate::package_manager::{PackageManagerKind, PackageManagerSource};
    use crate::prompter::PlainPrompter;
    use crate::step::Signal;
    use std::sync::{Arc, Mutex};

    struct FakeDeps {
        package_manager: PackageManagerKind,
        ensure_result: Mutex<Option<SetupResult<EnsureWebChannelResult>>>,
        calls: Mutex<Vec<bool>>,
    }

    #[async_trait]
    impl WebSetupDeps for FakeDeps {
        async fn detect_package_manager(&self, _app_root: &Path) -> DetectedPackageManager {
            DetectedPackageManager {
                kind: self.package_manager,
                source: PackageManagerSource::Default,
                root: None,
            }
        }

        async fn ensure_web_channel(
            &self,
            _project_root: &Path,
            force: bool,
        ) -> SetupResult<EnsureWebChannelResult> {
            self.calls.lock().unwrap().push(force);
            self.ensure_result
                .lock()
                .unwrap()
                .take()
                .unwrap_or(Ok(EnsureWebChannelResult {
                    action: EnsureWebChannelAction::Created,
                    files_overwritten: Vec::new(),
                    rust_version_override: None,
                }))
        }
    }

    fn contexts(
        environment: IntegrationSetupEnvironment,
    ) -> crate::integrations::types::SetupContexts {
        let (plain, _out) = PlainPrompter::scripted::<_, String>([]);
        create_setup_contexts(CreateSetupContextsInput {
            app_root: "/project".into(),
            project_root: None,
            asker: headless_asker(),
            environment,
            prompter: Arc::new(plain),
            resolve_deploy_target: Arc::new(|_kind| {
                Box::pin(async { Ok(DeployResolution::Unresolved) })
            }),
            signal: Signal::none(),
            force: false,
            begin_external_action: None,
        })
    }

    #[tokio::test]
    async fn prepares_and_applies_without_semantic_questions() {
        let deps = FakeDeps {
            package_manager: PackageManagerKind::Cargo,
            ensure_result: Mutex::new(None),
            calls: Mutex::new(Vec::new()),
        };
        let contexts = contexts(IntegrationSetupEnvironment::unavailable(
            crate::integrations::shared::environment::DeployUnavailableReason::ForeignLink,
        ));
        let plan = prepare_web_setup(&contexts.prepare, &deps)
            .await
            .expect("prepares");
        assert!(!plan.configure_deploy_services);
        apply_web_setup(plan, &contexts.apply, &deps)
            .await
            .expect("applies");
        assert_eq!(deps.calls.lock().unwrap().as_slice(), &[false]);
    }

    #[tokio::test]
    async fn configures_deploy_services_when_a_target_is_available() {
        let deps = FakeDeps {
            package_manager: PackageManagerKind::Cargo,
            ensure_result: Mutex::new(None),
            calls: Mutex::new(Vec::new()),
        };
        let contexts = contexts(IntegrationSetupEnvironment::available(
            DeployResolution::Unresolved,
        ));
        let plan = prepare_web_setup(&contexts.prepare, &deps)
            .await
            .expect("prepares");
        assert!(plan.configure_deploy_services);
    }

    #[tokio::test]
    async fn reports_a_skip_without_a_deployment_required_fact() {
        let deps = FakeDeps {
            package_manager: PackageManagerKind::Cargo,
            ensure_result: Mutex::new(Some(Ok(EnsureWebChannelResult {
                action: EnsureWebChannelAction::Skipped,
                files_overwritten: Vec::new(),
                rust_version_override: None,
            }))),
            calls: Mutex::new(Vec::new()),
        };
        let contexts = contexts(IntegrationSetupEnvironment::available(
            DeployResolution::Unresolved,
        ));
        let plan = prepare_web_setup(&contexts.prepare, &deps)
            .await
            .expect("prepares");
        let completion = apply_web_setup(plan, &contexts.apply, &deps)
            .await
            .expect("applies");
        assert!(!completion.deployment_required);
    }

    #[tokio::test]
    async fn registers_with_the_expected_kind_and_label() {
        let integration = web_setup();
        assert_eq!(integration.kind, "web");
        assert_eq!(integration.label, "Web Chat");
    }

    #[tokio::test]
    async fn runs_end_to_end_through_the_default_deps() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(
            dir.path().join("Cargo.toml"),
            "[package]\nname = \"my-agent\"\nversion = \"0.1.0\"\nedition = \"2024\"\n",
        )
        .expect("write manifest");
        let integration = web_setup();
        let contexts = create_setup_contexts(CreateSetupContextsInput {
            app_root: dir.path().to_path_buf(),
            project_root: None,
            asker: headless_asker(),
            environment: IntegrationSetupEnvironment::available(DeployResolution::Unresolved),
            prompter: Arc::new(PlainPrompter::scripted::<_, String>([]).0),
            resolve_deploy_target: Arc::new(|_kind| {
                Box::pin(async { Ok(DeployResolution::Unresolved) })
            }),
            signal: Signal::none(),
            force: false,
            begin_external_action: None,
        });
        let result = integration.run(contexts).await.expect("runs");
        let IntegrationSetupResult::Done(completion) = result else {
            panic!("expected the setup to complete");
        };
        assert!(completion.deployment_required);
        // The real Web Chat client, not a placeholder module.
        assert!(dir.path().join("web/Cargo.toml").exists());
        assert!(dir.path().join("web/src/lib.rs").exists());
        assert!(!dir.path().join("agent/channels/web.rs").exists());
        let manifest = std::fs::read_to_string(dir.path().join("Cargo.toml")).expect("manifest");
        assert!(manifest.contains("[workspace]"), "{manifest}");
        assert!(manifest.contains("\"web\""), "{manifest}");
    }

    #[tokio::test]
    async fn warns_when_the_scaffold_overrides_the_toolchain_pin() {
        struct OverridingDeps;
        #[async_trait]
        impl WebSetupDeps for OverridingDeps {
            async fn detect_package_manager(&self, _app_root: &Path) -> DetectedPackageManager {
                DetectedPackageManager {
                    kind: PackageManagerKind::Cargo,
                    source: PackageManagerSource::Default,
                    root: None,
                }
            }
            async fn ensure_web_channel(
                &self,
                _project_root: &Path,
                _force: bool,
            ) -> SetupResult<EnsureWebChannelResult> {
                Ok(EnsureWebChannelResult {
                    action: EnsureWebChannelAction::Created,
                    files_overwritten: vec!["web/src/lib.rs".to_string()],
                    rust_version_override: Some(RustToolchainOverride {
                        previous: "1.70".to_string(),
                        next: "1.88".to_string(),
                    }),
                })
            }
        }
        let (plain, out) = PlainPrompter::scripted::<_, String>([]);
        let contexts = create_setup_contexts(CreateSetupContextsInput {
            app_root: "/project".into(),
            project_root: None,
            asker: headless_asker(),
            environment: IntegrationSetupEnvironment::available(DeployResolution::Unresolved),
            prompter: Arc::new(plain),
            resolve_deploy_target: Arc::new(|_kind| {
                Box::pin(async { Ok(DeployResolution::Unresolved) })
            }),
            signal: Signal::none(),
            force: true,
            begin_external_action: None,
        });
        let plan = prepare_web_setup(&contexts.prepare, &OverridingDeps)
            .await
            .expect("prepares");
        apply_web_setup(plan, &contexts.apply, &OverridingDeps)
            .await
            .expect("applies");
        let printed = out.contents();
        assert!(printed.contains("Overwrote web/src/lib.rs"), "{printed}");
        assert!(printed.contains("rust-version from \"1.70\""), "{printed}");
    }
}
