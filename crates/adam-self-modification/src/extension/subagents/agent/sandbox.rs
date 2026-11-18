//! The subagent's sandbox (`extension/subagents/agent/sandbox.ts`).
//!
//! Deployed self-modification deliberately selects a backend that can inject GitHub auth at the
//! network boundary, keeping the credential outside the sandbox and the agent. eve names
//! `vercel()` and `microsandbox()`; adam's equivalent capability is the TLS-terminating egress
//! proxy in `adam-sandbox-egress`, which is what actually applies a
//! [`adam_definitions::sandbox::HeaderTransform`]. A backend is therefore eligible when it is
//! registered as supporting runtime credential transforms — [`SUPPORTED_DEPLOYED_BACKENDS`] — and
//! the dependency-free `process`/`shell` backends are refused for the same reason eve refuses
//! Docker and just-bash.

use std::sync::Arc;

use adam_definitions::sandbox::{
    SandboxBackend, SandboxBackendSource, SandboxDefinition, SandboxOnSessionFn,
};
use adam_sandbox::env::SandboxEnv;
use adam_sandbox::{DefineSandboxInput, define_sandbox};
use adam_tools::shell_quote;

use crate::SelfModificationError;
use crate::config::ResolvedSelfModificationConfig;
use crate::config::{GitHubCredentialCapability, GitHubCredentialRequest};
use crate::credentials::create_github_credential_provider;
use crate::filesystem::{SOURCE_MOUNT, self_modification_filesystem_layout};
use crate::git::{PolicySandbox, SandboxSessionSurface};
use crate::git_workspace::{
    PrepareSelfModificationWorkspaceInput, REPOSITORY_PATH, application_root,
    prepare_self_modification_workspace,
};
use crate::mode::{
    SelfModificationMode, is_local_developer, is_self_modification_dev,
    resolve_self_modification_mode,
};
use crate::network_policy::SELF_MODIFICATION_BASELINE_NETWORK_POLICY;

/// Backends that can apply a runtime credential transform at the network boundary.
pub const SUPPORTED_DEPLOYED_BACKENDS: [&str; 2] = ["microvm", "docker"];

/// Selects the deployed backend, refusing one that cannot broker a credential.
pub fn select_deployed_self_modification_backend(
    configured: Option<Arc<dyn SandboxBackend>>,
    available: &[&str],
) -> Result<Arc<dyn SandboxBackend>, SelfModificationError> {
    if let Some(configured) = configured {
        if SUPPORTED_DEPLOYED_BACKENDS.contains(&configured.name()) {
            return Ok(configured);
        }
        return Err(unsupported_backend(Some(configured.name())));
    }
    let candidate = SUPPORTED_DEPLOYED_BACKENDS
        .iter()
        .find(|name| available.contains(name));
    let Some(name) = candidate else {
        return Err(unsupported_backend(None));
    };
    adam_sandbox::find_backend(name).ok_or_else(|| unsupported_backend(None))
}

fn unsupported_backend(name: Option<&str>) -> SelfModificationError {
    let reason = match name {
        None => "No supported backend is available.".to_string(),
        Some(name) => format!("The configured {name} backend does not support them."),
    };
    SelfModificationError::new(format!(
        "Deployed self-modification requires runtime credential transforms. {reason} Use one of {} on a supported self-hosted system.",
        SUPPORTED_DEPLOYED_BACKENDS.join(", ")
    ))
}

/// The command that mounts the deployed application's `agent/` directory at `/source`.
pub fn mount_production_source_command(directory: &str) -> String {
    let root = application_root(REPOSITORY_PATH, directory);
    format!(
        "rm -rf {SOURCE_MOUNT} && ln -s {} {SOURCE_MOUNT}",
        shell_quote(&format!("{root}/agent"))
    )
}

/// The `on_session` hook deployed mode installs: baseline policy, brokered checkout, source mount.
pub fn deployed_on_session(
    config: ResolvedSelfModificationConfig,
    env: Arc<dyn SandboxEnv>,
) -> SandboxOnSessionFn {
    Arc::new(move |context| {
        let (config, env) = (config.clone(), env.clone());
        Box::pin(async move {
            if resolve_self_modification_mode(&config, is_self_modification_dev(env.as_ref()))
                != SelfModificationMode::Deployed
            {
                return Ok(());
            }
            let Some(deployed) = config.deployed.as_ref() else {
                return Ok(());
            };
            if context.session.parent.is_none() {
                return Err(
                    "Production self-modification workspaces require a delegated child session."
                        .into(),
                );
            }
            let session = (context.use_session)(None).await?;
            let surface = SandboxSessionSurface::new(session);
            surface
                .set_network_policy(SELF_MODIFICATION_BASELINE_NETWORK_POLICY)
                .await?;
            let token = create_github_credential_provider(&deployed.credentials, env.clone())
                .resolve(GitHubCredentialRequest {
                    capability: GitHubCredentialCapability::Checkout,
                    repository: deployed.repository.clone(),
                })
                .await
                .map_err(|error| -> adam_definitions::BoxError { error.to_string().into() })?;
            prepare_self_modification_workspace(PrepareSelfModificationWorkspaceInput {
                directory: &deployed.directory,
                repository: deployed.repository.clone(),
                sandbox: &surface,
                target_branch: &deployed.target_branch,
                token: &token,
            })
            .await
            .map_err(|error| -> adam_definitions::BoxError { error.to_string().into() })?;
            let mounted = adam_definitions::sandbox::SandboxSession::run(
                surface.session().as_ref(),
                adam_definitions::sandbox::SandboxRunOptions::shell(
                    mount_production_source_command(&deployed.directory),
                ),
            )
            .await?;
            if mounted.exit_code != 0 {
                return Err(
                    "Self-modification could not mount the production agent source.".into(),
                );
            }
            Ok(())
        })
    })
}

/// The local (dev) `on_session` hook: materializes the four mounts eve composes in `just-bash`.
pub fn local_on_session(app_root: std::path::PathBuf) -> SandboxOnSessionFn {
    Arc::new(move |context| {
        let app_root = app_root.clone();
        Box::pin(async move {
            if !is_local_developer(context.session.auth.current.as_ref()) {
                return Err("Local self-modification requires a developer principal.".into());
            }
            let layout = crate::filesystem::create_self_modification_filesystem(&app_root).await?;
            let session = (context.use_session)(None).await?;
            let result = adam_definitions::sandbox::SandboxSession::run(
                session.as_ref(),
                adam_definitions::sandbox::SandboxRunOptions::shell(layout.mount_command()),
            )
            .await?;
            if result.exit_code != 0 {
                return Err("Self-modification could not mount the local agent source.".into());
            }
            Ok(())
        })
    })
}

/// Defines the local source mount or the isolated production proposal workspace.
pub fn define_self_modification_sandbox(
    config: ResolvedSelfModificationConfig,
    backend: Option<Arc<dyn SandboxBackend>>,
    app_root: Option<std::path::PathBuf>,
    env: Arc<dyn SandboxEnv>,
) -> Result<SandboxDefinition, SelfModificationError> {
    let mode = resolve_self_modification_mode(&config, is_self_modification_dev(env.as_ref()));
    let mut input = DefineSandboxInput {
        description: Some("The agent's own source workspace.".to_string()),
        ..Default::default()
    };
    match mode {
        SelfModificationMode::Local => {
            input.backend = backend.map(SandboxBackendSource::Value);
            if let Some(app_root) = app_root {
                input.on_session = Some(local_on_session(app_root));
            }
        }
        SelfModificationMode::Disabled => {
            input.backend = backend.map(SandboxBackendSource::Value);
        }
        SelfModificationMode::Deployed => {
            let available: Vec<&str> = adam_sandbox::registered_backends()
                .map(|provider| provider.name)
                .collect();
            input.backend = Some(SandboxBackendSource::Value(
                select_deployed_self_modification_backend(backend, &available)?,
            ));
            input.on_session = Some(deployed_on_session(config, env));
        }
    }
    define_sandbox(input).map_err(SelfModificationError::new)
}

/// The mount layout the local mode materializes, exposed for the dev server.
pub fn local_mount_command(app_root: &std::path::Path) -> String {
    self_modification_filesystem_layout(app_root).mount_command()
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_definitions::BoxError;
    use adam_definitions::BoxFuture;
    use adam_definitions::sandbox::{
        SandboxBackendCreateInput, SandboxBackendHandle, SandboxBackendPrewarmInput,
        SandboxBackendPrewarmResult,
    };

    /// `Arc<dyn SandboxBackend>` is not `Debug`, so `Result::unwrap_err` is unavailable.
    fn expect_error(
        result: Result<Arc<dyn SandboxBackend>, SelfModificationError>,
    ) -> SelfModificationError {
        match result {
            Ok(backend) => panic!("expected a refusal, got the {} backend", backend.name()),
            Err(error) => error,
        }
    }

    struct NamedBackend(&'static str);

    impl SandboxBackend for NamedBackend {
        fn name(&self) -> &str {
            self.0
        }
        fn create(
            &self,
            _input: SandboxBackendCreateInput,
        ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, BoxError>> {
            Box::pin(async { Err("not used in tests".into()) })
        }
        fn prewarm(
            &self,
            _input: SandboxBackendPrewarmInput,
        ) -> BoxFuture<'_, Result<SandboxBackendPrewarmResult, BoxError>> {
            Box::pin(async { Err("not used in tests".into()) })
        }
    }

    #[test]
    fn keeps_a_configured_backend_that_can_broker_a_credential() {
        for name in SUPPORTED_DEPLOYED_BACKENDS {
            let backend: Arc<dyn SandboxBackend> = Arc::new(NamedBackend(match name {
                "microvm" => "microvm",
                _ => "docker",
            }));
            let selected = match select_deployed_self_modification_backend(Some(backend), &[]) {
                Ok(selected) => selected,
                Err(error) => panic!("{error}"),
            };
            assert!(SUPPORTED_DEPLOYED_BACKENDS.contains(&selected.name()));
        }
    }

    #[test]
    fn refuses_a_backend_that_cannot_broker_a_credential() {
        let backend: Arc<dyn SandboxBackend> = Arc::new(NamedBackend("process"));
        let error = expect_error(select_deployed_self_modification_backend(
            Some(backend),
            &[],
        ));
        assert!(
            error
                .to_string()
                .contains("requires runtime credential transforms"),
            "{error}"
        );
        assert!(error.to_string().contains("process"), "{error}");
    }

    #[test]
    fn refuses_when_no_supported_backend_is_available() {
        let error = expect_error(select_deployed_self_modification_backend(
            None,
            &["process"],
        ));
        assert!(
            error
                .to_string()
                .contains("No supported backend is available."),
            "{error}"
        );
    }

    #[test]
    fn mounts_the_production_application_root_at_source() {
        assert_eq!(
            mount_production_source_command("apps/weather"),
            "rm -rf /source && ln -s '/workspace/repository/apps/weather/agent' /source"
        );
        assert_eq!(
            mount_production_source_command("."),
            "rm -rf /source && ln -s '/workspace/repository/agent' /source"
        );
    }

    #[test]
    fn local_mode_defines_an_inert_backend_and_a_mount_hook() {
        use crate::config::{SelfModificationConfig, resolve_self_modification_config};
        use crate::credentials::test_support::MapEnv;
        use crate::mode::SELF_MODIFICATION_DEV_ENV;

        let config = resolve_self_modification_config(&SelfModificationConfig::default()).unwrap();
        let definition = define_self_modification_sandbox(
            config,
            None,
            Some(std::path::PathBuf::from("/app")),
            Arc::new(MapEnv::with(SELF_MODIFICATION_DEV_ENV, "1")),
        )
        .unwrap();
        let SandboxDefinition::Own(own) = definition else {
            panic!("expected an owned sandbox");
        };
        assert!(own.backend.is_none());
        assert!(own.on_session.is_some());
    }

    #[tokio::test]
    async fn refuses_local_source_mount_before_accessing_the_filesystem_or_sandbox() {
        use adam_definitions::context::{SessionAuth, SessionInfo};
        use adam_definitions::sandbox::SandboxSessionContext;

        let directory = tempfile::tempdir().unwrap();
        let app_root = directory.path().join("unauthorized-source");
        let hook = local_on_session(app_root.clone());
        let result = hook(SandboxSessionContext {
            session: SessionInfo {
                id: "session".into(),
                auth: SessionAuth::default(),
                turn: adam_protocol::SessionTurn {
                    id: "turn".into(),
                    sequence: 1,
                },
                parent: None,
            },
            use_session: Arc::new(|_| panic!("unauthorized caller must not open a sandbox")),
        })
        .await;
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("developer principal")
        );
        assert!(!app_root.exists());
    }

    #[test]
    fn deployed_mode_requires_a_credential_brokering_backend() {
        use crate::config::test_support::deployed as deployed_config;
        use crate::config::{SelfModificationConfig, resolve_self_modification_config};
        use crate::credentials::test_support::MapEnv;

        let config = resolve_self_modification_config(&SelfModificationConfig {
            deployed: Some(deployed_config()),
            ..Default::default()
        })
        .unwrap();
        let error = define_self_modification_sandbox(
            config,
            Some(Arc::new(NamedBackend("process"))),
            None,
            Arc::new(MapEnv::default()),
        )
        .unwrap_err();
        assert!(
            error.to_string().contains("credential transforms"),
            "{error}"
        );
    }

    #[test]
    fn describes_the_local_mount_command() {
        let command = local_mount_command(std::path::Path::new("/app"));
        assert!(command.contains("'/source'"), "{command}");
        assert!(command.contains("'/adam-docs'"), "{command}");
    }
}
