//! Requires a linked deploy target before integration setup applies (eve
//! `setup/integrations/shared/vercel-project.ts`).
//!
//! eve reads `.vercel/project.json` through `readProjectLink` and throws
//! `SetupPrerequisiteRequired` (`eve link`) when nothing is linked. adam reads
//! `adam.toml [deploy]` through [`crate::project_resolution::read_project_link`]
//! and throws the same signal naming `adam link`.

use std::path::Path;

use crate::SetupResult;
use crate::deploy::DeployResolution;
use crate::project_resolution::read_project_link;
use crate::step::Signal;

use super::prerequisite::require_command;

/// Effects [`resolve_integration_deploy_target`] depends on, injected for
/// testability (eve `IntegrationVercelProjectDeps`).
pub trait IntegrationDeployTargetDeps: Send + Sync {
    fn read_project_link<'a>(
        &'a self,
        app_root: &'a Path,
    ) -> super::super::types::BoxFuture<'a, SetupResult<Option<DeployResolution>>>;
}

/// The default effects: adam's own linked-project reader.
pub struct DefaultIntegrationDeployTargetDeps;

impl IntegrationDeployTargetDeps for DefaultIntegrationDeployTargetDeps {
    fn read_project_link<'a>(
        &'a self,
        app_root: &'a Path,
    ) -> super::super::types::BoxFuture<'a, SetupResult<Option<DeployResolution>>> {
        Box::pin(async move {
            let link = read_project_link(app_root).await?;
            Ok(link.map(|link| DeployResolution::Linked {
                target: link.target,
                name: link.name,
            }))
        })
    }
}

/// Requires the caller to link a deploy target before integration setup
/// begins applying (eve `resolveIntegrationVercelProject`).
pub async fn resolve_integration_deploy_target(
    app_root: &Path,
    integration: &str,
    signal: &Signal,
    deps: &dyn IntegrationDeployTargetDeps,
) -> SetupResult<DeployResolution> {
    signal.throw_if_aborted()?;
    let resolution = deps.read_project_link(app_root).await?;
    match resolution {
        Some(resolution) => Ok(resolution),
        None => require_command(
            "deploy-target-link",
            format!(
                "{integration} setup requires a linked deploy target. Run `adam link`, then retry."
            ),
            "adam link",
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::deploy::DeployTargetKind;
    use crate::error::SetupError;

    struct FakeDeps(Option<DeployResolution>);

    impl IntegrationDeployTargetDeps for FakeDeps {
        fn read_project_link<'a>(
            &'a self,
            _app_root: &'a Path,
        ) -> super::super::super::types::BoxFuture<'a, SetupResult<Option<DeployResolution>>>
        {
            let resolution = self.0.clone();
            Box::pin(async move { Ok(resolution) })
        }
    }

    #[tokio::test]
    async fn returns_an_existing_linked_target() {
        let deps = FakeDeps(Some(DeployResolution::Linked {
            target: DeployTargetKind::Docker,
            name: "agent".to_string(),
        }));
        let resolution = resolve_integration_deploy_target(
            Path::new("/project"),
            "Slack",
            &Signal::none(),
            &deps,
        )
        .await
        .expect("resolved");
        assert_eq!(
            resolution,
            DeployResolution::Linked {
                target: DeployTargetKind::Docker,
                name: "agent".to_string(),
            }
        );
    }

    #[tokio::test]
    async fn requires_the_caller_to_link_an_unresolved_target() {
        let deps = FakeDeps(None);
        let error = resolve_integration_deploy_target(
            Path::new("/project"),
            "Slack",
            &Signal::none(),
            &deps,
        )
        .await
        .expect_err("requires linking");
        match error {
            SetupError::PrerequisiteRequired(prerequisite) => {
                assert_eq!(prerequisite.code(), "deploy-target-link");
                assert!(matches!(
                    *prerequisite,
                    crate::error::SetupPrerequisite::Command { ref command, .. }
                        if command == "adam link"
                ));
            }
            other => panic!("expected a prerequisite error, got {other:?}"),
        }
    }
}
