//! Side-effect-free fact gathering about the linked deployment
//! (eve `setup/project-resolution.ts`).
//!
//! eve reads `.vercel/project.json` and then asks the Vercel API for the
//! project's production alias. adam reads `adam.toml [deploy]`
//! ([`crate::deploy::config`]) and, when a driver is available, asks the target
//! for its live URL. The on-disk link is the single source of truth either way.
//!
//! adapted (eve's `projectReferenceFromEnvironment` reads a `VERCEL_ORG_ID`/
//! `VERCEL_PROJECT_ID` env-var pair; adam's link never comes from Vercel
//! env vars, only from `adam.toml [deploy]` on disk): "parses a complete
//! owner and project pair"; "rejects incomplete and empty pairs".

use std::path::Path;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::deploy::{
    DeployLink, DeployResolution, DeployState, DeploymentInfo, deploy_resolution_from_info,
    read_deploy_link,
};
use crate::path_exists::path_exists;
use crate::step::Signal;
use crate::{SetupError, SetupResult};

/// Link directories from other tools that would make adam's link ambiguous.
const FOREIGN_LINK_DIRECTORIES: &[&str] = &[".vercel", ".now"];

/// Asks the deploy target for the URL the deployment currently serves.
///
/// `crate::deploy::driver` owns the real implementations; this seam keeps
/// detection testable and lets a caller skip the (network-bound) probe.
pub type ProductionUrlProbe =
    Arc<dyn Fn(&DeployLink) -> futures::future::BoxFuture<'static, Option<String>> + Send + Sync>;

/// Cancellation and probe options shared by the read helpers.
#[derive(Clone, Default)]
pub struct DeployOperationOptions {
    pub signal: Signal,
    /// Omitted by callers that only need the on-disk facts.
    pub production_url: Option<ProductionUrlProbe>,
}

impl std::fmt::Debug for DeployOperationOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeployOperationOptions")
            .field("has_probe", &self.production_url.is_some())
            .finish()
    }
}

/// Rejects another tool's link directory before adam mutates its own link
/// (eve `assertNoLegacyProjectLinkDirectory`).
pub async fn assert_no_foreign_link_directory(project_root: &Path) -> SetupResult<()> {
    for name in FOREIGN_LINK_DIRECTORIES {
        let candidate = project_root.join(name);
        if tokio::fs::metadata(&candidate)
            .await
            .is_ok_and(|metadata| metadata.is_dir())
        {
            return Err(SetupError::message(format!(
                "Link directory `{name}` belongs to another deployment tool and is not supported. Remove `{name}` before linking this project."
            )));
        }
    }
    Ok(())
}

/// Reads the validated link record from `adam.toml [deploy]`.
pub async fn read_project_link(project_path: &Path) -> SetupResult<Option<DeployLink>> {
    assert_no_foreign_link_directory(project_path).await?;
    read_deploy_link(project_path)
}

/// Reads the on-disk link and, when a probe is supplied, whether the target is
/// actually serving (eve `detectDeployment`).
pub async fn detect_deployment(
    project_path: &Path,
    options: &DeployOperationOptions,
) -> SetupResult<DeploymentInfo> {
    options.signal.throw_if_aborted()?;
    let Some(link) = read_project_link(project_path).await? else {
        return Ok(DeploymentInfo::default());
    };
    let recorded = link.config.url.clone();
    let probed = match &options.production_url {
        Some(probe) => probe(&link).await,
        None => None,
    };
    options.signal.throw_if_aborted()?;
    let production_url = probed.or(recorded);
    Ok(DeploymentInfo {
        state: if production_url.is_some() {
            DeployState::Deployed
        } else {
            DeployState::Linked
        },
        target: Some(link.target),
        name: Some(link.name),
        production_url,
    })
}

/// Side-effect-free fact gathering after a link (eve
/// `detectProjectResolution`).
pub async fn detect_deploy_resolution(
    project_root: &Path,
    options: &DeployOperationOptions,
) -> SetupResult<DeployResolution> {
    Ok(deploy_resolution_from_info(
        &detect_deployment(project_root, options).await?,
    ))
}

/// Human-readable identity of a linked deployment, for the dashboard status bar
/// (eve `ProjectIdentity`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectIdentity {
    pub project_name: String,
    /// The target's display name, e.g. `Docker` or `Fly.io`.
    pub target_name: String,
    /// Where the deployment lives, when the target records one (`ssh` host,
    /// `fly` region). Absent for a purely local target.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub location: Option<String>,
}

/// Resolves a linked deployment's human-readable identity for the status bar.
/// Returns `None` when the directory is not linked.
pub async fn detect_project_identity(
    project_path: &Path,
    options: &DeployOperationOptions,
) -> SetupResult<Option<ProjectIdentity>> {
    options.signal.throw_if_aborted()?;
    let Some(link) = read_project_link(project_path).await? else {
        return Ok(None);
    };
    let location = link
        .config
        .host
        .clone()
        .or_else(|| link.config.region.clone())
        .or_else(|| link.config.app.clone());
    Ok(Some(ProjectIdentity {
        project_name: link.name,
        target_name: link.target.label().to_string(),
        location,
    }))
}

/// Whether the directory looks like an adam agent at all: it has a manifest.
pub async fn is_adam_project(project_root: &Path) -> bool {
    path_exists(project_root.join(crate::deploy::config::MANIFEST_FILE_NAME)).await
        || path_exists(project_root.join("agent")).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::deploy::{DeployConfig, DeployTargetKind, write_deploy_link};

    fn link(url: Option<&str>) -> DeployLink {
        DeployLink {
            target: DeployTargetKind::Docker,
            name: "agent".to_string(),
            config: DeployConfig {
                url: url.map(str::to_string),
                ..DeployConfig::default()
            },
        }
    }

    #[tokio::test]
    async fn reports_unlinked_without_a_deploy_table() {
        let dir = tempfile::tempdir().expect("tempdir");
        let info = detect_deployment(dir.path(), &DeployOperationOptions::default())
            .await
            .expect("detect");
        assert_eq!(info.state, DeployState::Unlinked);
        assert_eq!(
            detect_deploy_resolution(dir.path(), &DeployOperationOptions::default())
                .await
                .expect("resolve"),
            DeployResolution::Unresolved
        );
    }

    #[tokio::test]
    async fn reports_linked_for_a_link_without_a_url() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_deploy_link(dir.path(), &link(None)).expect("write");
        let info = detect_deployment(dir.path(), &DeployOperationOptions::default())
            .await
            .expect("detect");
        assert_eq!(info.state, DeployState::Linked);
        assert_eq!(info.name.as_deref(), Some("agent"));
    }

    #[tokio::test]
    async fn reports_deployed_when_the_link_records_a_url() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_deploy_link(dir.path(), &link(Some("https://agent.example"))).expect("write");
        let resolution = detect_deploy_resolution(dir.path(), &DeployOperationOptions::default())
            .await
            .expect("resolve");
        assert_eq!(
            resolution,
            DeployResolution::Deployed {
                target: DeployTargetKind::Docker,
                name: "agent".to_string(),
                production_url: "https://agent.example".to_string(),
            }
        );
    }

    #[tokio::test]
    async fn a_live_probe_outranks_the_recorded_url() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_deploy_link(dir.path(), &link(Some("https://stale.example"))).expect("write");
        let options = DeployOperationOptions {
            production_url: Some(Arc::new(|_link: &DeployLink| {
                Box::pin(async { Some("https://live.example".to_string()) })
                    as futures::future::BoxFuture<'static, Option<String>>
            })),
            ..DeployOperationOptions::default()
        };
        let info = detect_deployment(dir.path(), &options)
            .await
            .expect("detect");
        assert_eq!(info.production_url.as_deref(), Some("https://live.example"));
    }

    #[tokio::test]
    async fn refuses_a_foreign_link_directory() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::create_dir(dir.path().join(".vercel")).expect("mkdir");
        let error = read_project_link(dir.path()).await.expect_err("refused");
        assert!(error.to_string().contains(".vercel"));
    }

    #[tokio::test]
    async fn honours_an_aborted_signal() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (signal, aborter) = Signal::new();
        aborter.abort();
        let error = detect_deployment(
            dir.path(),
            &DeployOperationOptions {
                signal,
                ..DeployOperationOptions::default()
            },
        )
        .await
        .expect_err("cancelled");
        assert!(error.is_cancellation());
    }

    #[tokio::test]
    async fn resolves_a_human_readable_identity() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut record = link(None);
        record.target = DeployTargetKind::Ssh;
        record.config.host = Some("deploy@host.example".to_string());
        write_deploy_link(dir.path(), &record).expect("write");
        let identity = detect_project_identity(dir.path(), &DeployOperationOptions::default())
            .await
            .expect("detect")
            .expect("linked");
        assert_eq!(identity.project_name, "agent");
        assert_eq!(identity.target_name, "SSH host");
        assert_eq!(identity.location.as_deref(), Some("deploy@host.example"));
    }
}
