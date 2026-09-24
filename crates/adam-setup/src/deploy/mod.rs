//! Self-host deploy targets (the adam replacement for eve's
//! `setup/vercel-project.ts`, `setup/vercel-deployment.ts`,
//! `setup/vercel-project-api.ts`, `setup/vercel-project-framework.ts` and
//! `setup/primitives/run-vercel.ts`).
//!
//! eve provisions a Vercel project through the Vercel REST API and the `vercel`
//! CLI. adam deploys the agent's own static binary to one of four targets:
//!
//! - [`docker`] — a `Dockerfile` plus a `compose.yaml`;
//! - [`systemd`] — a unit file installed on a host;
//! - [`fly`] — a `fly.toml` driven through `flyctl`;
//! - [`ssh`] — a binary pushed over SSH with `russh`.
//!
//! `link` binds one of them in `adam.toml [deploy]` ([`config`]), which is the
//! single source of truth the way `.vercel/project.json` is for eve.

pub mod config;
pub mod docker;
pub mod driver;
pub mod fly;
pub mod ssh;
pub mod systemd;

use serde::{Deserialize, Serialize};

pub use config::{
    DeployConfig, DeployLink, clear_deploy_link, read_deploy_link, write_deploy_link,
};
// `driver` owns the `DeployDriver` trait plus `driver_for(kind)`; the four
// target modules implement it.

/// Which deploy target an agent is bound to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum DeployTargetKind {
    Docker,
    Systemd,
    Fly,
    Ssh,
}

impl DeployTargetKind {
    pub const ALL: [Self; 4] = [Self::Docker, Self::Systemd, Self::Fly, Self::Ssh];

    pub fn slug(self) -> &'static str {
        match self {
            Self::Docker => "docker",
            Self::Systemd => "systemd",
            Self::Fly => "fly",
            Self::Ssh => "ssh",
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Docker => "Docker",
            Self::Systemd => "systemd",
            Self::Fly => "Fly.io",
            Self::Ssh => "SSH host",
        }
    }

    pub fn hint(self) -> &'static str {
        match self {
            Self::Docker => "Dockerfile + compose.yaml, built and run locally or on any host",
            Self::Systemd => "a unit file installed on a Linux host",
            Self::Fly => "fly.toml, deployed with flyctl",
            Self::Ssh => "push the built binary to a host over SSH",
        }
    }

    pub fn from_slug(slug: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| kind.slug() == slug)
    }
}

impl std::fmt::Display for DeployTargetKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.slug())
    }
}

/// Link and deployment status for an agent directory (eve `DeploymentState`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum DeployState {
    #[default]
    Unlinked,
    Linked,
    Deployed,
}

/// Deploy-target data resolved from `adam.toml [deploy]` and the target itself
/// (eve `DeploymentInfo`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeploymentInfo {
    pub state: DeployState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<DeployTargetKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub production_url: Option<String>,
}

/// The resolved deploy facts a box reads (eve `ProjectResolution`).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum DeployResolution {
    #[default]
    Unresolved,
    Linked {
        target: DeployTargetKind,
        name: String,
    },
    Deployed {
        target: DeployTargetKind,
        name: String,
        production_url: String,
    },
}

impl DeployResolution {
    pub fn name(&self) -> Option<&str> {
        match self {
            Self::Unresolved => None,
            Self::Linked { name, .. } | Self::Deployed { name, .. } => Some(name),
        }
    }

    pub fn target(&self) -> Option<DeployTargetKind> {
        match self {
            Self::Unresolved => None,
            Self::Linked { target, .. } | Self::Deployed { target, .. } => Some(*target),
        }
    }
}

/// Projects a [`DeploymentInfo`] into a [`DeployResolution`]
/// (eve `projectResolutionFromDeployment`).
pub fn deploy_resolution_from_info(info: &DeploymentInfo) -> DeployResolution {
    let (Some(target), Some(name)) = (info.target, info.name.clone()) else {
        return DeployResolution::Unresolved;
    };
    if info.state == DeployState::Unlinked {
        return DeployResolution::Unresolved;
    }
    match (&info.state, &info.production_url) {
        (DeployState::Deployed, Some(url)) => DeployResolution::Deployed {
            target,
            name,
            production_url: url.clone(),
        },
        _ => DeployResolution::Linked { target, name },
    }
}

/// eve `isProjectResolved`.
pub fn is_deploy_resolved(resolution: &DeployResolution) -> bool {
    !matches!(resolution, DeployResolution::Unresolved)
}

/// eve `projectProductionUrlFromResolution`.
pub fn production_url(resolution: &DeployResolution) -> Option<&str> {
    match resolution {
        DeployResolution::Deployed { production_url, .. } => Some(production_url),
        _ => None,
    }
}

/// eve `mergeProjectResolution`.
pub fn merge_deploy_resolution(
    current: DeployResolution,
    next: DeployResolution,
) -> DeployResolution {
    if matches!(next, DeployResolution::Unresolved) {
        return current;
    }
    if let (
        DeployResolution::Deployed {
            name: current_name, ..
        },
        DeployResolution::Linked {
            name: next_name, ..
        },
    ) = (&current, &next)
        && current_name == next_name
    {
        return current;
    }
    next
}

/// eve `projectResolutionFromDeployResult`.
pub fn deploy_resolution_from_result(
    resolution: DeployResolution,
    deployed: bool,
    production_url: Option<String>,
) -> DeployResolution {
    let (DeployResolution::Linked { target, name }
    | DeployResolution::Deployed { target, name, .. }) = resolution.clone()
    else {
        return resolution;
    };
    match (deployed, production_url) {
        (true, Some(url)) => DeployResolution::Deployed {
            target,
            name,
            production_url: url,
        },
        _ => resolution,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// eve title: "does not carry deployment metadata across project ids"
    /// (`setup/project-resolution.test.ts`).
    #[test]
    fn does_not_carry_deployment_metadata_across_project_ids() {
        let current = DeployResolution::Deployed {
            target: DeployTargetKind::Docker,
            name: "prj_old".to_string(),
            production_url: "https://old-agent.example".to_string(),
        };
        let next = DeployResolution::Linked {
            target: DeployTargetKind::Docker,
            name: "prj_new".to_string(),
        };
        assert_eq!(merge_deploy_resolution(current, next.clone()), next);
    }

    /// eve title: "keeps prior project state when a deployment attempt
    /// fails" (`setup/project-resolution.test.ts`).
    #[test]
    fn keeps_prior_project_state_when_a_deployment_attempt_fails() {
        let resolution = DeployResolution::Deployed {
            target: DeployTargetKind::Docker,
            name: "prj_demo".to_string(),
            production_url: "https://old-agent.example".to_string(),
        };
        assert_eq!(
            deploy_resolution_from_result(resolution.clone(), false, None),
            resolution
        );
    }
}
