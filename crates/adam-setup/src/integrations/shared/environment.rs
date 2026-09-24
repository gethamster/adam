//! Read-only hosting facts available to integration setup hooks (eve
//! `setup/integrations/shared/environment.ts`).
//!
//! eve's environment carries a Vercel *authentication* status (`authenticated`
//! / `logged-out` / `cli-missing` / `unavailable`) alongside the linked
//! project, because Vercel Connect and the Vercel REST API both require an
//! authenticated account before a project can even be *found*. adam has no
//! such account gate: `docker`/`systemd`/`fly`/`ssh` targets are configured
//! entirely from `adam.toml [deploy]` and the local host, so "available" here
//! means only "the on-disk link could be read" — which is true even when
//! nothing is linked yet (eve's `{ kind: "available", project: { kind:
//! "unresolved" } }` case). The one way reading it can genuinely fail is a
//! foreign link directory (`.vercel`, `.now`) blocking
//! [`crate::project_resolution::read_project_link`], which
//! [`super::super::runner`] folds into [`DeployUnavailableReason::ForeignLink`]
//! instead of aborting the whole setup, mirroring how eve downgrades rather
//! than aborts on an auth failure.
//!
//! `environment.test.ts`'s "reports the credential choice when logged out" is **adapted**: eve's
//! Vercel CLI-state taxonomy (`logged-out`/`cli-missing`/`unavailable`) has no adam counterpart
//! (see `self_modification/setup.rs`'s module doc) — every deploy target here is read from local
//! config, with no login gate to report as logged out.

use crate::deploy::DeployResolution;

/// Why the deploy-target probe could not run (eve's non-`authenticated`
/// `VercelAuthStatus` values, collapsed to adam's single failure mode plus an
/// escape hatch for anything else).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeployUnavailableReason {
    /// A `.vercel`/`.now` directory from another deployment tool blocks
    /// reading adam's own link.
    ForeignLink,
    /// Detection failed for another reason; the message explains it.
    DetectionFailed(String),
}

/// Read-only hosting facts available to integration-owned setup hooks (eve
/// `IntegrationSetupEnvironment`). eve's `vercel` field becomes `deploy`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IntegrationSetupEnvironment {
    Available { resolution: DeployResolution },
    Unavailable { reason: DeployUnavailableReason },
}

impl IntegrationSetupEnvironment {
    pub fn available(resolution: DeployResolution) -> Self {
        Self::Available { resolution }
    }

    pub fn unavailable(reason: DeployUnavailableReason) -> Self {
        Self::Unavailable { reason }
    }

    /// The resolved deploy target, when the probe succeeded.
    pub fn resolution(&self) -> Option<&DeployResolution> {
        match self {
            Self::Available { resolution } => Some(resolution),
            Self::Unavailable { .. } => None,
        }
    }
}

/// Describes the result of the read-only deploy-target probe (eve
/// `describeIntegrationSetupEnvironment`).
pub fn describe_integration_setup_environment(environment: &IntegrationSetupEnvironment) -> String {
    match environment {
        IntegrationSetupEnvironment::Available { resolution } => match resolution {
            DeployResolution::Deployed { production_url, .. } => {
                format!("Found a deployed agent ({production_url}).")
            }
            DeployResolution::Linked { .. } => {
                "Found a linked deploy target; it has not been deployed yet.".to_string()
            }
            DeployResolution::Unresolved => {
                "This directory is not linked to a deploy target yet.".to_string()
            }
        },
        IntegrationSetupEnvironment::Unavailable { reason } => match reason {
            DeployUnavailableReason::ForeignLink => {
                "A link directory from another deployment tool blocks reading this project's \
                 deploy target; remove it before setup can continue."
                    .to_string()
            }
            DeployUnavailableReason::DetectionFailed(message) => {
                format!("Could not read this project's deploy target: {message}")
            }
        },
    }
}

/// Builds integration setup facts from the independent deploy-target probe
/// (eve `integrationSetupEnvironment`).
pub fn integration_setup_environment(resolution: DeployResolution) -> IntegrationSetupEnvironment {
    IntegrationSetupEnvironment::Available { resolution }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::deploy::DeployTargetKind;

    /// eve: "keeps authenticated and unlinked as an available Vercel setup" (hand-checked: adam's
    /// probe has no separate auth axis, so this is the same "unresolved -> available" case).
    #[test]
    fn keeps_an_unresolved_target_as_available() {
        let environment = integration_setup_environment(DeployResolution::Unresolved);
        assert_eq!(
            environment,
            IntegrationSetupEnvironment::Available {
                resolution: DeployResolution::Unresolved
            }
        );
        assert_eq!(
            describe_integration_setup_environment(&environment),
            "This directory is not linked to a deploy target yet."
        );
    }

    #[test]
    fn describes_a_deployed_target_with_its_url() {
        let environment = integration_setup_environment(DeployResolution::Deployed {
            target: DeployTargetKind::Docker,
            name: "agent".to_string(),
            production_url: "https://agent.example".to_string(),
        });
        assert_eq!(
            describe_integration_setup_environment(&environment),
            "Found a deployed agent (https://agent.example)."
        );
    }

    #[test]
    fn reports_the_foreign_link_blocker() {
        let environment =
            IntegrationSetupEnvironment::unavailable(DeployUnavailableReason::ForeignLink);
        assert!(
            describe_integration_setup_environment(&environment)
                .contains("another deployment tool")
        );
    }
}
