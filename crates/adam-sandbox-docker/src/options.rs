//! `docker(opts)` options (`execution/sandbox/bindings/docker-options.ts`,
//! `public/sandbox/docker-sandbox.ts`).
//!
//! Where eve's Docker backend accepts only the coarse `"allow-all"` / `"deny-all"` network
//! policies, adam's takes the full [`SandboxNetworkPolicy`]: a domain allow-list is enforced
//! through the shared `adam-sandbox-egress` proxy (see [`crate::egress`], decision 10).

use std::collections::BTreeMap;

use adam_definitions::sandbox::SandboxNetworkPolicy;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::backend::BASE_IMAGE;

/// Default base image for the Docker backend: the locally built `adam-sandbox-base` image
/// (`sandbox/Dockerfile`), adam's counterpart of eve's published sandbox runtime image.
pub const DEFAULT_DOCKER_SANDBOX_IMAGE: &str = BASE_IMAGE;

/// Image pull behavior for the Docker sandbox backend.
///
/// - [`IfNotPresent`](Self::IfNotPresent) (default): pull the base image only when it is missing
///   from the local image store.
/// - [`Always`](Self::Always): pull before every template build so the image floats to the
///   registry's latest digest.
/// - [`Never`](Self::Never): never pull; fail when the image is missing locally.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum DockerSandboxPullPolicy {
    #[default]
    IfNotPresent,
    Always,
    Never,
}

/// Options accepted by [`crate::docker`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DockerSandboxCreateOptions {
    /// Base container image for templates and sessions. Defaults to
    /// [`DEFAULT_DOCKER_SANDBOX_IMAGE`]. Framework setup creates `/workspace` and verifies Bash;
    /// install authored runtime tools in sandbox bootstrap or provide them through a custom image.
    pub image: Option<String>,
    /// Store new session workspaces in an owned named volume, enabling isolated credential commands.
    /// Existing containers are never migrated. Defaults to false. Opt-in sources remain bound
    /// to the creating backend owner; another SDK instance cannot reconnect, change policy,
    /// stop or delete them. Cross-owner recovery is unsupported.
    pub workspace_volume: bool,
    /// Explicit same-host operator trust domain. The directory must already exist, be
    /// canonical, owned by the host user and private (0700). Never use a sandbox mount.
    /// All runtimes sharing this directory use one daemon-bound authority record.
    pub shared_state_directory: Option<std::path::PathBuf>,
    /// Environment variables baked into every container the backend creates (template builds and
    /// sessions).
    pub env: Option<BTreeMap<String, String>>,
    /// Base image pull behavior. Defaults to [`DockerSandboxPullPolicy::IfNotPresent`].
    pub pull_policy: Option<DockerSandboxPullPolicy>,
    /// Initial network policy for created containers. Defaults to allow-all.
    pub network_policy: Option<SandboxNetworkPolicy>,
}

/// Fully-defaulted Docker backend options consumed by the backend implementation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedDockerSandboxOptions {
    pub env: BTreeMap<String, String>,
    pub image: String,
    pub workspace_volume: bool,
    pub shared_state_directory: Option<std::path::PathBuf>,
    pub network_policy: SandboxNetworkPolicy,
    pub pull_policy: DockerSandboxPullPolicy,
}

impl Default for ResolvedDockerSandboxOptions {
    fn default() -> Self {
        resolve_docker_sandbox_options(DockerSandboxCreateOptions::default())
    }
}

/// Applies defaults to `docker(opts)`.
pub fn resolve_docker_sandbox_options(
    options: DockerSandboxCreateOptions,
) -> ResolvedDockerSandboxOptions {
    ResolvedDockerSandboxOptions {
        env: options.env.unwrap_or_default(),
        workspace_volume: options.workspace_volume,
        shared_state_directory: options.shared_state_directory,
        image: options
            .image
            .unwrap_or_else(|| DEFAULT_DOCKER_SANDBOX_IMAGE.to_string()),
        network_policy: options
            .network_policy
            .unwrap_or(SandboxNetworkPolicy::ALLOW_ALL),
        pull_policy: options.pull_policy.unwrap_or_default(),
    }
}

/// A stable 20-hex-character hash of every template-affecting option. Env keys hash in sorted
/// order (the map is a `BTreeMap`), so declaration order never changes the hash.
pub fn create_docker_sandbox_options_hash(options: &ResolvedDockerSandboxOptions) -> String {
    let mut material = serde_json::json!({
        "env": options.env,
        "image": options.image,
        "networkPolicy": options.network_policy,
        "pullPolicy": options.pull_policy,
    });
    if options.workspace_volume {
        material["workspaceVolume"] = serde_json::Value::Bool(true);
    }
    let digest = Sha256::digest(material.to_string().as_bytes());
    hex::encode(digest)[..20].to_string()
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;

    use super::*;

    fn env(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    /// "defaults to eve's published sandbox runtime image with permissive networking"
    #[test]
    fn defaults_to_the_sandbox_runtime_image_with_permissive_networking() {
        assert_eq!(DEFAULT_DOCKER_SANDBOX_IMAGE, BASE_IMAGE);
        assert_eq!(
            resolve_docker_sandbox_options(DockerSandboxCreateOptions::default()),
            ResolvedDockerSandboxOptions {
                env: BTreeMap::new(),
                image: DEFAULT_DOCKER_SANDBOX_IMAGE.to_string(),
                workspace_volume: false,
                shared_state_directory: None,
                network_policy: SandboxNetworkPolicy::ALLOW_ALL,
                pull_policy: DockerSandboxPullPolicy::IfNotPresent,
            }
        );
    }

    /// "honors explicit options"
    #[test]
    fn honors_explicit_options() {
        assert_eq!(
            resolve_docker_sandbox_options(DockerSandboxCreateOptions {
                env: Some(env(&[("FOO", "bar")])),
                image: Some("ubuntu:26.04".to_string()),
                workspace_volume: false,
                shared_state_directory: None,
                network_policy: Some(SandboxNetworkPolicy::DENY_ALL),
                pull_policy: Some(DockerSandboxPullPolicy::Never),
            }),
            ResolvedDockerSandboxOptions {
                env: env(&[("FOO", "bar")]),
                image: "ubuntu:26.04".to_string(),
                workspace_volume: false,
                shared_state_directory: None,
                network_policy: SandboxNetworkPolicy::DENY_ALL,
                pull_policy: DockerSandboxPullPolicy::Never,
            }
        );
    }

    /// "hashes template-affecting options stably"
    #[test]
    fn hashes_template_affecting_options_stably() {
        let hash = |pairs: &[(&str, &str)]| {
            create_docker_sandbox_options_hash(&resolve_docker_sandbox_options(
                DockerSandboxCreateOptions {
                    env: Some(env(pairs)),
                    image: Some("ubuntu:26.04".to_string()),
                    workspace_volume: false,
                    shared_state_directory: None,
                    network_policy: Some(SandboxNetworkPolicy::ALLOW_ALL),
                    pull_policy: None,
                },
            ))
        };
        let first = hash(&[("B", "2"), ("A", "1")]);
        let second = hash(&[("A", "1"), ("B", "2")]);
        let changed = hash(&[("A", "changed"), ("B", "2")]);

        assert_eq!(first, second);
        assert_ne!(changed, first);
        assert_eq!(first.len(), 20);
    }

    #[test]
    fn pull_policy_uses_eve_wire_names() {
        assert_eq!(
            serde_json::to_value(DockerSandboxPullPolicy::IfNotPresent).unwrap(),
            serde_json::json!("if-not-present")
        );
    }
}
