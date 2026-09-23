//! Coarse network policy mapped to Docker networks (`execution/sandbox/bindings/docker-network.ts`).
//!
//! Two dedicated networks back the two coarse postures: `adam-sandbox-allow` is a normal bridge
//! network with outbound access, `adam-sandbox-deny` is `internal: true` (no gateway, no outbound
//! route at all). A domain allow-list is not coarse: [`crate::egress`] enforces it by moving the
//! container onto a per-session internal network whose only way out is the egress proxy.

use adam_definitions::BoxError;
use adam_definitions::sandbox::SandboxNetworkPolicy;
use adam_sandbox::network_policy::CoarseNetworkPolicy;
use bollard::Docker;
use bollard::models::{
    EndpointSettings, NetworkConnectRequest, NetworkCreateRequest, NetworkDisconnectRequest,
};

pub const ALLOW_NETWORK: &str = "adam-sandbox-allow";
pub const DENY_NETWORK: &str = "adam-sandbox-deny";

/// Creates both policy networks if they don't already exist. Idempotent: a "name already in
/// use" error from Docker is swallowed.
pub async fn ensure_policy_networks(docker: &Docker) -> Result<(), BoxError> {
    create_network_if_missing(docker, ALLOW_NETWORK, false).await?;
    create_network_if_missing(docker, DENY_NETWORK, true).await?;
    Ok(())
}

/// Creates `name` unless it exists.
pub async fn create_network_if_missing(
    docker: &Docker,
    name: &str,
    internal: bool,
) -> Result<(), BoxError> {
    let result = docker
        .create_network(NetworkCreateRequest {
            name: name.to_string(),
            internal: Some(internal),
            labels: Some([("adam.sandbox".to_string(), "1".to_string())].into()),
            ..Default::default()
        })
        .await;
    match result {
        Ok(_) => Ok(()),
        Err(error) if is_conflict(&error) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// The coarse network a fresh container should join at create time, before any
/// `set_network_policy` call narrows or widens it. A domain allow-list starts on the deny
/// network: nothing is reachable until the egress relay is attached.
pub fn initial_network_for(policy: &SandboxNetworkPolicy) -> &'static str {
    if crate::egress::is_domain_policy(policy) {
        return DENY_NETWORK;
    }
    match CoarseNetworkPolicy::classify(policy) {
        CoarseNetworkPolicy::AllowAll => ALLOW_NETWORK,
        CoarseNetworkPolicy::DenyAll => DENY_NETWORK,
    }
}

/// The names of every network `container_id` is attached to.
pub async fn container_networks(
    docker: &Docker,
    container_id: &str,
) -> Result<Vec<String>, BoxError> {
    let inspect = docker.inspect_container(container_id, None).await?;
    Ok(inspect
        .network_settings
        .and_then(|settings| settings.networks)
        .map(|networks| networks.into_keys().collect())
        .unwrap_or_default())
}

/// Attaches `container_id` to `network` (with optional DNS aliases), tolerating "already
/// connected".
pub async fn connect(
    docker: &Docker,
    network: &str,
    container_id: &str,
    aliases: Option<Vec<String>>,
) -> Result<(), BoxError> {
    if container_networks(docker, container_id)
        .await?
        .iter()
        .any(|name| name == network)
    {
        return Ok(());
    }
    let result = docker
        .connect_network(
            network,
            NetworkConnectRequest {
                container: container_id.to_string(),
                endpoint_config: aliases.map(|aliases| EndpointSettings {
                    aliases: Some(aliases),
                    ..Default::default()
                }),
            },
        )
        .await;
    match result {
        Ok(()) => Ok(()),
        Err(error) if is_conflict(&error) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// Detaches `container_id` from `network`, tolerating "not connected" / missing network.
pub async fn disconnect(
    docker: &Docker,
    network: &str,
    container_id: &str,
) -> Result<(), BoxError> {
    let result = docker
        .disconnect_network(
            network,
            NetworkDisconnectRequest {
                container: container_id.to_string(),
                force: Some(true),
            },
        )
        .await;
    match result {
        Ok(()) => Ok(()),
        Err(error) if is_not_found(&error) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// Makes `network` the only network `container_id` is attached to. Detaches every other network
/// first (Docker refuses to combine the special `none` network with any other).
pub async fn attach_exclusively(
    docker: &Docker,
    container_id: &str,
    network: &str,
) -> Result<(), BoxError> {
    for attached in container_networks(docker, container_id).await? {
        if attached != network {
            disconnect(docker, &attached, container_id).await?;
        }
    }
    connect(docker, network, container_id, None).await
}

/// Moves a live container onto the coarse network matching `policy` (allow-all or deny-all; an
/// empty allow-list is deny-all), detaching it from every other network.
pub async fn apply_network_policy(
    docker: &Docker,
    container_id: &str,
    policy: &SandboxNetworkPolicy,
) -> Result<(), BoxError> {
    ensure_policy_networks(docker).await?;
    let target = match CoarseNetworkPolicy::classify(policy) {
        CoarseNetworkPolicy::AllowAll => ALLOW_NETWORK,
        CoarseNetworkPolicy::DenyAll => DENY_NETWORK,
    };
    attach_exclusively(docker, container_id, target).await
}

/// The gateway address of the allow network (the host side of its bridge on Linux).
pub async fn allow_network_gateway(docker: &Docker) -> Option<std::net::IpAddr> {
    let network = docker.inspect_network(ALLOW_NETWORK, None).await.ok()?;
    network
        .ipam
        .and_then(|ipam| ipam.config)
        .into_iter()
        .flatten()
        .filter_map(|config| config.gateway)
        .find_map(|gateway| gateway.parse().ok())
}

pub(crate) fn is_conflict(error: &bollard::errors::Error) -> bool {
    matches!(
        error,
        bollard::errors::Error::DockerResponseServerError { status_code, .. } if *status_code == 409
    )
}

pub(crate) fn is_not_found(error: &bollard::errors::Error) -> bool {
    matches!(
        error,
        bollard::errors::Error::DockerResponseServerError { status_code, .. } if *status_code == 404 || *status_code == 500
    )
}
