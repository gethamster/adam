//! Network policy mapped to Docker network modes.
//!
//! Docker (like eve's own Docker backend) only distinguishes `"allow-all"` from `"deny-all"`; a
//! per-domain allow-list collapses to `"allow-all"` at this layer (see
//! `adam_sandbox::network_policy::CoarseNetworkPolicy`; `adam-sandbox-egress`, not yet built, is
//! where per-domain enforcement will live). Two dedicated networks back the two postures:
//! `adam-sandbox-allow` is a normal bridge network with outbound access, `adam-sandbox-deny` is
//! `internal: true` (no gateway, no outbound route at all).

use adam_definitions::BoxError;
use adam_definitions::sandbox::SandboxNetworkPolicy;
use adam_sandbox::network_policy::CoarseNetworkPolicy;
use bollard::Docker;
use bollard::models::{NetworkConnectRequest, NetworkCreateRequest, NetworkDisconnectRequest};

pub const ALLOW_NETWORK: &str = "adam-sandbox-allow";
pub const DENY_NETWORK: &str = "adam-sandbox-deny";

/// Creates both policy networks if they don't already exist. Idempotent: a "name already in
/// use" error from Docker is swallowed.
pub async fn ensure_policy_networks(docker: &Docker) -> Result<(), BoxError> {
    create_network_if_missing(docker, ALLOW_NETWORK, false).await?;
    create_network_if_missing(docker, DENY_NETWORK, true).await?;
    Ok(())
}

async fn create_network_if_missing(
    docker: &Docker,
    name: &str,
    internal: bool,
) -> Result<(), BoxError> {
    let result = docker
        .create_network(NetworkCreateRequest {
            name: name.to_string(),
            internal: Some(internal),
            ..Default::default()
        })
        .await;
    match result {
        Ok(_) => Ok(()),
        Err(error) if is_conflict(&error) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// The network a fresh container should join at create time, before any `set_network_policy`
/// call narrows or widens it.
pub fn initial_network_for(policy: &SandboxNetworkPolicy) -> &'static str {
    match CoarseNetworkPolicy::classify(policy) {
        CoarseNetworkPolicy::AllowAll => ALLOW_NETWORK,
        CoarseNetworkPolicy::DenyAll => DENY_NETWORK,
    }
}

/// Reconnects a live container to the network matching `policy`, disconnecting it from the
/// other. Both disconnect/connect calls tolerate "not connected" / "already connected" races.
pub async fn apply_network_policy(
    docker: &Docker,
    container_id: &str,
    policy: &SandboxNetworkPolicy,
) -> Result<(), BoxError> {
    ensure_policy_networks(docker).await?;
    let (target, other) = match CoarseNetworkPolicy::classify(policy) {
        CoarseNetworkPolicy::AllowAll => (ALLOW_NETWORK, DENY_NETWORK),
        CoarseNetworkPolicy::DenyAll => (DENY_NETWORK, ALLOW_NETWORK),
    };

    let disconnect = docker
        .disconnect_network(
            other,
            NetworkDisconnectRequest {
                container: container_id.to_string(),
                force: Some(true),
            },
        )
        .await;
    if let Err(error) = disconnect
        && !is_not_found(&error)
    {
        return Err(error.into());
    }

    let connect = docker
        .connect_network(
            target,
            NetworkConnectRequest {
                container: container_id.to_string(),
                endpoint_config: None,
            },
        )
        .await;
    match connect {
        Ok(()) => Ok(()),
        Err(error) if is_conflict(&error) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

fn is_conflict(error: &bollard::errors::Error) -> bool {
    matches!(
        error,
        bollard::errors::Error::DockerResponseServerError { status_code, .. } if *status_code == 409
    )
}

fn is_not_found(error: &bollard::errors::Error) -> bool {
    matches!(
        error,
        bollard::errors::Error::DockerResponseServerError { status_code, .. } if *status_code == 404 || *status_code == 500
    )
}
