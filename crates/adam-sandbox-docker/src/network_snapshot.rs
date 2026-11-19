//! Read-only proof of this provider's current base policy, never a reconnect or lease record.

use adam_definitions::BoxError;
use adam_definitions::sandbox::SandboxNetworkPolicy;

use super::{DockerEgress, is_domain_policy, resource_names};

impl DockerEgress {
    /// Reads only positively initialized and currently verified base policy; headers are confidential.
    pub(crate) async fn current_base_network_policy(
        &self,
        container: &str,
    ) -> Result<Option<SandboxNetworkPolicy>, BoxError> {
        self.with_authority(async {
            let _guard = self.op_lock.lock().await;
            self.current_base_locked(container).await
        })
        .await
    }

    /// The caller holds the provider operation lock across this read and host verification.
    pub(super) async fn current_base_locked(
        &self,
        container: &str,
    ) -> Result<Option<SandboxNetworkPolicy>, BoxError> {
        self.inspect_base_locked(container, true).await
    }

    pub(super) async fn inspect_base_locked(
        &self,
        container: &str,
        require_running: bool,
    ) -> Result<Option<SandboxNetworkPolicy>, BoxError> {
        if self.shared_authority.is_some() {
            return self.shared_snapshot(container, require_running).await;
        }
        let expected = { self.current_base.lock().get(container).cloned() };
        let Some(expected) = expected else {
            return Ok(None);
        };
        self.ensure_credential_source_owner(container).await?;
        let info = self.docker.inspect_container(container, None).await?;
        let running = info.state.and_then(|state| state.running);
        if running.is_none() || (require_running && running != Some(true)) {
            return Ok(None);
        }
        let networks = info
            .network_settings
            .and_then(|settings| settings.networks)
            .map(|networks| networks.into_keys().collect::<Vec<_>>())
            .unwrap_or_default();
        let active = self
            .sessions
            .lock()
            .get(container)
            .map(|session| (session.owner.clone(), session.proxy.current_base_policy()));
        match active {
            Some((owner, observed)) => {
                if observed != expected || networks != [resource_names(container).0] {
                    return Ok(None);
                }
                let (network, relay) = self.owned_resources(container, Some(&owner)).await?;
                if network.is_none() || relay.is_none() {
                    return Ok(None);
                }
                Ok(Some(observed))
            }
            None => {
                if is_domain_policy(&expected)
                    || networks != [crate::network::initial_network_for(&expected)]
                {
                    return Ok(None);
                }
                // A coarse route does not prove the absence of another SDK's retained transforms.
                let (network, relay) = self.owned_resources(container, None).await?;
                if network.is_some() || relay.is_some() {
                    return Ok(None);
                }
                Ok(Some(expected))
            }
        }
    }
}
