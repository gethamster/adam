//! Prestart credential restore proof. Refusals preserve all authored policy bytes.
//!
//! Native guarded creation stamps and retains exact provider/source ownership. Its requirement
//! survives stop and ordinary reattach until successful immutable source deletion; input tags and
//! captured state cannot establish, replace or remove that authority.

use adam_definitions::BoxError;
use adam_definitions::sandbox::{SandboxCredentialRestoreRequirement, SandboxNetworkPolicy};

use super::DockerEgress;
use crate::credential_command::CREDENTIAL_OWNER_LABEL;

/// Holds the same provider lock used by policy writers through preflight, start and restore.
pub(crate) struct CredentialRestoreGuard<'a> {
    egress: &'a DockerEgress,
    _lock: tokio::sync::MutexGuard<'a, ()>,
}

impl DockerEgress {
    /// Observes lease presence without returning confidential rule values.
    pub(crate) fn locally_has_credential_overlays(&self, container: &str) -> bool {
        self.sessions
            .lock()
            .get(container)
            .is_some_and(|session| session.proxy.has_credential_overlays())
    }

    pub(crate) async fn forget_deleted_restore_requirement(&self, container: &str) {
        let _guard = self.op_lock.lock().await;
        self.restore_requirements.lock().remove(container);
    }

    pub(crate) async fn lock_credential_restore(&self) -> CredentialRestoreGuard<'_> {
        CredentialRestoreGuard {
            egress: self,
            _lock: self.op_lock.lock().await,
        }
    }
}

impl CredentialRestoreGuard<'_> {
    pub(crate) fn remembered_requirement(
        &self,
        container: &str,
    ) -> Option<SandboxCredentialRestoreRequirement> {
        self.egress
            .restore_requirements
            .lock()
            .get(container)
            .copied()
    }

    pub(crate) fn retain_requirement(
        &self,
        container: &str,
        requirement: SandboxCredentialRestoreRequirement,
    ) {
        self.egress
            .restore_requirements
            .lock()
            .insert(container.to_string(), requirement);
    }

    pub(crate) async fn verify_existing(
        &self,
        container: &str,
        requirement: SandboxCredentialRestoreRequirement,
    ) -> Result<(), BoxError> {
        if self.egress.shared_authority.is_some() {
            let base = self
                .egress
                .shared_snapshot(container, false)
                .await?
                .ok_or("Shared Docker current base policy is unknown before restoration.")?;
            return requirement.ensure_policy(&base);
        }
        let info = self
            .egress
            .docker
            .inspect_container(container, None)
            .await?;
        let owner = info
            .config
            .and_then(|config| config.labels)
            .and_then(|labels| labels.get(CREDENTIAL_OWNER_LABEL).cloned());
        if owner.as_deref() != Some(self.egress.credential_owner().await?) {
            return Err(
                "Credential-safe restoration cannot adopt an unknown sandbox owner.".into(),
            );
        }
        if let Some(remembered) = self.egress.remembered_policy(container) {
            requirement.ensure_policy(&remembered)?;
        }
        let current = self
            .egress
            .inspect_base_locked(container, false)
            .await?
            .ok_or("The current sandbox base policy cannot be proven before restoration.")?;
        requirement.ensure_policy(&current)
    }

    pub(crate) async fn apply(
        &self,
        container: &str,
        policy: &SandboxNetworkPolicy,
    ) -> Result<(), BoxError> {
        self.egress
            .apply_initialized_locked(container, policy)
            .await
    }

    pub(crate) async fn suspend(&self, container: &str) -> Result<(), BoxError> {
        self.egress.suspend_locked(container).await
    }
}
