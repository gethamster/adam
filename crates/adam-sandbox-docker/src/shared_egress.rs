//! Integration of the private same-host authority with existing Docker enforcement.

use std::future::Future;
use std::path::PathBuf;

use adam_definitions::BoxError;
use adam_definitions::sandbox::{
    SandboxCredentialOverlay, SandboxCredentialRestoreRequirement, SandboxNetworkPolicy,
};
use bollard::query_parameters::RemoveContainerOptions;
use sha2::{Digest, Sha256};

fn identifier_digest(value: &str) -> String {
    hex::encode(Sha256::digest(value.as_bytes()))
}

use crate::credential_command::{CREDENTIAL_OWNER_LABEL, workspace_volume};
use crate::shared_authority::{CredentialLease, EPOCH_LABEL, Record, Relay, SharedAuthority};

use super::{DockerEgress, resource_names};
#[derive(Default)]
pub(super) struct ControlState {
    leases: std::collections::HashMap<String, String>,
    guards: std::collections::HashMap<String, crate::shared_authority::ControlGuard>,
}

impl DockerEgress {
    pub(crate) fn with_shared_state_directory(mut self, directory: Option<PathBuf>) -> Self {
        self.shared_authority = directory.map(SharedAuthority::new);
        self
    }

    pub(crate) fn with_authority<'a, T: Send + 'a>(
        &'a self,
        body: impl Future<Output = Result<T, BoxError>> + Send + 'a,
    ) -> adam_definitions::BoxFuture<'a, Result<T, BoxError>> {
        let body = Box::pin(body);
        Box::pin(async move {
            match &self.shared_authority {
                Some(authority) => authority.run(&self.docker, body).await,
                None => body.await,
            }
        })
    }

    pub(crate) fn shared_epoch(&self) -> Result<Option<String>, BoxError> {
        self.shared_authority
            .as_ref()
            .map(|_| adam_sandbox_egress::random_token())
            .transpose()
    }

    pub(crate) async fn create_shared_record(
        &self,
        container: &str,
        workspace: &str,
        parent: Option<String>,
        epoch: &str,
        base: SandboxNetworkPolicy,
    ) -> Result<(), BoxError> {
        let Some(authority) = &self.shared_authority else {
            return Ok(());
        };
        let volume = self.docker.inspect_volume(workspace).await?;
        let generation = volume
            .labels
            .get(crate::credential_command::VOLUME_GENERATION_LABEL)
            .cloned();
        if generation.as_ref().is_some_and(|value| value.is_empty())
            || volume
                .labels
                .get("adam.sandbox.workspace-owner")
                .map(String::as_str)
                != Some(workspace)
            || volume
                .labels
                .get(CREDENTIAL_OWNER_LABEL)
                .map(String::as_str)
                != Some(authority.owner()?)
        {
            return Err("Shared Docker workspace creation ownership is unavailable.".into());
        }
        let mut record =
            authority.create(container, workspace.into(), parent, epoch.into(), base)?;
        record.workspace_generation = generation;
        authority.write(&record)?;
        self.pin_shared(&record)?;
        if let Some(parent) = &record.parent {
            let mut source = authority.read(parent)?;
            if source.children.len() >= 4096 {
                return Err("Shared Docker child authority limit reached.".into());
            }
            source.children.insert(container.into(), record.epoch);
            authority.write(&source)?;
        }
        Ok(())
    }

    fn pin_shared(&self, record: &Record) -> Result<(), BoxError> {
        let mut epochs = self.shared_epochs.lock();
        match epochs.get(&record.container) {
            Some(epoch) if epoch != &record.epoch => {
                Err("Shared Docker handle belongs to an earlier resource generation.".into())
            }
            Some(_) => Ok(()),
            None => {
                epochs.insert(record.container.clone(), record.epoch.clone());
                Ok(())
            }
        }
    }

    /// Only the backend's explicit create/attach path can establish a native binding.
    pub(crate) async fn bind_shared(&self, container: &str) -> Result<(), BoxError> {
        if let Some(authority) = &self.shared_authority {
            let record = authority.read(container)?;
            self.verify_shared_record(&record).await?;
            self.pin_shared(&record)?;
        }
        Ok(())
    }

    pub(crate) fn shared_record<'a>(
        &'a self,
        container: &'a str,
    ) -> adam_definitions::BoxFuture<'a, Result<Option<Record>, BoxError>> {
        Box::pin(async move {
            let Some(authority) = &self.shared_authority else {
                return Ok(None);
            };
            let info = self.docker.inspect_container(container, None).await?;
            if info
                .config
                .as_ref()
                .and_then(|c| c.labels.as_ref())
                .and_then(|labels| labels.get("adam.sandbox.role"))
                .map(String::as_str)
                == Some("template-build")
            {
                return Ok(None);
            }
            let record = authority.read(container)?;
            if self.shared_epochs.lock().get(container) != Some(&record.epoch) {
                return Err("Shared Docker handle has no current native resource binding.".into());
            }
            self.verify_shared_record(&record).await?;
            Ok(Some(record))
        })
    }

    async fn verify_shared_record(&self, record: &Record) -> Result<(), BoxError> {
        if record.terminal_cleanup.is_some() {
            return Err("Shared Docker source is ending or has ended.".into());
        }
        self.verify_shared_cleanup_source(record).await
    }

    pub(crate) async fn verify_shared_cleanup_source(
        &self,
        record: &Record,
    ) -> Result<(), BoxError> {
        let info = self
            .docker
            .inspect_container(&record.container, None)
            .await?;
        let volume = self.docker.inspect_volume(&record.workspace).await?;
        if record
            .workspace_generation
            .as_ref()
            .is_some_and(|expected| {
                volume
                    .labels
                    .get(crate::credential_command::VOLUME_GENERATION_LABEL)
                    != Some(expected)
            })
        {
            return Err("Shared Docker workspace generation changed.".into());
        }
        if let Some(authority) = &self.shared_authority {
            authority.refuse_workspace_path(&volume.mountpoint)?;
        }
        if info.id.as_deref() != Some(&record.container) {
            return Err("Shared Docker container identity changed.".into());
        }
        let labels = info
            .config
            .as_ref()
            .and_then(|c| c.labels.as_ref())
            .cloned()
            .unwrap_or_default();
        if let Some(parent) = &record.parent {
            let authority = self.shared_authority.as_ref().expect("shared record");
            let parent_record = authority.read(parent)?;
            if parent_record.terminal_cleanup.is_some() {
                return Err("Shared Docker parent is ending or has ended.".into());
            }
            let control = parent_record
                .control_volume
                .ok_or("Shared Docker source control volume is unknown.")?;
            let control_info = self.docker.inspect_volume(&control).await?;
            if control_info
                .labels
                .get(crate::credential_command::CONTROL_OWNER_LABEL)
                != Some(parent)
                || control_info.labels.get(CREDENTIAL_OWNER_LABEL) != Some(&record.owner)
                || !info.mounts.as_ref().is_some_and(|mounts| {
                    mounts
                        .iter()
                        .filter(|m| {
                            m.destination.as_deref() == Some("/run/adam-credential-control")
                        })
                        .count()
                        == 1
                        && mounts.iter().any(|m| {
                            m.destination.as_deref() == Some("/run/adam-credential-control")
                                && m.name.as_deref() == Some(control.as_str())
                                && m.rw == Some(true)
                        })
                })
            {
                return Err("Shared Docker private control volume binding is unproven.".into());
            }
        }
        if labels.get(CREDENTIAL_OWNER_LABEL) != Some(&record.owner)
            || labels.get(EPOCH_LABEL) != Some(&record.epoch)
            || workspace_volume(&self.docker, &record.container)
                .await?
                .as_deref()
                != Some(&record.workspace)
            || record
                .parent
                .as_ref()
                .is_some_and(|parent| labels.get("adam.sandbox.session-container") != Some(parent))
        {
            return Err("Shared Docker host resource ownership is unproven.".into());
        }
        Ok(())
    }

    pub(crate) async fn shared_io_allowed(&self, container: &str) -> Result<(), BoxError> {
        let Some(record) = self.shared_record(container).await? else {
            return Ok(());
        };
        if record.pending || record.revoked {
            return Err("Shared Docker resource is unconfirmed or revoked.".into());
        }
        let authority = self.shared_authority.as_ref().expect("shared record");
        let source = match &record.parent {
            Some(parent) => authority.read(parent)?,
            None => record.clone(),
        };
        if source.pending
            || source.revoked
            || source
                .pause
                .as_ref()
                .is_some_and(|pause| pause.worker != container)
        {
            return Err("Shared Docker source has an active workspace fence.".into());
        }
        Ok(())
    }

    pub(crate) fn prepare_native_control(
        &self,
        worker: &str,
        parent: &str,
        command: adam_definitions::sandbox::SandboxCredentialControlCommand,
    ) -> Result<adam_definitions::sandbox::SandboxCredentialControlCommand, BoxError> {
        use adam_definitions::sandbox::SandboxCredentialControlCommand as Action;
        let lease = match &command {
            Action::Probe | Action::Acquire { .. } => return Ok(command),
            Action::BeginRelease { lease_id } | Action::FinishRelease { lease_id, .. } => lease_id,
        };
        let digest = identifier_digest(lease);
        let (owned, guard, epoch, credential_live) = match &self.shared_authority {
            Some(authority) => {
                let child = authority.read(worker)?;
                let source = authority.read(parent)?;
                let live = source.lease.as_ref().is_some_and(|l| {
                    l.worker == worker && l.worker_epoch == child.epoch && l.lease_digest == digest
                });
                (
                    child.control_lease_digest,
                    source.release_guard,
                    child.epoch,
                    live,
                )
            }
            None => {
                let state = self.control_state.lock();
                (
                    state.leases.get(worker).cloned(),
                    state.guards.get(parent).cloned(),
                    worker.into(),
                    self.locally_has_credential_overlays(worker),
                )
            }
        };
        if owned.as_ref() != Some(&digest) {
            return Err("Credential control lease does not belong to this command handle.".into());
        }
        Ok(match command {
            Action::FinishRelease {
                lease_id,
                guarded,
                cleanup_confirmed,
            } => Action::FinishRelease {
                lease_id,
                guarded: guarded
                    && guard.is_some_and(|g| {
                        g.worker == worker && g.epoch == epoch && g.lease_digest == digest
                    }),
                cleanup_confirmed: cleanup_confirmed && !credential_live,
            },
            command => command,
        })
    }

    pub(crate) fn finish_native_control(
        &self,
        worker: &str,
        parent: &str,
        command: &adam_definitions::sandbox::SandboxCredentialControlCommand,
        result: &adam_definitions::sandbox::SandboxCommandResult,
    ) -> Result<(), BoxError> {
        use adam_definitions::sandbox::SandboxCredentialControlCommand as Action;
        if result.exit_code != 0 {
            return Ok(());
        }
        let (lease, acquired, guarded, finished) = match command {
            Action::Probe => return Ok(()),
            Action::Acquire { lease_id } => (lease_id, true, false, false),
            Action::BeginRelease { lease_id } => (
                lease_id,
                false,
                result.stdout.split_whitespace().next() == Some("1"),
                false,
            ),
            Action::FinishRelease {
                lease_id, guarded, ..
            } => (lease_id, false, false, *guarded),
        };
        let digest = identifier_digest(lease);
        if let Some(authority) = &self.shared_authority {
            let mut child = authority.read(worker)?;
            if acquired {
                child.control_lease_digest = Some(digest.clone());
                authority.write(&child)?;
            }
            if guarded || finished {
                let mut source = authority.read(parent)?;
                if guarded {
                    source.release_guard = Some(crate::shared_authority::ControlGuard {
                        worker: worker.into(),
                        epoch: child.epoch.clone(),
                        lease_digest: digest.clone(),
                    });
                }
                if finished
                    && source.release_guard.as_ref().is_some_and(|g| {
                        g.worker == worker && g.epoch == child.epoch && g.lease_digest == digest
                    })
                {
                    source.release_guard = None;
                }
                authority.write(&source)?;
            }
        } else {
            let mut state = self.control_state.lock();
            if acquired {
                state.leases.insert(worker.into(), digest.clone());
            }
            if guarded {
                state.guards.insert(
                    parent.into(),
                    crate::shared_authority::ControlGuard {
                        worker: worker.into(),
                        epoch: worker.into(),
                        lease_digest: digest.clone(),
                    },
                );
            }
            if finished
                && state
                    .guards
                    .get(parent)
                    .is_some_and(|g| g.worker == worker && g.lease_digest == digest)
            {
                state.guards.remove(parent);
            }
        }
        Ok(())
    }

    pub(crate) async fn shared_control_acquire_allowed(
        &self,
        container: &str,
    ) -> Result<(), BoxError> {
        self.shared_io_allowed(container).await?;
        if let Some(worker) = self.shared_record(container).await? {
            let parent = worker
                .parent
                .as_ref()
                .ok_or("Native credential controls require a command child.")?;
            let source = self
                .shared_authority
                .as_ref()
                .expect("shared control")
                .read(parent)?;
            if source.pause.is_some() {
                return Err(
                    "Credential acquisition is unavailable during workspace mutation.".into(),
                );
            }
        }
        Ok(())
    }

    pub(crate) async fn shared_source_idle(&self, container: &str) -> Result<(), BoxError> {
        if let Some(record) = self.shared_record(container).await?
            && (record.pending || record.revoked || record.pause.is_some())
        {
            return Err("Shared Docker source has an active or unconfirmed operation.".into());
        }
        Ok(())
    }

    async fn verify_shared_route(&self, record: &Record) -> Result<(), BoxError> {
        let info = self
            .docker
            .inspect_container(&record.container, None)
            .await?;
        let networks = info
            .network_settings
            .and_then(|n| n.networks)
            .unwrap_or_default();
        match &record.relay {
            Some(expected) => {
                let (network, relay) = self
                    .owned_resources(&record.container, Some(&expected.owner))
                    .await?;
                if network.as_deref() != Some(&expected.network_id)
                    || relay.as_deref() != Some(&expected.relay_id)
                    || networks.len() != 1
                    || !networks.contains_key(&resource_names(&record.container).0)
                {
                    return Err("Shared Docker relay generation or route changed.".into());
                }
            }
            None => {
                if super::is_domain_policy(&record.base)
                    || networks.len() != 1
                    || !networks.contains_key(crate::network::initial_network_for(&record.base))
                {
                    return Err("Shared Docker base route cannot be proven.".into());
                }
                let (network, relay) = self.owned_resources(&record.container, None).await?;
                if network.is_some() || relay.is_some() {
                    return Err("Shared Docker base has unrecorded relay resources.".into());
                }
            }
        }
        Ok(())
    }

    pub(crate) fn shared_snapshot<'a>(
        &'a self,
        container: &'a str,
        require_running: bool,
    ) -> adam_definitions::BoxFuture<'a, Result<Option<SandboxNetworkPolicy>, BoxError>> {
        Box::pin(async move {
            let record = self
                .shared_record(container)
                .await?
                .ok_or("Shared Docker authority is not enabled.")?;
            if record.pending || record.revoked {
                return Err("Shared Docker base policy is unconfirmed.".into());
            }
            if require_running
                && self
                    .docker
                    .inspect_container(container, None)
                    .await?
                    .state
                    .and_then(|s| s.running)
                    != Some(true)
            {
                return Ok(None);
            }
            self.verify_shared_route(&record).await?;
            if let Some(session) = self.sessions.lock().get(container)
                && record
                    .relay
                    .as_ref()
                    .is_some_and(|relay| relay.owner == session.owner)
                && session.proxy.current_base_policy() != record.base
            {
                return Err("Shared Docker proxy and current base policy disagree.".into());
            }
            Ok(Some(record.base))
        })
    }

    /// Base changes may only revoke a foreign child's exact recorded relay. They never open
    /// that child's traffic or remove another child's/owner's resources.
    async fn revoke_shared_child(&self, record: &mut Record) -> Result<(), BoxError> {
        let authority = self.shared_authority.as_ref().expect("shared child");
        record.revoked = true;
        record.pending = true;
        authority.write(record)?;
        if let Some(relay) = &record.relay {
            // The immutable id and generation must still match before any destruction.
            let (network, observed) = self
                .owned_resources(&record.container, Some(&relay.owner))
                .await?;
            if observed.as_deref() != Some(&relay.relay_id)
                || network.as_deref() != Some(&relay.network_id)
            {
                return Err("Shared Docker predecessor relay ownership is unknown.".into());
            }
            self.docker
                .remove_container(
                    &relay.relay_id,
                    Some(RemoveContainerOptions {
                        force: true,
                        ..Default::default()
                    }),
                )
                .await?;
            match self.docker.inspect_container(&relay.relay_id, None).await {
                Err(bollard::errors::Error::DockerResponseServerError {
                    status_code: 404, ..
                }) => {}
                _ => {
                    return Err("Shared Docker predecessor relay revocation is unconfirmed.".into());
                }
            }
        }
        record.pending = false;
        authority.write(record)
    }

    pub(crate) async fn shared_begin_policy(
        &self,
        container: &str,
        policy: &SandboxNetworkPolicy,
    ) -> Result<(), BoxError> {
        let Some(mut record) = self.shared_record(container).await? else {
            return Ok(());
        };
        SandboxCredentialRestoreRequirement::NoBaseHeaderTransforms.ensure_policy(policy)?;
        if record.parent.is_some() {
            return Err("Shared credential child base policy belongs to its source.".into());
        }
        let authority = self.shared_authority.as_ref().expect("shared policy");
        record.pending = true;
        record.base = policy.clone();
        authority.write(&record)?;
        for (child, epoch) in &record.children {
            let mut child = authority.read(child)?;
            if &child.epoch != epoch || child.parent.as_deref() != Some(container) {
                return Err("Shared Docker child source generation changed.".into());
            }
            if !child.revoked && !self.sessions.lock().contains_key(&child.container) {
                self.verify_shared_record(&child).await?;
                self.revoke_shared_child(&mut child).await?;
            }
        }
        if let Some(expected) = &record.relay {
            let local = self
                .sessions
                .lock()
                .get(container)
                .is_some_and(|s| s.owner == expected.owner);
            if !local {
                // A replacement starts only after the previous exact route is positively removed.
                let (network, relay) = self
                    .owned_resources(container, Some(&expected.owner))
                    .await?;
                if network.as_deref() != Some(&expected.network_id)
                    || relay.as_deref() != Some(&expected.relay_id)
                {
                    return Err("Shared Docker base relay ownership changed.".into());
                }
                self.remove_resources(container, network, relay).await?;
                record.relay = None;
                authority.write(&record)?;
            }
        }
        self.discard_stale_local_proxy(container, record.relay.as_ref())
            .await;
        Ok(())
    }

    async fn discard_stale_local_proxy(&self, container: &str, expected: Option<&Relay>) {
        let stale = {
            let mut sessions = self.sessions.lock();
            if sessions
                .get(container)
                .is_some_and(|s| expected.is_none_or(|r| r.owner != s.owner))
            {
                sessions.remove(container)
            } else {
                None
            }
        };
        if let Some(stale) = stale {
            stale.proxy.shutdown().await;
        }
    }

    pub(crate) async fn finish_shared_policy(
        &self,
        container: &str,
        base: &SandboxNetworkPolicy,
    ) -> Result<(), BoxError> {
        let Some(mut record) = self.shared_record(container).await? else {
            return Ok(());
        };
        let authority = self.shared_authority.as_ref().expect("shared policy");
        record.base = base.clone();
        record.resume_base = None;
        let owner = self.sessions.lock().get(container).map(|s| s.owner.clone());
        record.relay = match owner {
            Some(owner) => {
                let (network, relay) = self.owned_resources(container, Some(&owner)).await?;
                Some(Relay {
                    owner,
                    network_id: network.ok_or("Shared Docker network is missing.")?,
                    relay_id: relay.ok_or("Shared Docker relay is missing.")?,
                })
            }
            None => None,
        };
        record.pending = false;
        authority.write(&record)?;
        for (child, epoch) in &record.children {
            let mut child = authority.read(child)?;
            if &child.epoch != epoch || child.parent.as_deref() != Some(container) {
                return Err("Shared Docker child source generation changed.".into());
            }
            if !child.revoked && self.sessions.lock().contains_key(&child.container) {
                child.base = base.clone();
                authority.write(&child)?;
            }
        }
        Ok(())
    }

    pub(crate) async fn admit_shared_overlay(
        &self,
        container: &str,
        overlay: &SandboxCredentialOverlay,
    ) -> Result<(), BoxError> {
        let Some(worker) = self.shared_record(container).await? else {
            return Ok(());
        };
        self.shared_io_allowed(container).await?;
        if worker.revoked {
            return Err("This credential command lease has been revoked.".into());
        }
        let parent = worker
            .parent
            .as_ref()
            .ok_or("Shared credentials require an isolated child.")?;
        let authority = self.shared_authority.as_ref().expect("shared overlay");
        let mut source = authority.read(parent)?;
        self.shared_snapshot(parent, true)
            .await?
            .ok_or("Shared Docker credential source is not running.")?;
        if source.pause.is_some() {
            return Err("Credentials cannot be installed during shared workspace mutation.".into());
        }
        // This read runs in the exact trusted child, against the attested common control volume.
        // A matching caller string alone is never evidence of ownership.
        self.shared_lock_owner(container, &overlay.lease_id).await?;
        let next = CredentialLease {
            worker: container.into(),
            worker_epoch: worker.epoch,
            owner_digest: identifier_digest(&overlay.owner),
            lease_digest: identifier_digest(&overlay.lease_id),
        };
        if let Some(previous) = &source.lease
            && previous != &next
        {
            if previous.worker == container {
                return Err(
                    "The previous credential lease on this command must be revoked first.".into(),
                );
            }
            let mut old = authority.read(&previous.worker)?;
            if old.epoch != previous.worker_epoch || old.parent.as_deref() != Some(parent) {
                return Err("Shared Git predecessor generation changed.".into());
            }
            self.verify_shared_record(&old).await?;
            self.revoke_shared_child(&mut old).await?;
        }
        source.lease = Some(next);
        authority.write(&source)
    }

    async fn shared_lock_owner(&self, container: &str, lease: &str) -> Result<(), BoxError> {
        if self.shared_authority.is_none() {
            return Ok(());
        }
        let (status, owner, _) = crate::exec::exec_collect_as(
            &self.docker,
            container,
            vec![
                "/bin/cat".into(),
                "/run/adam-credential-control/leases/github-lease.lock/owner".into(),
            ],
            None,
            None,
        )
        .await?;
        if status != 0 || owner.as_ref() != lease.as_bytes() {
            return Err("Shared Git credential lease ownership could not be confirmed.".into());
        }
        Ok(())
    }

    pub(crate) async fn confirm_shared_overlay(
        &self,
        container: &str,
        owner: &str,
        lease: &str,
    ) -> Result<(), BoxError> {
        let Some(worker) = self.shared_record(container).await? else {
            return Ok(());
        };
        let parent = worker
            .parent
            .as_ref()
            .ok_or("Shared credentials require an isolated child.")?;
        let source = self
            .shared_authority
            .as_ref()
            .expect("shared overlay")
            .read(parent)?;
        if !source.lease.as_ref().is_some_and(|current| {
            current.worker == container
                && current.worker_epoch == worker.epoch
                && current.owner_digest == identifier_digest(owner)
                && current.lease_digest == identifier_digest(lease)
        }) {
            return Err(
                "Shared Git credential resource generation changed during installation.".into(),
            );
        }
        self.shared_lock_owner(container, lease).await
    }

    pub(crate) async fn release_shared_overlay(
        &self,
        container: &str,
        owner: &str,
        lease: &str,
    ) -> Result<(), BoxError> {
        let Some(worker) = self.shared_record(container).await? else {
            return Ok(());
        };
        let authority = self.shared_authority.as_ref().expect("shared overlay");
        let parent = worker
            .parent
            .as_ref()
            .ok_or("Shared credentials require an isolated child.")?;
        let mut source = authority.read(parent)?;
        if source.lease.as_ref().is_some_and(|l| {
            l.worker == container
                && l.worker_epoch == worker.epoch
                && l.owner_digest == identifier_digest(owner)
                && l.lease_digest == identifier_digest(lease)
        }) {
            source.lease = None;
            authority.write(&source)?;
        }
        Ok(())
    }
    pub(crate) async fn shared_resume_policy(
        &self,
        container: &str,
    ) -> Result<Option<SandboxNetworkPolicy>, BoxError> {
        let Some(record) = self.shared_record(container).await? else {
            return Ok(None);
        };
        if record.pending || record.revoked {
            return Err("Shared Docker restore state is unknown.".into());
        }
        Ok(record.resume_base)
    }

    pub(crate) async fn link_shared_child(
        &self,
        source: &str,
        child: &str,
    ) -> Result<(), BoxError> {
        let Some(worker) = self.shared_record(child).await? else {
            return Ok(());
        };
        let authority = self.shared_authority.as_ref().expect("shared child");
        let mut parent = authority.read(source)?;
        if parent.children.len() >= 4096 {
            return Err("Shared Docker child authority limit reached.".into());
        }
        parent.children.insert(child.into(), worker.epoch);
        authority.write(&parent)
    }
    pub(crate) async fn shared_lifecycle_allowed(&self, container: &str) -> Result<(), BoxError> {
        if let Some(record) = self.shared_record(container).await?
            && record.parent.is_none()
            && (record.pause.is_some() || !record.children.is_empty())
        {
            return Err(
                "Shared Docker source lifecycle requires all credential children to close first."
                    .into(),
            );
        }
        Ok(())
    }

    pub(crate) async fn finish_shared_delete(&self, container: &str) -> Result<(), BoxError> {
        let Some(authority) = &self.shared_authority else {
            return Ok(());
        };
        let record = authority.read(container)?;
        if let Some(parent) = &record.parent {
            let mut parent_record = authority.read(parent)?;
            if parent_record.children.get(container) != Some(&record.epoch) {
                return Err(
                    "Shared Docker child cleanup belongs to a different generation.".into(),
                );
            }
            parent_record.children.remove(container);
            if parent_record.lease.as_ref().is_some_and(|lease| {
                lease.worker == container && lease.worker_epoch == record.epoch
            }) {
                parent_record.lease = None;
            }
            authority.write(&parent_record)?;
        }
        authority.remove(container, &record.epoch)?;
        self.shared_epochs.lock().remove(container);
        Ok(())
    }

    pub(crate) async fn shared_pause(
        &self,
        parent: &str,
        pause: crate::shared_authority::Pause,
    ) -> Result<(), BoxError> {
        let Some(mut record) = self.shared_record(parent).await? else {
            return Ok(());
        };
        if record
            .pause
            .as_ref()
            .is_some_and(|old| old.generation != pause.generation || old.worker != pause.worker)
        {
            return Err("Shared workspace pause belongs to another generation.".into());
        }
        record.pause = Some(pause);
        self.shared_authority
            .as_ref()
            .expect("shared pause")
            .write(&record)
    }

    pub(crate) async fn verify_shared_pause(
        &self,
        parent: &str,
        worker: &str,
        generation: &str,
    ) -> Result<(), BoxError> {
        if let Some(record) = self.shared_record(parent).await?
            && !record
                .pause
                .as_ref()
                .is_some_and(|pause| pause.worker == worker && pause.generation == generation)
        {
            return Err("Shared workspace pause generation changed.".into());
        }
        Ok(())
    }

    pub(crate) async fn clear_shared_pause(
        &self,
        parent: &str,
        worker: &str,
        generation: &str,
    ) -> Result<(), BoxError> {
        self.verify_shared_pause(parent, worker, generation).await?;
        if let Some(mut record) = self.shared_record(parent).await? {
            record.pause = None;
            self.shared_authority
                .as_ref()
                .expect("shared pause")
                .write(&record)?;
        }
        Ok(())
    }

    pub(crate) async fn shared_unleased(&self, parent: &str, worker: &str) -> Result<(), BoxError> {
        let Some(record) = self.shared_record(worker).await? else {
            return Ok(());
        };
        let source = self
            .shared_authority
            .as_ref()
            .expect("shared mutation")
            .read(parent)?;
        if record.revoked || record.pending || source.lease.is_some() || source.pause.is_some() {
            return Err("Shared workspace mutation requires proven credential revocation and no existing pause.".into());
        }
        Ok(())
    }
}
