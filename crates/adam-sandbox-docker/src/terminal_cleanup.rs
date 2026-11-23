//! State-only terminal deletion under the existing private authority and workspace admission.
use adam_definitions::{BoxError, sandbox::SandboxTerminalCleanupInput};
use adam_protocol::JsonValue;
use bollard::query_parameters::{RemoveContainerOptions, RemoveVolumeOptions};
use serde_json::json;

use super::DockerEgress;
use crate::credential_command::{
    CONTROL_OWNER_LABEL, CREDENTIAL_OWNER_LABEL, VOLUME_GENERATION_LABEL,
};
use crate::shared_authority::{Record, TerminalCleanup, TerminalPhase};

#[cfg(all(test, unix))]
#[path = "terminal_cleanup_tests.rs"]
mod tests;

fn target(input: &SandboxTerminalCleanupInput) -> Result<&str, BoxError> {
    let container = input
        .state
        .metadata
        .get("containerId")
        .and_then(JsonValue::as_str)
        .ok_or("Terminal cleanup requires an exact persisted container ID.")?;
    if input.state.backend_name != crate::backend::BACKEND_NAME
        || input.session_id.is_empty()
        || input.state.session_key.is_empty()
        || container.len() != 64
        || !container.bytes().all(|c| c.is_ascii_hexdigit())
    {
        return Err("Terminal sandbox cleanup identity is invalid.".into());
    }
    Ok(container)
}

fn ready(record: &Record, input: &SandboxTerminalCleanupInput) -> Result<(), BoxError> {
    if record.parent.is_some()
        || !record.children.is_empty()
        || record.pause.is_some()
        || record.lease.is_some()
        || record.control_lease_digest.is_some()
        || record.release_guard.is_some()
        || record.pending
        || record.revoked
        || record
            .workspace_generation
            .as_ref()
            .is_none_or(|s| s.is_empty())
        || input
            .state
            .metadata
            .get("workspaceVolume")
            .and_then(JsonValue::as_str)
            != Some(record.workspace.as_str())
    {
        return Err("Shared Docker terminal cleanup ownership is unresolved.".into());
    }
    if let Some(terminal) = &record.terminal_cleanup
        && (terminal.session_id != input.session_id
            || terminal.session_key != input.state.session_key)
    {
        return Err("Terminal sandbox cleanup belongs to another session.".into());
    }
    Ok(())
}

fn receipt(record: &Record) -> JsonValue {
    json!({"container":record.container,"epoch":record.epoch,"owner":record.owner})
}

impl DockerEgress {
    /// Resolves a target without opening compute. Cleanup rechecks its immutable private proof.
    pub(crate) async fn lookup_terminal_state(
        &self,
        session_id: &str,
        session_key: &str,
    ) -> Result<Option<adam_definitions::sandbox::SandboxBackendSessionState>, BoxError> {
        use adam_definitions::sandbox::{SandboxBackendSessionState, SandboxTerminalReason};
        if session_id.is_empty() || session_key.is_empty() {
            return Err("Terminal sandbox lookup requires an owning session and key.".into());
        }
        let authority = self
            .shared_authority
            .as_ref()
            .ok_or("Terminal sandbox lookup requires private shared authority.")?;
        // Share initialization admission with creators, so a child opening first cannot be
        // mistaken for an unused sandbox while its physical creation is still in flight.
        let _creation = crate::session_create_lock::acquire(&self.docker, session_key).await?;
        let unused = authority.is_unused()?;
        let observed = match self
            .docker
            .inspect_container(
                &crate::backend::DockerBackend::container_name(session_key),
                None,
            )
            .await
        {
            Ok(info) => Some(info),
            Err(bollard::errors::Error::DockerResponseServerError {
                status_code: 404, ..
            }) => None,
            Err(error) => return Err(error.into()),
        };
        if unused {
            return if observed.is_none() {
                Ok(None)
            } else {
                Err("Terminal sandbox exists without private creation authority.".into())
            };
        }
        authority
            .run_existing(&self.docker, async {
                let record = match observed {
                    Some(info) => authority.read(
                        info.id
                            .as_deref()
                            .ok_or("Terminal sandbox immutable identity is missing.")?,
                    )?,
                    None => match authority.find_terminal(session_id, session_key)? {
                        Some(record) => record,
                        None => return Ok(None),
                    },
                };
                let state = SandboxBackendSessionState {
                    backend_name: crate::backend::BACKEND_NAME.into(),
                    session_key: session_key.into(),
                    metadata:
                        json!({"containerId":record.container,"workspaceVolume":record.workspace})
                            .as_object()
                            .expect("object")
                            .clone(),
                };
                let target = SandboxTerminalCleanupInput {
                    state: state.clone(),
                    session_id: session_id.into(),
                    reason: SandboxTerminalReason::Completed,
                };
                // The caller's name and session ID validate a private record; neither creates one.
                self.terminal_source(&record, &target).await?;
                ready(&record, &target)?;
                Ok(Some(state))
            })
            .await
    }

    async fn terminal_source(
        &self,
        record: &Record,
        input: &SandboxTerminalCleanupInput,
    ) -> Result<bool, BoxError> {
        let info = match self.docker.inspect_container(&record.container, None).await {
            Ok(info) => info,
            Err(bollard::errors::Error::DockerResponseServerError {
                status_code: 404, ..
            }) if record.terminal_cleanup.is_some() => return Ok(false),
            Err(error) => return Err(error.into()),
        };
        let labels = info
            .config
            .as_ref()
            .and_then(|c| c.labels.as_ref())
            .ok_or("Terminal sandbox source labels are unavailable.")?;
        if info.id.as_deref() != Some(record.container.as_str())
            || labels.get("adam.sandbox").map(String::as_str) != Some("1")
            || labels.get("adam.sandbox.role").map(String::as_str) != Some("session")
            || labels.get("adam.sandbox.tag.sessionId") != Some(&input.session_id)
        {
            return Err("Refusing terminal cleanup of a foreign sandbox source.".into());
        }
        self.verify_shared_cleanup_source(record).await?;
        Ok(true)
    }

    async fn terminal_volume(
        &self,
        record: &Record,
        name: &str,
        generation: &str,
        control: bool,
        allow_absent: bool,
    ) -> Result<bool, BoxError> {
        let volume = match self.docker.inspect_volume(name).await {
            Ok(volume) => volume,
            Err(bollard::errors::Error::DockerResponseServerError {
                status_code: 404, ..
            }) if allow_absent => return Ok(false),
            Err(error) => return Err(error.into()),
        };
        self.shared_authority
            .as_ref()
            .ok_or("Shared Docker cleanup authority is missing.")?
            .refuse_workspace_path(&volume.mountpoint)?;
        let (label, owner) = if control {
            (CONTROL_OWNER_LABEL, record.container.as_str())
        } else {
            ("adam.sandbox.workspace-owner", name)
        };
        if generation.is_empty()
            || volume.name != name
            || volume.labels.get(label).map(String::as_str) != Some(owner)
            || volume.labels.get(CREDENTIAL_OWNER_LABEL) != Some(&record.owner)
            || volume
                .labels
                .get(VOLUME_GENERATION_LABEL)
                .map(String::as_str)
                != Some(generation)
        {
            return Err("Terminal sandbox volume generation or ownership changed.".into());
        }
        Ok(true)
    }

    pub(crate) async fn cleanup_terminal(
        &self,
        input: SandboxTerminalCleanupInput,
    ) -> Result<JsonValue, BoxError> {
        let container = target(&input)?.to_owned();
        let authority = self
            .shared_authority
            .as_ref()
            .ok_or("State-only terminal cleanup currently requires shared Docker authority.")?;
        authority
            .run_existing(&self.docker, async {
                let _admission = self.workspace_mutations.admission.lock().await;
                self.workspace_mutations
                    .ensure_source_unfenced(&container)?;
                let _operation = self.op_lock.lock().await;
                let mut record = authority.read(&container)?;
                ready(&record, &input)?;
                let exists = self.terminal_source(&record, &input).await?;
                let workspace_generation = record
                    .workspace_generation
                    .clone()
                    .ok_or("Workspace generation is unavailable.")?;
                let control = match (&record.control_volume, &record.control_generation) {
                    (Some(name), Some(generation))
                        if name == &format!("adam-credential-control-{container}") =>
                    {
                        Some((name.clone(), generation.clone()))
                    }
                    (None, None) => None,
                    _ => return Err("Terminal control volume generation is unavailable.".into()),
                };
                if control.is_none() {
                    match self
                        .docker
                        .inspect_volume(&format!("adam-credential-control-{container}"))
                        .await
                    {
                        Err(bollard::errors::Error::DockerResponseServerError {
                            status_code: 404,
                            ..
                        }) => {}
                        Err(error) => return Err(error.into()),
                        Ok(_) => {
                            return Err(
                                "Terminal control volume has no private creation record.".into()
                            );
                        }
                    }
                }
                if record.terminal_cleanup.is_none() {
                    self.terminal_volume(
                        &record,
                        &record.workspace,
                        &workspace_generation,
                        false,
                        false,
                    )
                    .await?;
                    if let Some((name, generation)) = &control {
                        self.terminal_volume(&record, name, generation, true, false)
                            .await?;
                    }
                    // The live source has just passed exact private-record, owner, epoch and volume
                    // checks. Reuse the existing egress resource proofs before source removal.
                    let expected = record.relay.as_ref().map(|relay| relay.owner.as_str());
                    let (network, relay) = self.owned_resources(&container, expected).await?;
                    if let Some(known) = &record.relay
                        && (network.as_ref().is_some_and(|id| id != &known.network_id)
                            || relay.as_ref().is_some_and(|id| id != &known.relay_id))
                    {
                        return Err("Terminal egress resource generation changed.".into());
                    }
                    let local = self.sessions.lock().remove(&container);
                    if let Some(local) = local {
                        local.proxy.shutdown().await;
                    }
                    self.remove_resources(&container, network, relay).await?;
                    record.relay = None;
                    record.terminal_cleanup = Some(TerminalCleanup {
                        session_id: input.session_id.clone(),
                        session_key: input.state.session_key.clone(),
                        phase: TerminalPhase::Deleting,
                    });
                    authority.write(&record)?;
                }
                let completed = record
                    .terminal_cleanup
                    .as_ref()
                    .is_some_and(|terminal| terminal.phase == TerminalPhase::Completed);
                let workspace_exists = self
                    .terminal_volume(
                        &record,
                        &record.workspace,
                        &workspace_generation,
                        false,
                        true,
                    )
                    .await?;
                let control_exists = match &control {
                    Some((name, generation)) => {
                        self.terminal_volume(&record, name, generation, true, true)
                            .await?
                    }
                    None => false,
                };
                if completed && (exists || workspace_exists || control_exists) {
                    return Err("Completed cleanup resources were replaced.".into());
                }
                if exists {
                    self.docker
                        .remove_container(
                            &container,
                            Some(RemoveContainerOptions {
                                force: true,
                                ..Default::default()
                            }),
                        )
                        .await?;
                }
                if workspace_exists {
                    self.docker
                        .remove_volume(&record.workspace, Some(RemoveVolumeOptions::default()))
                        .await?;
                }
                if let Some((name, _)) = &control
                    && control_exists
                {
                    self.docker
                        .remove_volume(name, Some(RemoveVolumeOptions::default()))
                        .await?;
                }
                self.restore_requirements.lock().remove(&container);
                self.current_base.lock().remove(&container);
                self.remembered.lock().remove(&container);
                record
                    .terminal_cleanup
                    .as_mut()
                    .ok_or("Terminal cleanup phase is unavailable.")?
                    .phase = TerminalPhase::Completed;
                authority.write(&record)?;
                Ok(receipt(&record))
            })
            .await
    }

    pub(crate) async fn acknowledge_terminal(
        &self,
        input: SandboxTerminalCleanupInput,
        proof: JsonValue,
    ) -> Result<(), BoxError> {
        let container = target(&input)?.to_owned();
        let epoch = proof
            .get("epoch")
            .and_then(JsonValue::as_str)
            .filter(|s| !s.is_empty())
            .ok_or("Cleanup acknowledgement epoch is unavailable.")?;
        if proof.get("container").and_then(JsonValue::as_str) != Some(container.as_str()) {
            return Err("Cleanup acknowledgement target differs.".into());
        }
        let authority = self
            .shared_authority
            .as_ref()
            .ok_or("Shared Docker cleanup authority is missing.")?;
        authority
            .run_existing(&self.docker, async {
                if proof.get("owner").and_then(JsonValue::as_str) != Some(authority.owner()?) {
                    return Err("Cleanup acknowledgement owner differs.".into());
                }
                authority.retire_terminal(
                    &container,
                    epoch,
                    &input.session_id,
                    &input.state.session_key,
                )
            })
            .await
    }
}
