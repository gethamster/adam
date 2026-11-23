//! Host-owned workspace quiescence. Native generations, not files or captured JSON, own pauses.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use adam_definitions::sandbox::{
    SandboxCredentialRestoreRequirement, SandboxWorkspaceMutationLease,
};
use adam_definitions::{BoxError, BoxFuture};
use bollard::Docker;
use bollard::models::ContainerInspectResponse;
use bollard::query_parameters::ListContainersOptions;
use tokio::sync::{Mutex, oneshot};

use crate::credential_command::{CREDENTIAL_OWNER_LABEL, workspace_volume};
use crate::egress::DockerEgress;

impl DockerEgress {
    pub(crate) async fn ensure_mutation_worker_unleased(
        &self,
        parent: &str,
        worker: &str,
    ) -> Result<(), BoxError> {
        let _lock = self.op_lock.lock().await;
        for container in [parent, worker] {
            if self.locally_has_credential_overlays(container) {
                return Err(
                    "Workspace mutation requires every live credential overlay to be revoked."
                        .into(),
                );
            }
            let base = self
                .current_base_locked(container)
                .await?
                .ok_or("Workspace mutation current base policy is unproven.")?;
            SandboxCredentialRestoreRequirement::NoBaseHeaderTransforms.ensure_policy(&base)?;
        }
        Ok(())
    }
}

#[derive(Default)]
pub(crate) struct WorkspaceMutations {
    /// Shared by child creation, acquisition and source lifecycle. Held through host admission.
    pub(crate) admission: Mutex<()>,
    live: parking_lot::Mutex<HashMap<String, Arc<MutationState>>>,
}

impl WorkspaceMutations {
    pub(crate) fn ensure_source_unfenced(&self, source: &str) -> Result<(), BoxError> {
        if self.live.lock().contains_key(source) {
            return Err("The sandbox workspace has an active mutation lease.".into());
        }
        Ok(())
    }

    pub(crate) fn ensure_worker_unfenced(&self, worker: &str) -> Result<(), BoxError> {
        if self
            .live
            .lock()
            .values()
            .any(|state| state.worker == worker || state.parent == worker)
        {
            return Err("Credentials cannot be installed during workspace mutation.".into());
        }
        Ok(())
    }

    pub(crate) fn ensure_base_allowed(
        &self,
        source: &str,
        policy: &adam_definitions::sandbox::SandboxNetworkPolicy,
    ) -> Result<(), BoxError> {
        if self
            .live
            .lock()
            .values()
            .any(|state| state.parent == source || state.worker == source)
        {
            SandboxCredentialRestoreRequirement::NoBaseHeaderTransforms.ensure_policy(policy)?;
        }
        Ok(())
    }

    /// Recovery remains reachable through the exact worker even if acquisition returned an error.
    pub(crate) async fn close_for_worker(&self, worker: &str) -> Result<(), BoxError> {
        let state = {
            // Worker close marks admission closed first. Wait for any already-admitted
            // acquisition to publish its cleanup capability before looking it up.
            let _admission = self.admission.lock().await;
            self.live
                .lock()
                .values()
                .find(|s| s.worker == worker)
                .cloned()
        };
        if let Some(state) = state {
            retained_close(state).await?;
        }
        Ok(())
    }
}

pub(crate) async fn acquire(
    docker: Arc<Docker>,
    egress: Arc<DockerEgress>,
    parent: String,
    worker: String,
    closing: Arc<AtomicBool>,
) -> Result<Option<Box<dyn SandboxWorkspaceMutationLease>>, BoxError> {
    let (send, receive) = oneshot::channel();
    // Own the admission operation before the first possible host effect. Dropping the caller's
    // future never drops an in-flight pause request or the capability needed to reconcile it.
    tokio::spawn(async move {
        let result = acquire_retained(docker, egress, parent, worker, closing).await;
        // A successful lease dropped with the receiver schedules its exact native cleanup.
        let _ = send.send(result);
    });
    receive.await.map_err(|_| -> BoxError {
        "Workspace mutation admission did not finish; cleanup is unproven.".into()
    })?
}

async fn acquire_retained(
    docker: Arc<Docker>,
    egress: Arc<DockerEgress>,
    parent: String,
    worker: String,
    closing: Arc<AtomicBool>,
) -> Result<Option<Box<dyn SandboxWorkspaceMutationLease>>, BoxError> {
    egress
        .with_authority(async {
            let admission = egress.workspace_mutations.admission.lock().await;
            if closing.load(Ordering::Acquire) {
                return Err("Credential command is closing.".into());
            }
            egress.shared_unleased(&parent, &worker).await?;
            egress.workspace_mutations.ensure_source_unfenced(&parent)?;
            egress.ensure_credential_source_owner(&parent).await?;
            let owner = egress.credential_owner().await?.to_string();
            let source = docker.inspect_container(&parent, None).await?;
            let command = docker.inspect_container(&worker, None).await?;
            let started_at = verify_source(&source, &parent, &owner, false)?;
            verify_worker(&command, &worker, &parent, &owner)?;
            let workspace = workspace_volume(&docker, &parent)
                .await?
                .ok_or("Workspace mutation requires a host-attested named workspace volume.")?;
            if !worker_has_workspace(&command, &workspace) {
                return Err("Credential command workspace identity is unproven.".into());
            }
            refuse_other_writers(&docker, &workspace, &parent, &worker).await?;
            let base = egress
                .current_base_network_policy(&parent)
                .await?
                .ok_or("Workspace mutation requires a proven current base network policy.")?;
            SandboxCredentialRestoreRequirement::NoBaseHeaderTransforms.ensure_policy(&base)?;
            let state = Arc::new(MutationState {
                docker,
                egress: egress.clone(),
                parent: parent.clone(),
                worker,
                workspace,
                owner,
                started_at,
                id: adam_sandbox_egress::random_token()?,
                phase: Mutex::new(Phase {
                    pause_attempted: false,
                    closed: false,
                }),
            });
            // The fence exists before checking the overlay under the egress operation lock: a concurrent
            // install either finishes before that check or observes the fence and is rejected.
            egress
                .workspace_mutations
                .live
                .lock()
                .insert(parent, state.clone());
            let lease = MutationLease {
                state: state.clone(),
            };
            let prepared = async {
                egress
                    .shared_pause(
                        &state.parent,
                        crate::shared_authority::Pause {
                            worker: state.worker.clone(),
                            generation: state.id.clone(),
                            started_at: state.started_at.clone(),
                            attempted: false,
                        },
                    )
                    .await?;
                egress
                    .ensure_mutation_worker_unleased(&state.parent, &state.worker)
                    .await?;
                let mut phase = state.phase.lock().await;
                egress
                    .shared_pause(
                        &state.parent,
                        crate::shared_authority::Pause {
                            worker: state.worker.clone(),
                            generation: state.id.clone(),
                            started_at: state.started_at.clone(),
                            attempted: true,
                        },
                    )
                    .await?;
                phase.pause_attempted = true;
                state.docker.pause_container(&state.parent).await?;
                let source = state.docker.inspect_container(&state.parent, None).await?;
                let current_start = verify_source(&source, &state.parent, &state.owner, true)?;
                if current_start != state.started_at {
                    return Err(
                        "Workspace source execution generation changed during pause.".into(),
                    );
                }
                Ok::<_, BoxError>(())
            }
            .await;
            drop(admission);
            if let Err(error) = prepared {
                // A failed pause request may already have committed. Never discard that uncertainty.
                state.close().await?;
                return Err(error);
            }
            Ok(Some(
                Box::new(lease) as Box<dyn SandboxWorkspaceMutationLease>
            ))
        })
        .await
}

fn verify_source(
    info: &ContainerInspectResponse,
    parent: &str,
    owner: &str,
    paused: bool,
) -> Result<String, BoxError> {
    let state = info
        .state
        .as_ref()
        .ok_or("Workspace source state is unknown.")?;
    let native_owner = info
        .config
        .as_ref()
        .and_then(|c| c.labels.as_ref())
        .and_then(|labels| labels.get(CREDENTIAL_OWNER_LABEL));
    if info.id.as_deref() != Some(parent)
        || native_owner.map(String::as_str) != Some(owner)
        || state.running != Some(true)
        || state.paused != Some(paused)
        || state.restarting != Some(false)
        || state.dead != Some(false)
    {
        return Err("Workspace source ownership or execution state is unproven.".into());
    }
    state
        .started_at
        .clone()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "Workspace source execution generation is unknown.".into())
}

fn verify_worker(
    info: &ContainerInspectResponse,
    worker: &str,
    parent: &str,
    owner: &str,
) -> Result<(), BoxError> {
    let labels = info.config.as_ref().and_then(|c| c.labels.as_ref());
    let label = |name: &str| labels.and_then(|l| l.get(name)).map(String::as_str);
    let state = info
        .state
        .as_ref()
        .ok_or("Credential command state is unknown.")?;
    if info.id.as_deref() != Some(worker)
        || label("adam.sandbox.role") != Some("credential-command")
        || label("adam.sandbox.session-container") != Some(parent)
        || label(CREDENTIAL_OWNER_LABEL) != Some(owner)
        || state.running != Some(true)
        || state.paused != Some(false)
    {
        return Err("Workspace mutation command ownership is unproven.".into());
    }
    Ok(())
}

fn worker_has_workspace(info: &ContainerInspectResponse, workspace: &str) -> bool {
    info.mounts.as_ref().is_some_and(|mounts| {
        mounts
            .iter()
            .filter(|m| m.destination.as_deref() == Some("/workspace"))
            .count()
            == 1
            && mounts.iter().any(|m| {
                m.destination.as_deref() == Some("/workspace")
                    && m.typ.as_deref() == Some("volume")
                    && m.name.as_deref() == Some(workspace)
                    && m.rw == Some(true)
            })
    })
}

async fn refuse_other_writers(
    docker: &Docker,
    workspace: &str,
    parent: &str,
    worker: &str,
) -> Result<(), BoxError> {
    let mountpoint = docker.inspect_volume(workspace).await?.mountpoint;
    if mountpoint.is_empty() {
        return Err("Workspace volume host path is unknown.".into());
    }
    let containers = docker
        .list_containers(Some(ListContainersOptions {
            all: true,
            ..Default::default()
        }))
        .await?;
    for container in containers {
        let id = container
            .id
            .ok_or("Workspace sharer identity is unknown.")?;
        if id == parent || id == worker {
            continue;
        }
        let info = match docker.inspect_container(&id, None).await {
            Ok(info) => info,
            // The daemon-wide listing is a snapshot. A different sandbox may finish while
            // it is inspected; an absent immutable ID cannot still write this workspace.
            // Parent/worker existence is checked separately before this scan.
            Err(bollard::errors::Error::DockerResponseServerError {
                status_code: 404, ..
            }) => continue,
            Err(error) => return Err(error.into()),
        };
        if info.mounts.as_ref().is_none_or(|mounts| {
            mounts.iter().any(|m| {
                let shared_path = m.source.as_deref().is_some_and(|path| {
                    path == mountpoint
                        || path
                            .strip_prefix(&mountpoint)
                            .is_some_and(|suffix| suffix.starts_with('/'))
                });
                (m.name.as_deref() == Some(workspace) || shared_path) && m.rw != Some(false)
            })
        }) {
            return Err("Workspace mutation refused another possible workspace writer.".into());
        }
    }
    Ok(())
}

struct Phase {
    pause_attempted: bool,
    closed: bool,
}

struct MutationState {
    docker: Arc<Docker>,
    // Retain the owner through unknown cleanup even if every caller drops its handle. The
    // live registry releases this retention only after positive unpause verification.
    egress: Arc<DockerEgress>,
    parent: String,
    worker: String,
    workspace: String,
    owner: String,
    started_at: String,
    id: String,
    phase: Mutex<Phase>,
}

impl MutationState {
    async fn close(&self) -> Result<(), BoxError> {
        self.egress
            .with_authority(async {
                let egress = &self.egress;
                let _admission = egress.workspace_mutations.admission.lock().await;
                let mut phase = self.phase.lock().await;
                if phase.closed {
                    return Ok(());
                }
                if !egress
                    .workspace_mutations
                    .live
                    .lock()
                    .get(&self.parent)
                    .is_some_and(|current| current.id == self.id && current.worker == self.worker)
                {
                    return Err("Workspace pause belongs to another mutation generation.".into());
                }
                egress
                    .verify_shared_pause(&self.parent, &self.worker, &self.id)
                    .await?;
                let source = self.docker.inspect_container(&self.parent, None).await?;
                let paused = source
                    .state
                    .as_ref()
                    .and_then(|s| s.paused)
                    .ok_or("Workspace pause state is unknown.")?;
                if verify_source(&source, &self.parent, &self.owner, paused)? != self.started_at
                    || workspace_volume(&self.docker, &self.parent)
                        .await?
                        .as_deref()
                        != Some(self.workspace.as_str())
                {
                    return Err("Workspace pause source generation no longer matches.".into());
                }
                if paused {
                    if !phase.pause_attempted {
                        return Err(
                            "Refusing to release a pause not owned by this mutation.".into()
                        );
                    }
                    self.docker.unpause_container(&self.parent).await?;
                }
                let source = self.docker.inspect_container(&self.parent, None).await?;
                if verify_source(&source, &self.parent, &self.owner, false)? != self.started_at {
                    return Err(
                        "Workspace source did not positively resume its owned generation.".into(),
                    );
                }
                egress
                    .clear_shared_pause(&self.parent, &self.worker, &self.id)
                    .await?;
                phase.closed = true;
                egress.workspace_mutations.live.lock().remove(&self.parent);
                Ok(())
            })
            .await
    }
}

async fn retained_close(state: Arc<MutationState>) -> Result<(), BoxError> {
    let (send, receive) = oneshot::channel();
    tokio::spawn(async move {
        let _ = send.send(state.close().await);
    });
    receive
        .await
        .map_err(|_| -> BoxError { "Workspace mutation cleanup is unproven.".into() })?
}

struct MutationLease {
    state: Arc<MutationState>,
}

impl SandboxWorkspaceMutationLease for MutationLease {
    fn id(&self) -> &str {
        &self.state.id
    }
    fn close(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(retained_close(self.state.clone()))
    }
}

impl Drop for MutationLease {
    fn drop(&mut self) {
        let state = self.state.clone();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                if let Err(error) = state.close().await {
                    tracing::error!(%error, "Workspace mutation cleanup remains unproven");
                }
            });
        }
    }
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn disappeared_snapshot_entries_are_safe_but_unknown_writers_are_refused() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        for (status, inspected, allowed) in [
            (
                404,
                serde_json::json!({"message":"removed after listing"}),
                true,
            ),
            (200, serde_json::json!({"Mounts":[]}), true),
            (
                500,
                serde_json::json!({"message":"inspection failed"}),
                false,
            ),
            (200, serde_json::json!({}), false),
            (
                200,
                serde_json::json!({"Mounts":[{"Name":"workspace","RW":true}]}),
                false,
            ),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                while let Ok((mut socket, _)) = listener.accept().await {
                    let mut request = Vec::new();
                    while !request.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
                        let mut bytes = [0; 4096];
                        let n = socket.read(&mut bytes).await.unwrap();
                        if n == 0 {
                            return;
                        }
                        request.extend_from_slice(&bytes[..n]);
                    }
                    let request = String::from_utf8_lossy(&request);
                    assert!(request.starts_with("GET "), "inspection must be read-only");
                    let (code, body) = if request.contains("/volumes/workspace ") {
                        (
                            200,
                            serde_json::json!({"Name":"workspace","Driver":"local","Mountpoint":"/native/workspace","Labels":{},"Options":{},"Scope":"local"}),
                        )
                    } else if request.contains("/containers/json") {
                        (
                            200,
                            serde_json::json!([{"Id":"parent"},{"Id":"worker"},{"Id":"other"}]),
                        )
                    } else {
                        assert!(request.contains("/containers/other/json"));
                        (status, inspected.clone())
                    };
                    let body = body.to_string();
                    socket.write_all(format!("HTTP/1.1 {code} Result\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
                }
            });
            let docker = bollard::Docker::connect_with_http(
                &format!("http://{address}"),
                3,
                bollard::API_DEFAULT_VERSION,
            )
            .unwrap();
            let result =
                super::refuse_other_writers(&docker, "workspace", "parent", "worker").await;
            server.abort();
            assert_eq!(result.is_ok(), allowed, "status={status}");
        }
    }

    use super::*;

    #[test]
    fn pause_authority_requires_exact_native_identity_owner_and_execution_state() {
        let valid = serde_json::json!({
            "Id":"immutable-source",
            "Config":{"Labels":{(CREDENTIAL_OWNER_LABEL):"native-owner"}},
            "State":{"Running":true,"Paused":false,"Restarting":false,"Dead":false,"StartedAt":"source-start"}
        });
        let source: ContainerInspectResponse = serde_json::from_value(valid.clone()).unwrap();
        assert_eq!(
            verify_source(&source, "immutable-source", "native-owner", false).unwrap(),
            "source-start"
        );
        assert!(verify_source(&source, "successor", "native-owner", false).is_err());
        assert!(verify_source(&source, "immutable-source", "foreign", false).is_err());
        assert!(verify_source(&source, "immutable-source", "native-owner", true).is_err());
        for (field, value) in [
            ("Running", false),
            ("Paused", true),
            ("Restarting", true),
            ("Dead", true),
        ] {
            let mut invalid = valid.clone();
            invalid["State"][field] = value.into();
            assert!(
                verify_source(
                    &serde_json::from_value(invalid).unwrap(),
                    "immutable-source",
                    "native-owner",
                    false
                )
                .is_err(),
                "{field}"
            );
        }
        assert!(
            verify_source(
                &ContainerInspectResponse::default(),
                "immutable-source",
                "native-owner",
                false
            )
            .is_err()
        );
    }
}
