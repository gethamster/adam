//! Provider-owned credential commands in separate Docker process and network namespaces.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use adam_definitions::sandbox::{SandboxCredentialCommandSession, SandboxSession};
use adam_definitions::{BoxError, BoxFuture};
use adam_sandbox::build_sandbox_session;
use bollard::Docker;
use bollard::models::{
    ContainerCreateBody, ContainerInspectResponse, HostConfig, Mount, MountType,
    VolumeCreateRequest,
};
use bollard::query_parameters::{
    CreateContainerOptions, RemoveContainerOptions, RemoveVolumeOptions,
};

use crate::backend::{DockerInternalSession, numeric_command_uid};
use crate::egress::DockerEgress;
use crate::exec::{ExecutionProfile, credential_image_env, exec_collect_as};
use crate::network::DENY_NETWORK;

pub(crate) const WORKSPACE_VOLUME_LABEL: &str = "adam.sandbox.workspace-volume";
const WORKSPACE_OWNER_LABEL: &str = "adam.sandbox.workspace-owner";
pub(crate) const CONTROL_OWNER_LABEL: &str = "adam.sandbox.credential-control-owner";
pub(crate) const CREDENTIAL_OWNER_LABEL: &str = "adam.sandbox.credential-owner-generation";
pub(crate) const VOLUME_GENERATION_LABEL: &str = "adam.sandbox.volume-generation";
const CONTROL_ROOT: &str = "/run/adam-credential-control";
pub(crate) const CONTROL_PATH: &str = "/run/adam-credential-control/leases";

pub(crate) fn volume_mount(name: &str, target: &str) -> Mount {
    Mount {
        source: Some(name.to_string()),
        target: Some(target.to_string()),
        typ: Some(MountType::VOLUME),
        read_only: Some(false),
        ..Default::default()
    }
}

pub(crate) async fn create_workspace_volume(
    docker: &Docker,
    generation: &str,
) -> Result<String, BoxError> {
    let name = format!("adam-workspace-{}", adam_sandbox_egress::random_token()?);
    docker
        .create_volume(VolumeCreateRequest {
            name: Some(name.clone()),
            labels: Some(HashMap::from([
                (WORKSPACE_OWNER_LABEL.to_string(), name.clone()),
                (CREDENTIAL_OWNER_LABEL.to_string(), generation.to_string()),
                (
                    VOLUME_GENERATION_LABEL.to_string(),
                    adam_sandbox_egress::random_token()?,
                ),
            ])),
            ..Default::default()
        })
        .await?;
    Ok(name)
}

pub(crate) async fn remove_workspace_volume(docker: &Docker, name: &str) -> Result<(), BoxError> {
    let volume = docker.inspect_volume(name).await?;
    if volume.labels.get(WORKSPACE_OWNER_LABEL).map(String::as_str) != Some(name) {
        return Err("Refusing to remove a workspace volume with unverified ownership.".into());
    }
    docker
        .remove_volume(name, Some(RemoveVolumeOptions::default()))
        .await?;
    Ok(())
}

pub(crate) async fn remove_control_volume(docker: &Docker, parent: &str) -> Result<(), BoxError> {
    let name = format!("adam-credential-control-{parent}");
    let volume = match docker.inspect_volume(&name).await {
        Ok(volume) => volume,
        Err(bollard::errors::Error::DockerResponseServerError {
            status_code: 404, ..
        }) => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    if volume.labels.get(CONTROL_OWNER_LABEL).map(String::as_str) != Some(parent) {
        return Err(
            "Refusing to remove a credential control volume with unverified ownership.".into(),
        );
    }
    docker
        .remove_volume(&name, Some(RemoveVolumeOptions::default()))
        .await?;
    Ok(())
}

/// Only host Docker metadata can establish that a workspace is independently mountable.
pub(crate) async fn workspace_volume(
    docker: &Docker,
    container: &str,
) -> Result<Option<String>, BoxError> {
    let info = docker.inspect_container(container, None).await?;
    let labels = info
        .config
        .and_then(|config| config.labels)
        .unwrap_or_default();
    let Some(name) = labels.get(WORKSPACE_VOLUME_LABEL).cloned() else {
        return Ok(None);
    };
    let generation = labels
        .get(CREDENTIAL_OWNER_LABEL)
        .ok_or("Workspace credential ownership is unknown.")?;
    let mounts = info.mounts.unwrap_or_default();
    if mounts
        .iter()
        .filter(|mount| mount.destination.as_deref() == Some("/workspace"))
        .count()
        != 1
        || !mounts.iter().any(|mount| {
            mount.destination.as_deref() == Some("/workspace")
                && mount.typ.as_deref() == Some("volume")
                && mount.name.as_deref() == Some(name.as_str())
                && mount.rw == Some(true)
        })
    {
        return Err("Sandbox workspace volume identity does not match host metadata.".into());
    }
    let volume = docker.inspect_volume(&name).await?;
    if volume.labels.get(WORKSPACE_OWNER_LABEL) != Some(&name)
        || volume.labels.get(CREDENTIAL_OWNER_LABEL) != Some(generation)
    {
        return Err("Sandbox workspace volume ownership cannot be verified.".into());
    }
    Ok(Some(name))
}

fn eligible_source(info: &ContainerInspectResponse) -> bool {
    let Some(host) = &info.host_config else {
        return false;
    };
    let uid = info
        .config
        .as_ref()
        .and_then(|config| config.user.as_deref())
        .and_then(numeric_command_uid);
    uid.is_some_and(|uid| uid > 0)
        && host.privileged == Some(false)
        && host.pid_mode.as_deref().is_none_or(str::is_empty)
        && host.userns_mode.as_deref().is_none_or(str::is_empty)
        && host.cap_add.as_ref().is_none_or(Vec::is_empty)
        && host.devices.as_ref().is_none_or(Vec::is_empty)
        && host.device_requests.as_ref().is_none_or(Vec::is_empty)
        && host.device_cgroup_rules.as_ref().is_none_or(Vec::is_empty)
        && host.binds.as_ref().is_none_or(Vec::is_empty)
        && host.volumes_from.as_ref().is_none_or(Vec::is_empty)
        && info.mounts.as_ref().is_some_and(|mounts| {
            mounts.len() == 1
                && mounts[0].destination.as_deref() == Some("/workspace")
                && mounts[0].typ.as_deref() == Some("volume")
        })
}

pub(crate) async fn verify_control(session: &DockerInternalSession) -> Result<String, BoxError> {
    if !matches!(session.execution_profile, ExecutionProfile::Credential) {
        return Err("Native credential controls require an isolated command handle.".into());
    }
    session
        .egress
        .ensure_credential_source_owner(&session.container_id)
        .await?;
    let info = session
        .docker
        .inspect_container(&session.container_id, None)
        .await?;
    let labels = info
        .config
        .as_ref()
        .and_then(|c| c.labels.as_ref())
        .ok_or("Credential control owner is unknown.")?;
    let parent = labels
        .get("adam.sandbox.session-container")
        .ok_or("Credential control source is unknown.")?;
    let volume = format!("adam-credential-control-{parent}");
    let control = session.docker.inspect_volume(&volume).await?;
    if labels.get("adam.sandbox.role").map(String::as_str) != Some("credential-command")
        || control.labels.get(CONTROL_OWNER_LABEL) != Some(parent)
        || control
            .labels
            .get(CREDENTIAL_OWNER_LABEL)
            .map(String::as_str)
            != Some(session.egress.credential_owner().await?)
        || !info.mounts.as_ref().is_some_and(|mounts| {
            mounts
                .iter()
                .filter(|m| m.destination.as_deref() == Some(CONTROL_ROOT))
                .count()
                == 1
                && mounts.iter().any(|m| {
                    m.destination.as_deref() == Some(CONTROL_ROOT)
                        && m.name.as_deref() == Some(volume.as_str())
                        && m.rw == Some(true)
                })
        })
    {
        return Err("Credential control volume ownership is unproven.".into());
    }
    Ok(parent.clone())
}

pub(crate) async fn open(
    source: &DockerInternalSession,
) -> Result<Option<Box<dyn SandboxCredentialCommandSession>>, BoxError> {
    source
        .egress
        .with_authority(async {
            let Some(image) = &source.credential_image else {
                return Ok(None);
            };
            let admission = source.egress.workspace_mutations.admission.lock().await;
            source
                .egress
                .shared_source_idle(&source.container_id)
                .await?;
            source
                .egress
                .workspace_mutations
                .ensure_source_unfenced(&source.container_id)?;
            source
                .egress
                .ensure_credential_source_owner(&source.container_id)
                .await?;
            let Some(workspace) = workspace_volume(&source.docker, &source.container_id).await?
            else {
                return Ok(None);
            };
            if !eligible_source(
                &source
                    .docker
                    .inspect_container(&source.container_id, None)
                    .await?,
            ) {
                return Ok(None);
            }
            // Resolve the authored image through the host daemon, then use only its immutable content ID.
            // The model's mutable session layer never supplies the command binaries or security config.
            let image = source.docker.inspect_image(image).await?;
            let user = image
                .config
                .as_ref()
                .and_then(|config| config.user.as_deref())
                .unwrap_or_default();
            let Some(_) = numeric_command_uid(user).filter(|uid| *uid > 0) else {
                return Ok(None);
            };
            if image.config.as_ref().is_some_and(|config| {
                config
                    .volumes
                    .as_ref()
                    .is_some_and(|volumes| !volumes.is_empty())
            }) {
                return Err(
                    "Credential command images must not declare additional volumes.".into(),
                );
            }
            let image_id = image
                .id
                .ok_or("Credential command image content identity is missing.")?;
            if !source
                .egress
                .initialize_credential_control(&source.container_id)
                .await?
            {
                return Ok(None);
            }
            let control = format!("adam-credential-control-{}", source.container_id);
            let name = format!(
                "adam-credential-command-{}",
                adam_sandbox_egress::random_token()?
            );
            let shared_epoch = source.egress.shared_epoch()?;
            let mut config = command_config(
                &image_id,
                user,
                &workspace,
                &control,
                &source.container_id,
                source.egress.credential_owner().await?,
                image
                    .config
                    .as_ref()
                    .and_then(|config| config.env.as_deref())
                    .unwrap_or_default(),
            );
            if let Some(epoch) = &shared_epoch {
                let labels = config.labels.as_mut().expect("command labels");
                labels.insert(crate::shared_authority::EPOCH_LABEL.into(), epoch.clone());
                labels.insert(WORKSPACE_VOLUME_LABEL.into(), workspace.clone());
            }
            let created = source
                .docker
                .create_container(
                    Some(CreateContainerOptions {
                        name: Some(name),
                        platform: String::new(),
                    }),
                    config,
                )
                .await?;
            if let Some(epoch) = &shared_epoch {
                let base = source
                    .egress
                    .current_base_network_policy(&source.container_id)
                    .await?
                    .ok_or("Shared Docker source base is unknown.")?;
                source
                    .egress
                    .create_shared_record(
                        &created.id,
                        &workspace,
                        Some(source.container_id.clone()),
                        epoch,
                        base,
                    )
                    .await?;
            }
            let state = Arc::new(CommandState {
                docker: source.docker.clone(),
                egress: source.egress.clone(),
                container_id: created.id,
                closed: tokio::sync::Mutex::new(false),
                closing: Arc::new(AtomicBool::new(false)),
            });
            // From this point every error and future cancellation owns immutable-ID cleanup.
            let handle = DockerCredentialCommandSession {
                state: state.clone(),
                parent_scope_id: source.container_id.clone(),
                session: build_sandbox_session(Arc::new(DockerInternalSession {
                    docker: source.docker.clone(),
                    egress: source.egress.clone(),
                    container_id: state.container_id.clone(),
                    id: state.container_id.clone(),
                    credential_image: None,
                    execution_profile: ExecutionProfile::Credential,
                })),
            };
            let prepared: Result<(), BoxError> = async {
                source
                    .docker
                    .start_container(&state.container_id, None)
                    .await?;
                // This host-requested root operation initializes only the private volume, before any lease.
                // Commands and all app tools still run as the image's positively verified nonroot user.
                let script = format!("set -e; mkdir -p {CONTROL_PATH}; chmod 1777 {CONTROL_PATH}");
                let (status, _, _) = exec_collect_as(
                    &source.docker,
                    &state.container_id,
                    vec!["/bin/sh".to_string(), "-c".to_string(), script],
                    None,
                    Some("0"),
                )
                .await?;
                if status != 0 {
                    return Err("Credential command control volume initialization failed.".into());
                }
                source
                    .egress
                    .register_credential_child(&source.container_id, &state.container_id)
                    .await?;
                Ok(())
            }
            .await;
            drop(admission);
            if let Err(error) = prepared {
                handle.close().await?;
                return Err(error);
            }
            Ok(Some(
                Box::new(handle) as Box<dyn SandboxCredentialCommandSession>
            ))
        })
        .await
}

fn command_config(
    image: &str,
    user: &str,
    workspace: &str,
    control: &str,
    parent: &str,
    owner: &str,
    image_env: &[String],
) -> ContainerCreateBody {
    ContainerCreateBody {
        image: Some(image.to_string()),
        user: Some(user.to_string()),
        working_dir: Some("/tmp".to_string()),
        env: Some(credential_image_env(image_env)),
        entrypoint: Some(vec![
            "/bin/bash".to_string(),
            "--noprofile".to_string(),
            "--norc".to_string(),
            "-p".to_string(),
        ]),
        cmd: Some(vec![
            "-c".to_string(),
            "exec /bin/sleep 2147483647".to_string(),
        ]),
        labels: Some(HashMap::from([
            (CREDENTIAL_OWNER_LABEL.to_string(), owner.to_string()),
            ("adam.sandbox".to_string(), "1".to_string()),
            (
                "adam.sandbox.role".to_string(),
                "credential-command".to_string(),
            ),
            (
                "adam.sandbox.session-container".to_string(),
                parent.to_string(),
            ),
        ])),
        host_config: Some(HostConfig {
            network_mode: Some(DENY_NETWORK.to_string()),
            // Empty PID mode creates a separate PID namespace. No parent namespace or socket is shared.
            pid_mode: Some(String::new()),
            ipc_mode: Some("private".to_string()),
            privileged: Some(false),
            readonly_rootfs: Some(true),
            cap_drop: Some(vec!["ALL".to_string()]),
            security_opt: Some(vec!["no-new-privileges:true".to_string()]),
            mounts: Some(vec![
                volume_mount(workspace, "/workspace"),
                volume_mount(control, CONTROL_ROOT),
            ]),
            tmpfs: Some(HashMap::from([
                (
                    "/tmp".to_string(),
                    "rw,nosuid,nodev,noexec,mode=1777".to_string(),
                ),
                (
                    "/etc/adam-egress".to_string(),
                    "rw,nosuid,nodev,noexec,mode=0755".to_string(),
                ),
            ])),
            ..Default::default()
        }),
        ..Default::default()
    }
}

struct CommandState {
    docker: Arc<Docker>,
    egress: Arc<DockerEgress>,
    container_id: String,
    closed: tokio::sync::Mutex<bool>,
    closing: Arc<AtomicBool>,
}

impl CommandState {
    async fn close(&self) -> Result<(), BoxError> {
        let mut closed = self.closed.lock().await;
        if *closed {
            return Ok(());
        }
        self.closing.store(true, Ordering::Release);
        self.egress
            .workspace_mutations
            .close_for_worker(&self.container_id)
            .await?;
        self.egress
            .with_authority(async {
                let _admission = self.egress.workspace_mutations.admission.lock().await;
                self.egress
                    .workspace_mutations
                    .ensure_worker_unfenced(&self.container_id)?;
                self.egress.forget(&self.container_id).await?;
                match self
                    .docker
                    .remove_container(
                        &self.container_id,
                        Some(RemoveContainerOptions {
                            force: true,
                            ..Default::default()
                        }),
                    )
                    .await
                {
                    Ok(())
                    | Err(bollard::errors::Error::DockerResponseServerError {
                        status_code: 404,
                        ..
                    }) => {}
                    Err(error) => return Err(error.into()),
                }
                self.egress.finish_shared_delete(&self.container_id).await?;
                *closed = true;
                Ok(())
            })
            .await
    }
}

struct DockerCredentialCommandSession {
    state: Arc<CommandState>,
    parent_scope_id: String,
    session: Arc<dyn SandboxSession>,
}

impl SandboxCredentialCommandSession for DockerCredentialCommandSession {
    fn parent_scope_id(&self) -> &str {
        &self.parent_scope_id
    }
    fn control_path(&self) -> &str {
        CONTROL_PATH
    }
    fn session(&self) -> Arc<dyn SandboxSession> {
        self.session.clone()
    }
    fn acquire_workspace_mutation_lease(
        &self,
    ) -> BoxFuture<
        '_,
        Result<Option<Box<dyn adam_definitions::sandbox::SandboxWorkspaceMutationLease>>, BoxError>,
    > {
        Box::pin(crate::egress::workspace_mutation::acquire(
            self.state.docker.clone(),
            self.state.egress.clone(),
            self.parent_scope_id.clone(),
            self.state.container_id.clone(),
            self.state.closing.clone(),
        ))
    }
    fn close(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(self.state.close())
    }
}

impl Drop for DockerCredentialCommandSession {
    fn drop(&mut self) {
        let state = self.state.clone();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                if let Err(error) = state.close().await {
                    tracing::error!(%error, "Isolated credential command cleanup failed");
                }
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn host_metadata_rejects_sources_that_could_observe_or_control_siblings() {
        let valid = serde_json::json!({
            "Config":{"User":"1001:1001"},
            "HostConfig":{"Privileged":false,"PidMode":""},
            "Mounts":[{"Type":"volume","Name":"owned-workspace","Destination":"/workspace","RW":true}]
        });
        assert!(eligible_source(
            &serde_json::from_value(valid.clone()).unwrap()
        ));
        for (field, value) in [
            ("Privileged", serde_json::json!(true)),
            ("PidMode", serde_json::json!("host")),
            ("PidMode", serde_json::json!("container:other")),
            ("UsernsMode", serde_json::json!("host")),
            ("CapAdd", serde_json::json!(["SYS_PTRACE"])),
            (
                "Binds",
                serde_json::json!(["/var/run/docker.sock:/var/run/docker.sock"]),
            ),
            ("VolumesFrom", serde_json::json!(["other"])),
            (
                "Devices",
                serde_json::json!([{"PathOnHost":"/dev/mem","PathInContainer":"/dev/mem","CgroupPermissions":"rwm"}]),
            ),
        ] {
            let mut info = valid.clone();
            info["HostConfig"][field] = value;
            assert!(
                !eligible_source(&serde_json::from_value(info).unwrap()),
                "{field}"
            );
        }
        for user in ["", "0", "root", "named"] {
            let mut info = valid.clone();
            info["Config"]["User"] = serde_json::json!(user);
            assert!(
                !eligible_source(&serde_json::from_value(info).unwrap()),
                "user {user}"
            );
        }
        let mut info = valid;
        info["Mounts"]
            .as_array_mut()
            .unwrap()
            .push(serde_json::json!({"Type":"bind","Destination":"/proc"}));
        assert!(!eligible_source(&serde_json::from_value(info).unwrap()));
        assert!(!eligible_source(&ContainerInspectResponse::default()));
    }

    #[tokio::test]
    async fn ordinary_rootfs_sessions_do_not_attempt_isolated_execution() {
        let docker = Arc::new(
            Docker::connect_with_http("http://127.0.0.1:1", 2, bollard::API_DEFAULT_VERSION)
                .unwrap(),
        );
        let source = DockerInternalSession {
            egress: Arc::new(DockerEgress::new(docker.clone(), "unused")),
            docker,
            container_id: "unreachable".into(),
            id: "source".into(),
            credential_image: None,
            execution_profile: ExecutionProfile::Ordinary,
        };
        assert!(open(&source).await.unwrap().is_none());
    }

    #[test]
    fn command_container_shares_only_attested_data_volumes() {
        let config = command_config(
            "sha256:content",
            "1001:1001",
            "workspace",
            "control",
            "parent",
            "owner-generation",
            &[],
        );
        assert_eq!(config.user.as_deref(), Some("1001:1001"));
        assert_eq!(config.working_dir.as_deref(), Some("/tmp"));
        let host = config.host_config.unwrap();
        assert_eq!(host.pid_mode.as_deref(), Some(""));
        assert_eq!(host.ipc_mode.as_deref(), Some("private"));
        assert_eq!(host.privileged, Some(false));
        assert_eq!(host.readonly_rootfs, Some(true));
        assert_eq!(host.cap_drop, Some(vec!["ALL".to_string()]));
        assert_eq!(
            host.security_opt,
            Some(vec!["no-new-privileges:true".to_string()])
        );
        assert!(host.binds.is_none());
        let mounts = host.mounts.unwrap();
        assert_eq!(mounts.len(), 2);
        assert!(
            mounts
                .iter()
                .all(|mount| mount.typ == Some(MountType::VOLUME))
        );
        assert_eq!(mounts[0].source.as_deref(), Some("workspace"));
        assert_eq!(mounts[1].target.as_deref(), Some(CONTROL_ROOT));
    }
}
