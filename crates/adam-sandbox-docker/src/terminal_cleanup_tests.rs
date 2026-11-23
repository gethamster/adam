//! State-only cleanup against a deterministic Docker HTTP fixture, never a real daemon.

use std::collections::HashMap;
use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;

use adam_definitions::sandbox::{
    SandboxBackendSessionState, SandboxNetworkPolicy, SandboxTerminalReason,
};
use bollard::Docker;
use parking_lot::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::*;

const CONTAINER: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const SESSION: &str = "terminal-owner";
const KEY: &str = "persisted-opaque-session-key";
const WORKSPACE: &str = "adam-workspace-terminal-fixture";
const GENERATION: &str = "original-workspace-generation";

struct HostState {
    source: bool,
    volumes: HashMap<String, JsonValue>,
    requests: Vec<String>,
    fail_workspace_remove_once: bool,
    owner: String,
}

struct Fixture {
    directory: tempfile::TempDir,
    docker: Arc<Docker>,
    host: Arc<Mutex<HostState>>,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}

fn volume(name: &str, owner: &str, generation: &str, control: bool) -> JsonValue {
    let label = if control {
        CONTROL_OWNER_LABEL
    } else {
        "adam.sandbox.workspace-owner"
    };
    let scope = if control { CONTAINER } else { name };
    json!({
        "Name": name, "Driver": "local", "Mountpoint": "/synthetic/docker/workspace",
        "Labels": { (label): scope, (CREDENTIAL_OWNER_LABEL): owner,
            (VOLUME_GENERATION_LABEL): generation },
        "Options": {}, "Scope": "local"
    })
}

fn input() -> SandboxTerminalCleanupInput {
    SandboxTerminalCleanupInput {
        state: SandboxBackendSessionState {
            backend_name: "docker".into(),
            session_key: KEY.into(),
            metadata: json!({"containerId": CONTAINER, "workspaceVolume": WORKSPACE})
                .as_object()
                .unwrap()
                .clone(),
        },
        session_id: SESSION.into(),
        reason: SandboxTerminalReason::Completed,
    }
}

impl Fixture {
    async fn new(record: bool, control: bool) -> Self {
        let directory = tempfile::tempdir().unwrap();
        std::fs::set_permissions(directory.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let host = Arc::new(Mutex::new(HostState {
            source: true,
            volumes: HashMap::new(),
            requests: Vec::new(),
            fail_workspace_remove_once: false,
            owner: String::new(),
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let shared = host.clone();
        let server = tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let mut bytes = Vec::new();
                loop {
                    let mut chunk = [0; 4096];
                    let count = socket.read(&mut chunk).await.unwrap();
                    if count == 0 {
                        break;
                    }
                    bytes.extend_from_slice(&chunk[..count]);
                    if bytes.windows(4).any(|part| part == b"\r\n\r\n") {
                        break;
                    }
                }
                let line = String::from_utf8_lossy(&bytes)
                    .lines()
                    .next()
                    .unwrap()
                    .to_owned();
                let (status, body) = reply(&mut shared.lock(), &line);
                let body = body.to_string();
                let response = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                socket.write_all(response.as_bytes()).await.unwrap();
            }
        });
        let docker = Arc::new(
            Docker::connect_with_http(
                &format!("http://{address}"),
                2,
                bollard::API_DEFAULT_VERSION,
            )
            .unwrap(),
        );
        let fixture = Self {
            directory,
            docker,
            host,
            server,
        };
        let egress = fixture.reopen();
        let authority = egress.shared_authority.as_ref().unwrap();
        authority
            .run(&fixture.docker, async {
                let owner = authority.owner()?.to_owned();
                let mut host = fixture.host.lock();
                host.owner = owner.clone();
                host.volumes.insert(
                    WORKSPACE.into(),
                    volume(WORKSPACE, &owner, GENERATION, false),
                );
                if control {
                    let name = format!("adam-credential-control-{CONTAINER}");
                    host.volumes.insert(
                        name.clone(),
                        volume(&name, &owner, "control-generation", true),
                    );
                }
                drop(host);
                if record {
                    let mut state = authority.create(
                        CONTAINER,
                        WORKSPACE.into(),
                        None,
                        "source-generation".into(),
                        SandboxNetworkPolicy::DENY_ALL,
                    )?;
                    state.pending = false;
                    state.workspace_generation = Some(GENERATION.into());
                    if control {
                        state.control_volume = Some(format!("adam-credential-control-{CONTAINER}"));
                        state.control_generation = Some("control-generation".into());
                    }
                    authority.write(&state)?;
                }
                Ok(())
            })
            .await
            .unwrap();
        fixture.host.lock().requests.clear();
        fixture
    }

    fn reopen(&self) -> DockerEgress {
        DockerEgress::new(self.docker.clone(), "unused-terminal-fixture")
            .with_shared_state_directory(Some(self.directory.path().canonicalize().unwrap()))
    }

    fn record_path(&self) -> std::path::PathBuf {
        self.directory
            .path()
            .join(format!("source-{CONTAINER}.json"))
    }

    fn record(&self) -> Record {
        serde_json::from_slice(&std::fs::read(self.record_path()).unwrap()).unwrap()
    }

    fn deletes(&self) -> Vec<String> {
        self.host
            .lock()
            .requests
            .iter()
            .filter(|line| line.starts_with("DELETE "))
            .cloned()
            .collect()
    }

    fn assert_no_compute_creation(&self) {
        assert!(
            self.host
                .lock()
                .requests
                .iter()
                .all(|line| !line.starts_with("POST ")),
            "state-only terminal cleanup must never create, start, exec, or run setup"
        );
    }
}

fn reply(host: &mut HostState, line: &str) -> (&'static str, JsonValue) {
    host.requests.push(line.to_owned());
    let mut words = line.split_whitespace();
    let method = words.next().unwrap();
    let uri = words.next().unwrap().split('?').next().unwrap();
    if method == "GET" && uri.ends_with("/info") {
        return ("200 OK", json!({"ID":"terminal-fixture-daemon"}));
    }
    if let Some((_, resource)) = uri.split_once("/containers/") {
        if method == "GET"
            && (resource == format!("{CONTAINER}/json")
                || resource
                    == format!(
                        "{}/json",
                        crate::backend::DockerBackend::container_name(KEY)
                    ))
            && host.source
        {
            return (
                "200 OK",
                json!({
                    "Id":CONTAINER,
                    "Config":{"Labels":{
                        "adam.sandbox":"1", "adam.sandbox.role":"session",
                        "adam.sandbox.tag.sessionId":SESSION,
                        "adam.sandbox.shared-resource-generation":"source-generation",
                        "adam.sandbox.workspace-volume":WORKSPACE,
                        (CREDENTIAL_OWNER_LABEL):host.owner
                    }},
                    "Mounts":[{"Type":"volume","Name":WORKSPACE,"Destination":"/workspace","RW":true}]
                }),
            );
        }
        if method == "DELETE" && resource == CONTAINER && host.source {
            host.source = false;
            return ("200 OK", json!({}));
        }
    }
    if let Some((_, name)) = uri.split_once("/volumes/") {
        if method == "GET"
            && let Some(volume) = host.volumes.get(name)
        {
            return ("200 OK", volume.clone());
        }
        if method == "DELETE" {
            if name == WORKSPACE && host.fail_workspace_remove_once {
                host.fail_workspace_remove_once = false;
                return (
                    "500 Internal Server Error",
                    json!({"message":"injected volume removal failure"}),
                );
            }
            if host.volumes.remove(name).is_some() {
                return ("200 OK", json!({}));
            }
        }
    }
    (
        "404 Not Found",
        json!({"message":"fixture resource is absent"}),
    )
}

#[tokio::test]
async fn terminal_partial_delete_reopens_without_process_bindings_and_retains_lost_ack_proof() {
    let fixture = Fixture::new(true, true).await;
    fixture.host.lock().fail_workspace_remove_once = true;
    assert!(fixture.reopen().cleanup_terminal(input()).await.is_err());
    assert!(!fixture.host.lock().source);
    assert!(matches!(
        fixture.record().terminal_cleanup.unwrap().phase,
        TerminalPhase::Deleting
    ));
    assert!(fixture.host.lock().volumes.contains_key(WORKSPACE));

    // New provider object: no handle, epoch pin, live proxy, or local restore requirement.
    let recovered = fixture.reopen();
    assert!(recovered.shared_epochs.lock().is_empty());
    let proof = recovered.cleanup_terminal(input()).await.unwrap();
    assert!(fixture.host.lock().volumes.is_empty());
    assert!(matches!(
        fixture.record().terminal_cleanup.unwrap().phase,
        TerminalPhase::Completed
    ));

    // Simulate loss of the step ACK after the physical effects and completed record write.
    let delete_count = fixture.deletes().len();
    let retry_proof = fixture.reopen().cleanup_terminal(input()).await.unwrap();
    assert_eq!(retry_proof, proof);
    assert_eq!(fixture.deletes().len(), delete_count);
    assert!(
        fixture.record_path().exists(),
        "completion remains authoritative until ACK"
    );
    fixture
        .reopen()
        .acknowledge_terminal(input(), proof.clone())
        .await
        .unwrap();
    assert!(!fixture.record_path().exists());
    fixture
        .reopen()
        .acknowledge_terminal(input(), proof)
        .await
        .unwrap();
    assert_eq!(
        fixture.deletes().len(),
        delete_count,
        "ACK retirement has no Docker effects"
    );
    fixture.assert_no_compute_creation();
}

#[tokio::test]
async fn terminal_refuses_same_name_same_owner_volume_with_a_new_creation_generation() {
    for control in [false, true] {
        let fixture = Fixture::new(true, true).await;
        let name = if control {
            format!("adam-credential-control-{CONTAINER}")
        } else {
            WORKSPACE.into()
        };
        let owner = fixture.host.lock().owner.clone();
        fixture.host.lock().volumes.insert(
            name.clone(),
            volume(&name, &owner, "replacement-generation", control),
        );
        assert!(fixture.reopen().cleanup_terminal(input()).await.is_err());
        assert!(fixture.deletes().is_empty());
        assert!(fixture.host.lock().source);
        assert!(fixture.record().terminal_cleanup.is_none());
        fixture.assert_no_compute_creation();
    }
}

#[tokio::test]
async fn terminal_partial_retry_preserves_replacement_volume_in_the_same_provider_generation() {
    let fixture = Fixture::new(true, false).await;
    fixture.host.lock().fail_workspace_remove_once = true;
    assert!(fixture.reopen().cleanup_terminal(input()).await.is_err());
    let count = fixture.deletes().len();
    let owner = fixture.host.lock().owner.clone();
    fixture.host.lock().volumes.insert(
        WORKSPACE.into(),
        volume(WORKSPACE, &owner, "new-generation", false),
    );
    assert!(fixture.reopen().cleanup_terminal(input()).await.is_err());
    assert_eq!(fixture.deletes().len(), count);
    assert!(fixture.host.lock().volumes.contains_key(WORKSPACE));
    assert!(matches!(
        fixture.record().terminal_cleanup.unwrap().phase,
        TerminalPhase::Deleting
    ));
    fixture.assert_no_compute_creation();
}

#[tokio::test]
async fn terminal_missing_record_or_unmarked_missing_source_never_adopts_captured_state() {
    for private_record in [false, true] {
        let fixture = Fixture::new(private_record, false).await;
        fixture.host.lock().source = false;
        assert!(fixture.reopen().cleanup_terminal(input()).await.is_err());
        assert!(fixture.deletes().is_empty());
        assert!(fixture.host.lock().volumes.contains_key(WORKSPACE));
        assert_eq!(fixture.record_path().exists(), private_record);
        fixture.assert_no_compute_creation();
    }
}

#[tokio::test]
async fn legacy_live_source_without_creation_generation_still_binds_but_terminal_cleanup_refuses() {
    let fixture = Fixture::new(true, false).await;
    fixture.host.lock().volumes.get_mut(WORKSPACE).unwrap()["Labels"]
        .as_object_mut()
        .unwrap()
        .remove(VOLUME_GENERATION_LABEL);
    let egress = fixture.reopen();
    let authority = egress.shared_authority.as_ref().unwrap();
    authority
        .run_existing(&fixture.docker, async {
            let mut record = authority.read(CONTAINER)?;
            record.workspace_generation = None;
            authority.write(&record)
        })
        .await
        .unwrap();
    egress
        .with_authority(async { egress.bind_shared(CONTAINER).await })
        .await
        .unwrap();
    assert!(
        egress.shared_epochs.lock().contains_key(CONTAINER),
        "the preexisting live-source authority remains usable"
    );
    assert!(egress.cleanup_terminal(input()).await.is_err());
    assert!(fixture.deletes().is_empty());
    assert!(fixture.host.lock().source);
    assert!(fixture.record().terminal_cleanup.is_none());
}

#[tokio::test]
async fn terminal_ack_cannot_retire_another_session_or_epoch_and_cleanup_after_retirement_is_unknown()
 {
    let fixture = Fixture::new(true, false).await;
    let proof = fixture.reopen().cleanup_terminal(input()).await.unwrap();
    let mut foreign = input();
    foreign.session_id = "foreign-session".into();
    assert!(
        fixture
            .reopen()
            .acknowledge_terminal(foreign, proof.clone())
            .await
            .is_err()
    );
    let mut stale = proof.clone();
    stale["epoch"] = json!("another-epoch");
    assert!(
        fixture
            .reopen()
            .acknowledge_terminal(input(), stale)
            .await
            .is_err()
    );
    assert!(fixture.record_path().exists());
    fixture
        .reopen()
        .acknowledge_terminal(input(), proof)
        .await
        .unwrap();
    let count = fixture.deletes().len();
    assert!(fixture.reopen().cleanup_terminal(input()).await.is_err());
    assert_eq!(fixture.deletes().len(), count);
    fixture.assert_no_compute_creation();
}

/// Opt-in retained-VM proof. A stopped fixture container holds the workspace volume so the
/// provider's real DELETE succeeds for the source but volume removal fails with Docker's 409.
/// The test never pulls/builds an image or accesses a live model/provider.
#[tokio::test]
#[ignore = "requires explicit DOCKER_HOST and retained sha256 ADAM_ISOLATION_TEST_IMAGE"]
async fn native_terminal_partial_delete_cold_reopen_lost_ack_and_replacement_volume() {
    use crate::backend::DockerBackend;
    use crate::options::{DockerSandboxCreateOptions, DockerSandboxPullPolicy};
    use adam_definitions::sandbox::{
        SandboxBackend, SandboxBackendCreateInput, SandboxBackendRuntimeContext,
    };
    use bollard::models::{ContainerCreateBody, HostConfig, VolumeCreateRequest};

    assert!(
        !std::env::var("DOCKER_HOST")
            .expect("task-owned Docker endpoint")
            .is_empty()
    );
    let image = std::env::var("ADAM_ISOLATION_TEST_IMAGE").expect("retained immutable test image");
    assert!(
        image.starts_with("sha256:"),
        "reuse the retained image; never build or pull"
    );
    let root = tempfile::tempdir().unwrap();
    let authority_path = root.path().join("authority");
    std::fs::create_dir(&authority_path).unwrap();
    std::fs::set_permissions(&authority_path, std::fs::Permissions::from_mode(0o700)).unwrap();
    let options = DockerSandboxCreateOptions {
        image: Some(image.clone()),
        workspace_volume: true,
        shared_state_directory: Some(authority_path.canonicalize().unwrap()),
        pull_policy: Some(DockerSandboxPullPolicy::Never),
        network_policy: Some(SandboxNetworkPolicy::DENY_ALL),
        ..Default::default()
    };
    let docker = crate::daemon::connect().unwrap();
    let backend = DockerBackend::from_client(docker.clone(), options.clone());
    let key = format!(
        "terminal-native-{}",
        adam_sandbox_egress::random_token().unwrap()
    );
    let handle = backend
        .create(SandboxBackendCreateInput {
            template_key: None,
            session_key: key,
            existing_metadata: None,
            tags: Some(std::collections::BTreeMap::from([(
                "sessionId".into(),
                SESSION.into(),
            )])),
            runtime_context: SandboxBackendRuntimeContext {
                app_root: root.path().display().to_string(),
            },
        })
        .await
        .unwrap();
    let state = handle.capture_state().await.unwrap();
    let source = state.metadata["containerId"].as_str().unwrap().to_owned();
    let workspace = state.metadata["workspaceVolume"]
        .as_str()
        .unwrap()
        .to_owned();
    let record_path = authority_path.join(format!("source-{source}.json"));
    let target = SandboxTerminalCleanupInput {
        state,
        session_id: SESSION.into(),
        reason: SandboxTerminalReason::Completed,
    };
    let blocker = docker
        .create_container(
            None::<bollard::query_parameters::CreateContainerOptions>,
            ContainerCreateBody {
                image: Some(image),
                cmd: Some(vec!["/bin/true".into()]),
                host_config: Some(HostConfig {
                    mounts: Some(vec![crate::credential_command::volume_mount(
                        &workspace,
                        "/workspace",
                    )]),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .id;
    assert!(backend.cleanup_terminal(target.clone()).await.is_err());
    assert!(matches!(
        docker.inspect_container(&source, None).await,
        Err(bollard::errors::Error::DockerResponseServerError {
            status_code: 404,
            ..
        })
    ));
    let phase: Record = serde_json::from_slice(&std::fs::read(&record_path).unwrap()).unwrap();
    assert!(matches!(
        phase.terminal_cleanup.as_ref().unwrap().phase,
        TerminalPhase::Deleting
    ));
    assert!(docker.inspect_volume(&workspace).await.is_ok());
    docker
        .remove_container(
            &blocker,
            Some(RemoveContainerOptions {
                force: true,
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    drop(handle);
    drop(backend);

    // A new backend has no original handle, epoch binding or local policy maps.
    let reopened = DockerBackend::from_client(docker.clone(), options.clone());
    let proof = reopened.cleanup_terminal(target.clone()).await.unwrap();
    assert!(matches!(
        docker.inspect_volume(&workspace).await,
        Err(bollard::errors::Error::DockerResponseServerError {
            status_code: 404,
            ..
        })
    ));
    let completed: Record = serde_json::from_slice(&std::fs::read(&record_path).unwrap()).unwrap();
    assert!(matches!(
        completed.terminal_cleanup.as_ref().unwrap().phase,
        TerminalPhase::Completed
    ));

    // Same provider owner and same volume name are insufficient after a new creation.
    docker
        .create_volume(VolumeCreateRequest {
            name: Some(workspace.clone()),
            labels: Some(HashMap::from([
                ("adam.sandbox.workspace-owner".into(), workspace.clone()),
                (CREDENTIAL_OWNER_LABEL.into(), completed.owner.clone()),
                (
                    VOLUME_GENERATION_LABEL.into(),
                    "native-replacement-generation".into(),
                ),
            ])),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(reopened.cleanup_terminal(target.clone()).await.is_err());
    let replacement = docker.inspect_volume(&workspace).await.unwrap();
    assert_eq!(
        replacement
            .labels
            .get(VOLUME_GENERATION_LABEL)
            .map(String::as_str),
        Some("native-replacement-generation")
    );
    assert!(
        record_path.exists(),
        "foreign generation must not erase completion proof"
    );
    // Dispose only the replacement created explicitly by this fixture.
    docker
        .remove_volume(&workspace, Some(RemoveVolumeOptions::default()))
        .await
        .unwrap();
    let retried = DockerBackend::from_client(docker.clone(), options);
    assert_eq!(
        retried.cleanup_terminal(target.clone()).await.unwrap(),
        proof
    );
    assert!(
        record_path.exists(),
        "lost step ACK retains exact completion evidence"
    );
    retried
        .acknowledge_terminal_cleanup(target.clone(), proof.clone())
        .await
        .unwrap();
    assert!(!record_path.exists());
    retried
        .acknowledge_terminal_cleanup(target, proof)
        .await
        .unwrap();
}

#[tokio::test]
async fn terminal_key_lookup_is_read_only_and_requires_private_owner_authority() {
    let fixture = Fixture::new(true, false).await;
    let state = fixture
        .reopen()
        .lookup_terminal_state(SESSION, KEY)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(state, input().state);
    assert!(
        fixture
            .host
            .lock()
            .requests
            .iter()
            .all(|line| line.starts_with("GET "))
    );
    assert!(
        fixture
            .reopen()
            .lookup_terminal_state("foreign-owner", KEY)
            .await
            .is_err()
    );
    assert!(fixture.deletes().is_empty());
    assert!(fixture.record().terminal_cleanup.is_none());

    let unrecorded = Fixture::new(false, false).await;
    assert!(
        unrecorded
            .reopen()
            .lookup_terminal_state(SESSION, KEY)
            .await
            .is_err()
    );
    assert!(unrecorded.deletes().is_empty());
    assert!(unrecorded.host.lock().source);
}

#[tokio::test]
async fn terminal_key_lookup_absence_does_not_adopt_an_unmarked_record() {
    let fixture = Fixture::new(true, false).await;
    fixture.host.lock().source = false;
    assert!(
        fixture
            .reopen()
            .lookup_terminal_state(SESSION, KEY)
            .await
            .unwrap()
            .is_none()
    );
    assert!(fixture.record_path().exists());
    assert!(fixture.host.lock().volumes.contains_key(WORKSPACE));
    assert!(fixture.deletes().is_empty());
}

#[tokio::test]
async fn terminal_key_lookup_recovers_completed_private_proof_until_acknowledged() {
    let fixture = Fixture::new(true, false).await;
    let proof = fixture.reopen().cleanup_terminal(input()).await.unwrap();
    fixture.host.lock().requests.clear();
    assert_eq!(
        fixture
            .reopen()
            .lookup_terminal_state(SESSION, KEY)
            .await
            .unwrap(),
        Some(input().state)
    );
    assert!(
        fixture
            .host
            .lock()
            .requests
            .iter()
            .all(|line| line.starts_with("GET "))
    );
    assert!(
        fixture
            .reopen()
            .lookup_terminal_state("foreign-owner", KEY)
            .await
            .is_err()
    );
    fixture
        .reopen()
        .acknowledge_terminal(input(), proof)
        .await
        .unwrap();
    assert!(
        fixture
            .reopen()
            .lookup_terminal_state(SESSION, KEY)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn terminal_key_lookup_refuses_missing_or_corrupt_private_identity() {
    for corrupt in [false, true] {
        let fixture = Fixture::new(true, false).await;
        let identity = fixture.directory.path().join("identity.json");
        assert!(identity.exists());
        if corrupt {
            std::fs::write(&identity, b"malformed").unwrap();
        } else {
            std::fs::remove_file(&identity).unwrap();
        }
        assert!(
            fixture
                .reopen()
                .lookup_terminal_state(SESSION, KEY)
                .await
                .is_err()
        );
        assert!(fixture.deletes().is_empty());
        assert!(fixture.host.lock().source);
        assert!(fixture.record_path().exists());
    }
}
