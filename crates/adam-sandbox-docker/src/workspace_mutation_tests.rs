//! Real Docker fixtures; synthetic workspace only, no credentials or external publication.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use adam_definitions::sandbox::{
    SandboxBackendRuntimeContext, SandboxCredentialCommandSession, SandboxCredentialOverlay,
    SandboxRunOptions,
};
use bollard::models::HostConfig;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::Notify;

use super::*;

fn input(key: &str) -> SandboxBackendCreateInput {
    SandboxBackendCreateInput {
        template_key: None,
        session_key: key.into(),
        existing_metadata: None,
        tags: None,
        runtime_context: SandboxBackendRuntimeContext {
            app_root: std::env::temp_dir().display().to_string(),
        },
    }
}

fn options() -> DockerSandboxCreateOptions {
    DockerSandboxCreateOptions {
        image: Some(
            std::env::var("ADAM_ISOLATION_TEST_IMAGE").expect("trusted numeric nonroot image"),
        ),
        workspace_volume: true,
        pull_policy: Some(DockerSandboxPullPolicy::Never),
        ..Default::default()
    }
}

async fn source(backend: &DockerBackend) -> (String, Box<dyn SandboxBackendHandle>) {
    let key = format!(
        "test-workspace-mutation-{}",
        adam_sandbox_egress::random_token().unwrap()
    );
    let handle = backend
        .create_with_credential_restore_requirement(
            input(&key),
            SandboxCredentialRestoreRequirement::NoBaseHeaderTransforms,
        )
        .await
        .unwrap();
    (key, handle)
}

async fn paused(docker: &Docker, parent: &str) -> bool {
    docker
        .inspect_container(parent, None)
        .await
        .unwrap()
        .state
        .unwrap()
        .paused
        .unwrap()
}

async fn wait_unpaused(docker: &Docker, parent: &str) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while paused(docker, parent).await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("retained native cleanup must resume the exact source");
}

fn overlay() -> SandboxCredentialOverlay {
    let SandboxNetworkPolicy::Allow { allow } = serde_json::from_value(serde_json::json!({"allow":{"api.github.com":[{
        "match":{"headers":[{"key":{"exact":"authorization"},"value":{"exact":"synthetic-placeholder"}}]},
        "transform":[{"headers":{"authorization":"synthetic-secret"}}]
    }]}})).unwrap() else { unreachable!() };
    SandboxCredentialOverlay {
        owner: "native-test".into(),
        lease_id: "synthetic-generation".into(),
        rules: allow,
    }
}

async fn revoke(command: &dyn SandboxCredentialCommandSession) {
    command
        .session()
        .remove_credential_overlay("native-test".into(), "synthetic-generation".into())
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires ADAM_ISOLATION_TEST_IMAGE and a task-owned Docker daemon"]
async fn workspace_mutation_revokes_credentials_fences_writers_and_releases_only_its_pause() {
    let backend = DockerBackend::with_options(options()).unwrap();
    let (key, source) = source(&backend).await;
    let command = source
        .session()
        .open_credential_command_session()
        .await
        .unwrap()
        .unwrap();
    let parent = command.parent_scope_id();
    command
        .session()
        .install_credential_overlay(overlay())
        .await
        .unwrap();
    assert!(command.acquire_workspace_mutation_lease().await.is_err());
    assert!(!paused(&backend.docker, parent).await);
    assert!(
        backend
            .egress
            .locally_has_credential_overlays(command.session().id())
    );
    revoke(command.as_ref()).await;
    source
        .session()
        .install_credential_overlay(overlay())
        .await
        .unwrap();
    assert!(command.acquire_workspace_mutation_lease().await.is_err());
    assert!(!paused(&backend.docker, parent).await);
    source
        .session()
        .remove_credential_overlay("native-test".into(), "synthetic-generation".into())
        .await
        .unwrap();
    let sibling = source
        .session()
        .open_credential_command_session()
        .await
        .unwrap()
        .unwrap();
    sibling
        .session()
        .install_credential_overlay(overlay())
        .await
        .unwrap();
    let sibling_id = sibling.session().id().to_string();
    let relay = backend
        .docker
        .inspect_container(&crate::egress::resource_names(&sibling_id).1, None)
        .await
        .unwrap()
        .id;
    assert!(command.acquire_workspace_mutation_lease().await.is_err());
    assert!(!paused(&backend.docker, parent).await);
    assert!(backend.egress.locally_has_credential_overlays(&sibling_id));
    assert_eq!(
        backend
            .docker
            .inspect_container(&crate::egress::resource_names(&sibling_id).1, None)
            .await
            .unwrap()
            .id,
        relay
    );
    sibling.close().await.unwrap();
    let writer = source.session().spawn(SandboxSpawnOptions::shell(
        "n=0; while :; do n=$((n+1)); printf '%s' \"$n\" > /workspace/mutation-counter; sleep 0.01; done",
    )).await.unwrap();
    command
        .session()
        .run(SandboxRunOptions::shell(
            "while test ! -s /workspace/mutation-counter; do sleep 0.01; done",
        ))
        .await
        .unwrap();
    let lease = command
        .acquire_workspace_mutation_lease()
        .await
        .unwrap()
        .unwrap();
    assert!(!lease.id().is_empty());
    assert!(paused(&backend.docker, parent).await);
    assert!(
        source
            .session()
            .open_credential_command_session()
            .await
            .is_err()
    );
    assert!(source.stop().await.is_err());
    assert!(
        source
            .delete(SandboxDeleteOptions::default())
            .await
            .is_err()
    );
    assert!(backend.create(input(&key)).await.is_err());
    assert!(
        command
            .session()
            .install_credential_overlay(overlay())
            .await
            .is_err()
    );
    assert!(
        source
            .session()
            .install_credential_overlay(overlay())
            .await
            .is_err()
    );
    assert!(paused(&backend.docker, parent).await);
    assert!(
        command
            .session()
            .set_network_policy(SandboxNetworkPolicy::Allow {
                allow: overlay().rules
            })
            .await
            .is_err()
    );
    source
        .session()
        .set_network_policy(SandboxNetworkPolicy::DENY_ALL)
        .await
        .unwrap();
    assert_eq!(
        backend.egress.remembered_policy(command.session().id()),
        Some(SandboxNetworkPolicy::DENY_ALL)
    );
    assert!(paused(&backend.docker, parent).await);
    let frozen = command.session().run(SandboxRunOptions::shell(
        "first=$(cat /workspace/mutation-counter); sleep 0.1; second=$(cat /workspace/mutation-counter); test \"$first\" = \"$second\"",
    )).await.unwrap();
    assert_eq!(
        frozen.exit_code, 0,
        "ordinary parent writer must be quiescent"
    );
    let written = command
        .session()
        .run(SandboxRunOptions::shell(
            "printf native-mutation > /workspace/mutation-proof",
        ))
        .await
        .unwrap();
    assert_eq!(written.exit_code, 0);
    lease.close().await.unwrap();
    assert!(!paused(&backend.docker, parent).await);
    writer.kill().await.unwrap();
    let _ = writer.wait().await;
    let successor = command
        .acquire_workspace_mutation_lease()
        .await
        .unwrap()
        .unwrap();
    assert_ne!(lease.id(), successor.id());
    lease.close().await.unwrap();
    drop(lease);
    assert!(
        paused(&backend.docker, parent).await,
        "stale close must never unpause a successor"
    );
    successor.close().await.unwrap();
    let read = source
        .session()
        .run(SandboxRunOptions::shell("cat /workspace/mutation-proof"))
        .await
        .unwrap();
    assert_eq!(read.stdout, "native-mutation");
    let dropped = command
        .acquire_workspace_mutation_lease()
        .await
        .unwrap()
        .unwrap();
    assert!(paused(&backend.docker, parent).await);
    drop(dropped);
    wait_unpaused(&backend.docker, parent).await;
    command.close().await.unwrap();
    source
        .delete(SandboxDeleteOptions::default())
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires ADAM_ISOLATION_TEST_IMAGE and a task-owned Docker daemon"]
async fn workspace_mutation_preserves_unknown_sharers_foreign_owners_and_existing_pauses() {
    let backend = DockerBackend::with_options(options()).unwrap();
    let (_, source) = source(&backend).await;
    let command = source
        .session()
        .open_credential_command_session()
        .await
        .unwrap()
        .unwrap();
    let parent = command.parent_scope_id();
    let volume = crate::credential_command::workspace_volume(&backend.docker, parent)
        .await
        .unwrap()
        .unwrap();
    let foreign = DockerBackend::with_options(options()).unwrap();
    assert!(
        crate::egress::workspace_mutation::acquire(
            backend.docker.clone(),
            foreign.egress.clone(),
            parent.into(),
            command.session().id().into(),
            Arc::new(AtomicBool::new(false))
        )
        .await
        .is_err()
    );
    assert!(!paused(&backend.docker, parent).await);
    backend.docker.pause_container(parent).await.unwrap();
    assert!(command.acquire_workspace_mutation_lease().await.is_err());
    assert!(
        paused(&backend.docker, parent).await,
        "a prior pause is never adopted or released"
    );
    backend.docker.unpause_container(parent).await.unwrap();
    let sharer = backend
        .docker
        .create_container(
            None::<CreateContainerOptions>,
            ContainerCreateBody {
                image: backend.options.image.clone().into(),
                entrypoint: Some(vec!["/bin/sleep".into()]),
                cmd: Some(vec!["30".into()]),
                host_config: Some(HostConfig {
                    mounts: Some(vec![crate::credential_command::volume_mount(
                        &volume, "/shared",
                    )]),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let before = backend
        .docker
        .inspect_container(&sharer.id, None)
        .await
        .unwrap();
    assert!(command.acquire_workspace_mutation_lease().await.is_err());
    let after = backend
        .docker
        .inspect_container(&sharer.id, None)
        .await
        .unwrap();
    assert_eq!(before.state.unwrap().status, after.state.unwrap().status);
    assert!(!paused(&backend.docker, parent).await);
    backend
        .docker
        .remove_container(&sharer.id, None)
        .await
        .unwrap();
    command.close().await.unwrap();
    source
        .delete(SandboxDeleteOptions::default())
        .await
        .unwrap();
}

/// Raw forwarding preserves Docker exec streams. Faults affect only the exact pause/unpause
/// response while the real daemon owns the real container; no provider authority is mocked.
struct DockerFaultProxy {
    docker: Docker,
    task: tokio::task::JoinHandle<()>,
    fail_unpause: Arc<AtomicBool>,
    hold_pause: Arc<AtomicBool>,
    pause_committed: Arc<Notify>,
    release_pause: Arc<Notify>,
    hold_unpause: Arc<AtomicBool>,
    unpause_committed: Arc<Notify>,
    release_unpause: Arc<Notify>,
}

impl Drop for DockerFaultProxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl DockerFaultProxy {
    async fn start() -> Self {
        let socket = std::env::var("DOCKER_HOST")
            .expect("task-owned unix Docker endpoint")
            .strip_prefix("unix://")
            .expect("unix daemon fixture")
            .to_string();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let fail_unpause = Arc::new(AtomicBool::new(false));
        let hold_pause = Arc::new(AtomicBool::new(false));
        let pause_committed = Arc::new(Notify::new());
        let release_pause = Arc::new(Notify::new());
        let hold_unpause = Arc::new(AtomicBool::new(false));
        let unpause_committed = Arc::new(Notify::new());
        let release_unpause = Arc::new(Notify::new());
        let flags = (
            fail_unpause.clone(),
            hold_pause.clone(),
            pause_committed.clone(),
            release_pause.clone(),
            hold_unpause.clone(),
            unpause_committed.clone(),
            release_unpause.clone(),
        );
        let task = tokio::spawn(async move {
            while let Ok((mut client, _)) = listener.accept().await {
                let socket = socket.clone();
                let flags = flags.clone();
                tokio::spawn(async move {
                    let mut request = Vec::new();
                    while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                        let mut buf = [0; 8192];
                        let n = client.read(&mut buf).await.unwrap();
                        if n == 0 {
                            return;
                        }
                        request.extend_from_slice(&buf[..n]);
                    }
                    let line = String::from_utf8_lossy(&request)
                        .lines()
                        .next()
                        .unwrap()
                        .to_string();
                    let unpause = line.contains("/unpause ");
                    let pause = line.contains("/pause ");
                    if unpause && flags.0.load(Ordering::Acquire) {
                        let body = r#"{"message":"synthetic native unpause transport failure"}"#;
                        client.write_all(format!("HTTP/1.1 500 Internal Server Error\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
                        return;
                    }
                    // Inspect every ordinary request rather than silently losing later faults
                    // to Hyper's connection pool. Preserve Docker's explicit exec upgrade.
                    let header_end = request.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
                    let headers = String::from_utf8_lossy(&request[..header_end]);
                    if !headers.to_ascii_lowercase().contains("upgrade:") {
                        let mut replaced = headers
                            .lines()
                            .filter(|line| {
                                !line.is_empty()
                                    && !line.to_ascii_lowercase().starts_with("connection:")
                            })
                            .collect::<Vec<_>>()
                            .join("\r\n");
                        replaced.push_str("\r\nConnection: close\r\n\r\n");
                        let mut bytes = replaced.into_bytes();
                        bytes.extend_from_slice(&request[header_end..]);
                        request = bytes;
                    }
                    let mut upstream = tokio::net::UnixStream::connect(socket).await.unwrap();
                    upstream.write_all(&request).await.unwrap();
                    if (pause && flags.1.load(Ordering::Acquire))
                        || (unpause && flags.4.load(Ordering::Acquire))
                    {
                        let mut response = Vec::new();
                        while !response.windows(4).any(|w| w == b"\r\n\r\n") {
                            let mut buf = [0; 4096];
                            let n = upstream.read(&mut buf).await.unwrap();
                            assert!(n > 0);
                            response.extend_from_slice(&buf[..n]);
                        }
                        assert!(String::from_utf8_lossy(&response).starts_with("HTTP/1.1 204"));
                        if pause {
                            flags.2.notify_one();
                            flags.3.notified().await;
                        } else {
                            flags.5.notify_one();
                            flags.6.notified().await;
                        }
                        let _ = client.write_all(&response).await;
                    }
                    let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
                });
            }
        });
        Self {
            docker: Docker::connect_with_http(
                &format!("http://{address}"),
                30,
                bollard::API_DEFAULT_VERSION,
            )
            .unwrap(),
            task,
            fail_unpause,
            hold_pause,
            pause_committed,
            release_pause,
            hold_unpause,
            unpause_committed,
            release_unpause,
        }
    }
}

#[tokio::test]
#[ignore = "requires ADAM_ISOLATION_TEST_IMAGE and a task-owned unix Docker daemon"]
async fn workspace_mutation_retains_cleanup_across_committed_pause_cancellation_and_failed_unpause()
{
    let proxy = DockerFaultProxy::start().await;
    let backend = DockerBackend::from_client(proxy.docker.clone(), options());
    let (_, source) = source(&backend).await;
    let command: Arc<dyn SandboxCredentialCommandSession> = source
        .session()
        .open_credential_command_session()
        .await
        .unwrap()
        .unwrap()
        .into();
    let parent = command.parent_scope_id().to_string();
    let direct = crate::daemon::connect().unwrap();
    let lease: Arc<dyn adam_definitions::sandbox::SandboxWorkspaceMutationLease> = command
        .acquire_workspace_mutation_lease()
        .await
        .unwrap()
        .unwrap()
        .into();
    proxy.fail_unpause.store(true, Ordering::Release);
    assert!(lease.close().await.is_err());
    assert!(paused(&direct, &parent).await);
    assert!(
        command.close().await.is_err(),
        "unknown cleanup must retain worker and native pause capability"
    );
    assert!(
        direct
            .inspect_container(command.session().id(), None)
            .await
            .unwrap()
            .state
            .unwrap()
            .running
            .unwrap()
    );
    proxy.fail_unpause.store(false, Ordering::Release);
    lease.close().await.unwrap();
    assert!(!paused(&direct, &parent).await);
    // Failed explicit close makes this worker unavailable to new operations. A fresh worker
    // exercises cancellation after Docker commits pause but before its response reaches the actor.
    command.close().await.unwrap();
    let command: Arc<dyn SandboxCredentialCommandSession> = source
        .session()
        .open_credential_command_session()
        .await
        .unwrap()
        .unwrap()
        .into();
    proxy.hold_pause.store(true, Ordering::Release);
    let task = tokio::spawn({
        let command = command.clone();
        async move { command.acquire_workspace_mutation_lease().await }
    });
    tokio::time::timeout(Duration::from_secs(10), proxy.pause_committed.notified())
        .await
        .unwrap();
    assert!(paused(&direct, &parent).await);
    task.abort();
    let _ = task.await;
    proxy.hold_pause.store(false, Ordering::Release);
    proxy.release_pause.notify_one();
    wait_unpaused(&direct, &parent).await;
    // A cancelled close also keeps the in-flight native unpause and final verification alive.
    let lease: Arc<dyn adam_definitions::sandbox::SandboxWorkspaceMutationLease> = command
        .acquire_workspace_mutation_lease()
        .await
        .unwrap()
        .unwrap()
        .into();
    proxy.hold_unpause.store(true, Ordering::Release);
    let close = tokio::spawn({
        let lease = lease.clone();
        async move { lease.close().await }
    });
    tokio::time::timeout(Duration::from_secs(10), proxy.unpause_committed.notified())
        .await
        .unwrap();
    close.abort();
    let _ = close.await;
    proxy.hold_unpause.store(false, Ordering::Release);
    proxy.release_unpause.notify_one();
    lease.close().await.unwrap();
    assert!(!paused(&direct, &parent).await);
    command.close().await.unwrap();
    source
        .delete(SandboxDeleteOptions::default())
        .await
        .unwrap();
}
