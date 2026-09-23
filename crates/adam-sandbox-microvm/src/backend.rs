//! The Firecracker backend: [`MicrovmBackend`] (`SandboxBackend`), `MicrovmSandboxHandle`
//! (`SandboxBackendHandle`), and `MicrovmInternalSession` (`InternalSandboxSession`, built on
//! [`crate::guest_agent`]).
//!
//! # Session lifecycle
//!
//! - **`create` (no template)**: copy the golden `rootfs_path` into a fresh session directory,
//!   spawn `firecracker` there, `PUT` machine-config/boot-source/drive/network-interface/vsock,
//!   `InstanceStart`, then wait for the guest agent to answer `Ping` over vsock.
//! - **`create` (template)**: same, but the session directory is seeded by copying the
//!   template's `{rootfs.ext4, mem.snap, vmstate.snap}` triplet, and boot is `PUT /snapshot/load`
//!   instead of the five-call cold path (the snapshot state already encodes machine config, boot
//!   source, drives, network interface and vsock).
//! - **`create` (reattach)**: when persisted metadata says the session was cleanly `stop`ped and
//!   its session directory still has the triplet, `create` treats it exactly like the template
//!   path but loads the *session's own* snapshot instead of a template's — this is what lets a
//!   durable session's sandbox survive a worker restart.
//! - **`stop`/`shutdown`**: pause the VM (`PATCH /vm {state: Paused}`), snapshot it in place over
//!   the session directory's own triplet, then kill the Firecracker process. A later `create`
//!   reattaches from exactly that snapshot (see above) — this is the microVM equivalent of
//!   `adam-sandbox-docker`'s `stop_container` preserving reopen state, just backed by a real
//!   snapshot instead of a paused container filesystem.
//! - **`delete`**: kill the process (if still running), tear down the tap device, and remove the
//!   session directory.
//!
//! Every step that needs the Firecracker REST API goes through [`FirecrackerClient`]; every step
//! that touches the guest goes through [`GuestAgentClient`] over [`FirecrackerVsockConnector`].
//! Network policy (`set_network_policy`, and the initial attach in `create`/`prewarm`) is enforced
//! entirely host-side via [`crate::network`] — see that module's doc comment for why.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use adam_definitions::sandbox::{
    InternalSandboxSession, SandboxBackend, SandboxBackendCreateInput, SandboxBackendHandle,
    SandboxBackendPrewarmInput, SandboxBackendPrewarmResult, SandboxBackendSessionState,
    SandboxBootstrapContext, SandboxDeleteOptions, SandboxNetworkPolicy, SandboxProcess,
    SandboxRemovePathOptions, SandboxSession, SandboxSpawnOptions,
    SandboxTemplateNotProvisionedError,
};
use adam_definitions::{BoxError, BoxFuture, BoxStream};
use adam_sandbox::{build_sandbox_session, create_logging_sandbox_session, seed_workspace};
use bytes::Bytes;
use futures::StreamExt;
use parking_lot::Mutex as SyncMutex;
use tokio::sync::Mutex as AsyncMutex;

use crate::config::{MicrovmConfig, MicrovmNetworkConfig};
use crate::guest_agent::{GuestAgentClient, GuestConnector};
use crate::network::{self, HostIpCommandRunner, TapCommandRunner};
use crate::vm::client::FirecrackerClient;
use crate::vm::process::FirecrackerProcess;
use crate::vm::types::{
    BootSource, Drive, MachineConfig, MemBackend, MemBackendType, NetworkInterface,
    SnapshotCreateParams, SnapshotLoadParams, SnapshotType, VmStateValue, VsockDevice,
};
use crate::vm::vsock::FirecrackerVsockConnector;

pub const BACKEND_NAME: &str = "microvm";
const WORKSPACE_DIR: &str = "/workspace";
const ROOTFS_FILENAME: &str = "rootfs.ext4";
const MEM_FILENAME: &str = "mem.snap";
const VMSTATE_FILENAME: &str = "vmstate.snap";
const VSOCK_UDS_FILENAME: &str = "vsock.sock";
const DRIVE_ID: &str = "rootfs";
const NET_IFACE_ID: &str = "eth0";
const VSOCK_DEVICE_ID: &str = "vsock0";
/// Firecracker requires a guest CID >= 3 (0-2 are reserved); a single fixed value is fine since
/// each VM's vsock device has its own private address space — there is no host-wide CID registry
/// for sessions to collide in.
const VSOCK_GUEST_CID: u32 = 3;

/// The `use(options?)` closure `SandboxBootstrapContext` hands a `bootstrap` hook.
type UseTemplateFn = Arc<
    dyn Fn(
            Option<adam_protocol::JsonValue>,
        ) -> BoxFuture<'static, Result<Arc<dyn SandboxSession>, BoxError>>
        + Send
        + Sync,
>;

/// Firecracker sandbox backend.
pub struct MicrovmBackend {
    config: MicrovmConfig,
    tap_runner: Arc<dyn TapCommandRunner>,
}

impl MicrovmBackend {
    pub fn new(config: MicrovmConfig) -> Self {
        Self::with_tap_runner(config, Arc::new(HostIpCommandRunner))
    }

    /// For tests: swaps in a recording/fake [`TapCommandRunner`] instead of shelling out to `ip`.
    pub fn with_tap_runner(config: MicrovmConfig, tap_runner: Arc<dyn TapCommandRunner>) -> Self {
        Self { config, tap_runner }
    }

    fn session_dir(&self, session_key: &str) -> PathBuf {
        self.config
            .run_dir
            .join("sessions")
            .join(sanitize(session_key))
    }

    /// The directory a template snapshot is stored under. Besides adam's template build version,
    /// the key covers everything a snapshot restore depends on: the kernel, the base rootfs (path
    /// and on-disk identity, since it is rebuilt in place), boot args, and the machine shape.
    fn template_dir(&self, template_key: &str) -> PathBuf {
        let config = &self.config;
        let rootfs_identity = std::fs::metadata(&config.rootfs_path)
            .ok()
            .map(|metadata| {
                let modified = metadata
                    .modified()
                    .ok()
                    .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
                    .map(|elapsed| elapsed.as_nanos())
                    .unwrap_or_default();
                format!("{}:{modified}", metadata.len())
            })
            .unwrap_or_default();
        let base = format!(
            "{}|{}|{rootfs_identity}|{}|{}|{}",
            config.kernel_image_path.display(),
            config.rootfs_path.display(),
            config.boot_args,
            config.vcpu_count,
            config.mem_size_mib,
        );
        config
            .templates_dir
            .join(sanitize(&adam_sandbox::template_build_key(
                adam_sandbox::TemplateBuildKeyInput {
                    template_key,
                    backend_name: BACKEND_NAME,
                    base: Some(&base),
                },
            )))
    }
}

/// A directory/tap-safe name segment, mirroring `adam-sandbox-docker`'s `sanitize_tag`.
fn sanitize(value: &str) -> String {
    let sanitized: String = value
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '-') {
                c
            } else {
                '_'
            }
        })
        .collect();
    if sanitized.is_empty() {
        "k".to_string()
    } else {
        sanitized
    }
}

fn snapshot_triplet_present(dir: &Path) -> bool {
    dir.join(ROOTFS_FILENAME).exists()
        && dir.join(MEM_FILENAME).exists()
        && dir.join(VMSTATE_FILENAME).exists()
}

async fn copy_triplet(from: &Path, to: &Path) -> Result<(), BoxError> {
    for filename in [ROOTFS_FILENAME, MEM_FILENAME, VMSTATE_FILENAME] {
        tokio::fs::copy(from.join(filename), to.join(filename)).await?;
    }
    Ok(())
}

/// Whether `create`'s persisted metadata and the session directory agree that this is a reattach
/// to a session this backend itself previously `stop`ped (see [`MicrovmSandboxHandle::stop`]).
fn is_reattach(
    existing_metadata: &Option<serde_json::Map<String, adam_protocol::JsonValue>>,
    session_dir: &Path,
) -> bool {
    existing_metadata
        .as_ref()
        .and_then(|metadata| metadata.get("snapshotted"))
        .and_then(|value| value.as_bool())
        .unwrap_or(false)
        && snapshot_triplet_present(session_dir)
}

/// The five-call cold boot path: machine config, boot source, drive, network interface, vsock,
/// then `InstanceStart`. Not needed on the snapshot-load path, whose state already encodes all of
/// this.
async fn configure_and_boot(
    client: &FirecrackerClient,
    config: &MicrovmConfig,
    tap: &str,
) -> Result<(), BoxError> {
    client
        .put_machine_config(&MachineConfig {
            vcpu_count: config.vcpu_count,
            mem_size_mib: config.mem_size_mib,
            smt: None,
            track_dirty_pages: None,
        })
        .await?;
    client
        .put_boot_source(&BootSource {
            kernel_image_path: config.kernel_image_path.to_string_lossy().into_owned(),
            boot_args: Some(config.boot_args.clone()),
            initrd_path: None,
        })
        .await?;
    client
        .put_drive(&Drive {
            drive_id: DRIVE_ID.to_string(),
            path_on_host: ROOTFS_FILENAME.to_string(),
            is_root_device: true,
            is_read_only: false,
            cache_type: None,
        })
        .await?;
    client
        .put_network_interface(&NetworkInterface {
            iface_id: NET_IFACE_ID.to_string(),
            host_dev_name: tap.to_string(),
            guest_mac: Some(config.network.guest_mac.clone()),
        })
        .await?;
    client
        .put_vsock(&VsockDevice {
            vsock_id: VSOCK_DEVICE_ID.to_string(),
            guest_cid: VSOCK_GUEST_CID,
            uds_path: VSOCK_UDS_FILENAME.to_string(),
        })
        .await?;
    client.start_instance().await?;
    Ok(())
}

async fn load_snapshot(client: &FirecrackerClient) -> Result<(), BoxError> {
    client
        .load_snapshot(&SnapshotLoadParams {
            snapshot_path: VMSTATE_FILENAME.to_string(),
            mem_backend: MemBackend {
                backend_type: MemBackendType::File,
                backend_path: MEM_FILENAME.to_string(),
            },
            resume_vm: true,
        })
        .await?;
    Ok(())
}

async fn pause_and_snapshot(client: &FirecrackerClient) -> Result<(), BoxError> {
    client.patch_vm_state(VmStateValue::Paused).await?;
    client
        .create_snapshot(&SnapshotCreateParams {
            snapshot_type: SnapshotType::Full,
            snapshot_path: VMSTATE_FILENAME.to_string(),
            mem_file_path: MEM_FILENAME.to_string(),
        })
        .await?;
    Ok(())
}

fn guest_connector(config: &MicrovmConfig, dir: &Path) -> Arc<dyn GuestConnector> {
    Arc::new(FirecrackerVsockConnector {
        uds_path: dir.join(VSOCK_UDS_FILENAME),
        guest_port: config.guest_agent_port,
    })
}

async fn wait_for_guest_agent(guest: &GuestAgentClient, timeout: Duration) -> Result<(), BoxError> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        match guest.ping().await {
            Ok(()) => return Ok(()),
            Err(error) => {
                if tokio::time::Instant::now() >= deadline {
                    return Err(
                        format!("guest agent did not answer within {timeout:?}: {error}").into(),
                    );
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

impl SandboxBackend for MicrovmBackend {
    fn name(&self) -> &str {
        BACKEND_NAME
    }

    fn create(
        &self,
        input: SandboxBackendCreateInput,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, BoxError>> {
        Box::pin(async move {
            let session_dir = self.session_dir(&input.session_key);
            tokio::fs::create_dir_all(&session_dir).await?;

            let tap = network::tap_name(&self.config.network.tap_prefix, &input.session_key);
            network::ensure_tap(self.tap_runner.as_ref(), &tap)?;
            network::apply_network_policy(
                self.tap_runner.as_ref(),
                &self.config.network,
                &tap,
                &SandboxNetworkPolicy::ALLOW_ALL,
            )?;

            let reattach = is_reattach(&input.existing_metadata, &session_dir);
            let process = if reattach {
                let process = FirecrackerProcess::spawn(&self.config, &session_dir).await?;
                let client = FirecrackerClient::new(&process.api_socket);
                load_snapshot(&client).await?;
                process
            } else if let Some(template_key) = &input.template_key {
                let template_dir = self.template_dir(template_key);
                if !snapshot_triplet_present(&template_dir) {
                    return Err(Box::new(SandboxTemplateNotProvisionedError {
                        backend_name: BACKEND_NAME.to_string(),
                        template_key: template_key.clone(),
                    }) as BoxError);
                }
                copy_triplet(&template_dir, &session_dir).await?;
                let process = FirecrackerProcess::spawn(&self.config, &session_dir).await?;
                let client = FirecrackerClient::new(&process.api_socket);
                load_snapshot(&client).await?;
                process
            } else {
                tokio::fs::copy(&self.config.rootfs_path, session_dir.join(ROOTFS_FILENAME))
                    .await?;
                let process = FirecrackerProcess::spawn(&self.config, &session_dir).await?;
                let client = FirecrackerClient::new(&process.api_socket);
                configure_and_boot(&client, &self.config, &tap).await?;
                process
            };

            let guest = GuestAgentClient::new(guest_connector(&self.config, &session_dir));
            wait_for_guest_agent(&guest, Duration::from_secs(10)).await?;

            let session = build_sandbox_session(Arc::new(MicrovmInternalSession {
                id: input.session_key.clone(),
                guest,
                tap: tap.clone(),
                tap_runner: self.tap_runner.clone(),
                network: self.config.network.clone(),
            }));

            Ok(Box::new(MicrovmSandboxHandle {
                process: AsyncMutex::new(Some(process)),
                session,
                session_dir,
                tap,
                tap_runner: self.tap_runner.clone(),
                session_key: input.session_key,
                stopped: SyncMutex::new(false),
            }) as Box<dyn SandboxBackendHandle>)
        })
    }

    fn prewarm(
        &self,
        input: SandboxBackendPrewarmInput,
    ) -> BoxFuture<'_, Result<SandboxBackendPrewarmResult, BoxError>> {
        Box::pin(async move {
            let template_dir = self.template_dir(&input.template_key);
            if snapshot_triplet_present(&template_dir) {
                return Ok(SandboxBackendPrewarmResult { reused: true });
            }
            tokio::fs::create_dir_all(&template_dir).await?;
            tokio::fs::copy(&self.config.rootfs_path, template_dir.join(ROOTFS_FILENAME)).await?;

            // A dedicated tap for the prewarm boot; templates don't keep a live network
            // attachment, so it is torn down again once the snapshot is captured.
            let tap = network::tap_name(
                &format!("{}pw-", self.config.network.tap_prefix),
                &input.template_key,
            );
            network::ensure_tap(self.tap_runner.as_ref(), &tap)?;
            network::apply_network_policy(
                self.tap_runner.as_ref(),
                &self.config.network,
                &tap,
                &SandboxNetworkPolicy::ALLOW_ALL,
            )?;

            let mut process = FirecrackerProcess::spawn(&self.config, &template_dir).await?;
            let client = FirecrackerClient::new(&process.api_socket);

            let outcome: Result<(), BoxError> = async {
                configure_and_boot(&client, &self.config, &tap).await?;
                let guest = GuestAgentClient::new(guest_connector(&self.config, &template_dir));
                wait_for_guest_agent(&guest, Duration::from_secs(15)).await?;

                let session = build_sandbox_session(Arc::new(MicrovmInternalSession {
                    id: input.template_key.clone(),
                    guest,
                    tap: tap.clone(),
                    tap_runner: self.tap_runner.clone(),
                    network: self.config.network.clone(),
                }));
                let logging = create_logging_sandbox_session(session, input.log.clone());

                // Seed files are written first so `bootstrap` can build on the authored workspace.
                seed_workspace(logging.as_ref(), &input.seed_files).await?;
                if let Some(bootstrap) = input.bootstrap {
                    let template_session = logging.clone();
                    let use_template: UseTemplateFn = Arc::new(move |_options| {
                        let session = template_session.clone();
                        Box::pin(async move { Ok(session) })
                    });
                    bootstrap(SandboxBootstrapContext { use_template }).await?;
                }

                pause_and_snapshot(&client).await
            }
            .await;

            let _ = process.kill().await;
            let _ = network::delete_tap(self.tap_runner.as_ref(), &tap);

            if let Err(error) = outcome {
                let _ = tokio::fs::remove_dir_all(&template_dir).await;
                return Err(error);
            }
            Ok(SandboxBackendPrewarmResult { reused: false })
        })
    }
}

struct MicrovmSandboxHandle {
    process: AsyncMutex<Option<FirecrackerProcess>>,
    session: Arc<dyn SandboxSession>,
    session_dir: PathBuf,
    tap: String,
    tap_runner: Arc<dyn TapCommandRunner>,
    session_key: String,
    /// Set once `stop`/`shutdown` has snapshotted the VM in place, so `capture_state` can tell a
    /// later `create` to reattach from the session directory's own snapshot instead of cold- or
    /// template-booting.
    stopped: SyncMutex<bool>,
}

impl SandboxBackendHandle for MicrovmSandboxHandle {
    fn session(&self) -> Arc<dyn SandboxSession> {
        self.session.clone()
    }

    fn use_session(
        &self,
        _options: Option<adam_protocol::JsonValue>,
    ) -> BoxFuture<'_, Result<Arc<dyn SandboxSession>, BoxError>> {
        let session = self.session.clone();
        Box::pin(async move { Ok(session) })
    }

    fn capture_state(&self) -> BoxFuture<'_, Result<SandboxBackendSessionState, BoxError>> {
        let mut metadata = serde_json::Map::new();
        metadata.insert(
            "tap".to_string(),
            serde_json::Value::String(self.tap.clone()),
        );
        metadata.insert(
            "snapshotted".to_string(),
            serde_json::Value::Bool(*self.stopped.lock()),
        );
        let backend_name = BACKEND_NAME.to_string();
        let session_key = self.session_key.clone();
        Box::pin(async move {
            Ok(SandboxBackendSessionState {
                backend_name,
                metadata,
                session_key,
            })
        })
    }

    fn delete(&self, _options: SandboxDeleteOptions) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move {
            if let Some(mut process) = self.process.lock().await.take() {
                let _ = process.kill().await;
            }
            network::delete_tap(self.tap_runner.as_ref(), &self.tap)?;
            let _ = tokio::fs::remove_dir_all(&self.session_dir).await;
            Ok(())
        })
    }

    fn stop(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move {
            let mut guard = self.process.lock().await;
            if let Some(process) = guard.as_ref() {
                let client = FirecrackerClient::new(&process.api_socket);
                pause_and_snapshot(&client).await?;
            }
            if let Some(mut process) = guard.take() {
                process.kill().await?;
            }
            *self.stopped.lock() = true;
            Ok(())
        })
    }

    fn shutdown(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        // Preserve the session directory and tap (a durable session must remain reattachable);
        // pausing and snapshotting in place is exactly what lets `create` reattach afterward, the
        // same call `stop` makes.
        self.stop()
    }
}

struct MicrovmInternalSession {
    id: String,
    guest: GuestAgentClient,
    tap: String,
    tap_runner: Arc<dyn TapCommandRunner>,
    network: MicrovmNetworkConfig,
}

impl InternalSandboxSession for MicrovmInternalSession {
    fn id(&self) -> &str {
        &self.id
    }

    fn resolve_path(&self, path: &str) -> String {
        if path.starts_with('/') {
            path.to_string()
        } else {
            format!("{WORKSPACE_DIR}/{path}")
        }
    }

    fn spawn(
        &self,
        options: SandboxSpawnOptions,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
        Box::pin(async move { self.guest.spawn(options).await })
    }

    fn read_file(
        &self,
        path: &str,
    ) -> BoxFuture<'_, Result<Option<BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>> {
        let path = path.to_string();
        Box::pin(async move {
            let Some(bytes) = self.guest.read_file(&path).await? else {
                return Ok(None);
            };
            Ok(Some(
                futures::stream::once(async move { Ok(bytes) }).boxed(),
            ))
        })
    }

    fn write_file(
        &self,
        path: &str,
        data: BoxStream<'static, Result<Bytes, BoxError>>,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        let path = path.to_string();
        Box::pin(async move {
            let bytes = adam_sandbox::session_builder::stream_to_bytes(data).await?;
            self.guest.write_file(&path, bytes).await
        })
    }

    fn remove_path(
        &self,
        options: SandboxRemovePathOptions,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move { self.guest.remove_path(options).await })
    }

    fn set_network_policy(
        &self,
        policy: SandboxNetworkPolicy,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        let result = network::apply_network_policy(
            self.tap_runner.as_ref(),
            &self.network,
            &self.tap,
            &policy,
        );
        Box::pin(async move { result })
    }
}

#[cfg(test)]
mod tests {
    use adam_definitions::sandbox::{
        SandboxBackendRuntimeContext, SandboxReadTextFileOptions, SandboxRunOptions,
    };

    use super::*;

    #[derive(Default)]
    struct RecordingTapRunner {
        calls: SyncMutex<Vec<Vec<String>>>,
    }
    impl TapCommandRunner for RecordingTapRunner {
        fn exists(&self, _tap: &str) -> bool {
            false
        }
        fn run(&self, argv: &[String]) -> Result<(), BoxError> {
            self.calls.lock().push(argv.to_vec());
            Ok(())
        }
    }

    fn sample_config(tmp: &Path) -> MicrovmConfig {
        MicrovmConfig {
            firecracker_bin: PathBuf::from("/usr/bin/firecracker"),
            jailer: None,
            kernel_image_path: PathBuf::from("/var/lib/adam/vmlinux"),
            boot_args: "console=ttyS0".into(),
            rootfs_path: tmp.join("golden-rootfs.ext4"),
            vcpu_count: 2,
            mem_size_mib: 512,
            run_dir: tmp.join("run"),
            templates_dir: tmp.join("templates"),
            guest_agent_port: 52,
            network: MicrovmNetworkConfig::default(),
        }
    }

    #[test]
    fn sanitize_replaces_unsafe_characters() {
        assert_eq!(sanitize("sess/../key"), "sess_.._key");
        assert_eq!(sanitize(""), "k");
    }

    #[test]
    fn backend_reports_its_registry_name() {
        let dir = tempfile::tempdir().unwrap();
        let backend = MicrovmBackend::with_tap_runner(
            sample_config(dir.path()),
            Arc::new(RecordingTapRunner::default()),
        );
        assert_eq!(backend.name(), BACKEND_NAME);
    }

    #[test]
    fn is_reattach_requires_both_the_flag_and_the_files() {
        let dir = tempfile::tempdir().unwrap();
        let session_dir = dir.path().join("session");
        std::fs::create_dir_all(&session_dir).unwrap();

        let mut metadata = serde_json::Map::new();
        metadata.insert("snapshotted".to_string(), serde_json::Value::Bool(true));
        assert!(!is_reattach(&Some(metadata.clone()), &session_dir));

        for filename in [ROOTFS_FILENAME, MEM_FILENAME, VMSTATE_FILENAME] {
            std::fs::write(session_dir.join(filename), b"x").unwrap();
        }
        assert!(is_reattach(&Some(metadata.clone()), &session_dir));

        let mut not_snapshotted = serde_json::Map::new();
        not_snapshotted.insert("snapshotted".to_string(), serde_json::Value::Bool(false));
        assert!(!is_reattach(&Some(not_snapshotted), &session_dir));
        assert!(!is_reattach(&None, &session_dir));
    }

    #[tokio::test]
    async fn prewarm_reuses_an_existing_template_without_booting_anything() {
        let dir = tempfile::tempdir().unwrap();
        let backend = MicrovmBackend::with_tap_runner(
            sample_config(dir.path()),
            Arc::new(RecordingTapRunner::default()),
        );
        let template_dir = backend.template_dir("tpl-a");
        tokio::fs::create_dir_all(&template_dir).await.unwrap();
        for filename in [ROOTFS_FILENAME, MEM_FILENAME, VMSTATE_FILENAME] {
            tokio::fs::write(template_dir.join(filename), b"x")
                .await
                .unwrap();
        }

        let result = backend
            .prewarm(SandboxBackendPrewarmInput {
                template_key: "tpl-a".into(),
                bootstrap: None,
                log: None,
                runtime_context: SandboxBackendRuntimeContext {
                    app_root: "/app".into(),
                },
                seed_files: vec![],
            })
            .await
            .unwrap();
        assert!(result.reused);
    }

    #[tokio::test]
    async fn create_without_a_template_or_binary_fails_cleanly_instead_of_hanging() {
        // No real `firecracker` binary at the configured path: `FirecrackerProcess::spawn` must
        // surface a clear error rather than the call hanging or panicking. This is the only
        // `create`/`prewarm` behavior this crate's unit tests can exercise without
        // `ADAM_TEST_FIRECRACKER=1` + Linux + a real `firecracker` binary (see the README).
        let dir = tempfile::tempdir().unwrap();
        let config = sample_config(dir.path());
        tokio::fs::write(&config.rootfs_path, b"golden")
            .await
            .unwrap();
        let backend =
            MicrovmBackend::with_tap_runner(config, Arc::new(RecordingTapRunner::default()));

        let result = backend
            .create(SandboxBackendCreateInput {
                template_key: None,
                session_key: "sess-1".into(),
                existing_metadata: None,
                tags: None,
                runtime_context: SandboxBackendRuntimeContext {
                    app_root: "/app".into(),
                },
            })
            .await;
        let error = match result {
            Ok(_) => panic!("expected create() to fail without a real firecracker binary"),
            Err(error) => error,
        };
        assert!(error.to_string().to_lowercase().contains("spawning"));
    }

    /// Full lifecycle test against a fake guest agent connector wired directly into a hand-built
    /// [`MicrovmInternalSession`] (bypassing `FirecrackerProcess`/`FirecrackerClient`, which need
    /// a real `firecracker` binary): confirms the `InternalSandboxSession` → public
    /// `SandboxSession` bridge (`adam_sandbox::build_sandbox_session`) works end-to-end for this
    /// backend the same way `adam-sandbox-docker`'s equivalent test does.
    #[tokio::test]
    async fn internal_session_round_trips_through_the_public_sandbox_session_api() {
        let guest_root = tempfile::tempdir().unwrap();
        let guest = GuestAgentClient::new(Arc::new(crate::guest_agent::InProcessGuestConnector {
            root: guest_root.path().to_path_buf(),
        }));
        let tap_runner = Arc::new(RecordingTapRunner::default());
        let session = build_sandbox_session(Arc::new(MicrovmInternalSession {
            id: "sess-1".into(),
            guest,
            tap: "tap0".into(),
            tap_runner: tap_runner.clone(),
            network: MicrovmNetworkConfig::default(),
        }));

        session
            .write_text_file("hello.txt", "microvm-hi".to_string())
            .await
            .unwrap();
        let read = session
            .read_text_file(SandboxReadTextFileOptions {
                path: "hello.txt".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(read.as_deref(), Some("microvm-hi"));

        let result = session
            .run(SandboxRunOptions::shell("echo run-ok"))
            .await
            .unwrap();
        assert_eq!(result.exit_code, 0);
        assert_eq!(result.stdout.trim(), "run-ok");

        session
            .set_network_policy(SandboxNetworkPolicy::DENY_ALL)
            .await
            .unwrap();
        let calls = tap_runner.calls.lock().clone();
        assert!(
            calls
                .iter()
                .any(|argv| argv.contains(&MicrovmNetworkConfig::default().deny_bridge))
        );
    }
}

/// Full-lifecycle tests against a **real** `firecracker` process and a real guest agent. These
/// only exist at all on Linux (the only OS this module's cfg allows), are additionally marked
/// `#[ignore]` so a plain `cargo test` never attempts one even on a Linux+KVM box, and skip
/// cleanly (not a failure) when `ADAM_TEST_FIRECRACKER=1` isn't set or the environment isn't fully
/// configured — mirroring `adam-sandbox-docker`'s `require_docker()` pattern. See the crate
/// README for the Linux/KVM/firecracker/kernel/rootfs setup these need and the command to run
/// them (`ADAM_TEST_FIRECRACKER=1 cargo test -p adam-sandbox-microvm -- --ignored`).
#[cfg(all(test, target_os = "linux"))]
mod firecracker_integration {
    use adam_definitions::sandbox::{
        SandboxBackendRuntimeContext, SandboxDeleteOptions, SandboxRunOptions,
    };
    use adam_sandbox::env::ProcessSandboxEnv;

    use super::*;
    use crate::config::config_from_env;
    use crate::network::HostIpCommandRunner;

    fn configured_backend() -> Option<MicrovmBackend> {
        if std::env::var("ADAM_TEST_FIRECRACKER").as_deref() != Ok("1") {
            eprintln!("skipping: ADAM_TEST_FIRECRACKER=1 not set");
            return None;
        }
        match config_from_env(&ProcessSandboxEnv) {
            Ok(config) => Some(MicrovmBackend::with_tap_runner(
                config,
                Arc::new(HostIpCommandRunner),
            )),
            Err(error) => {
                eprintln!("skipping: {error} (see the crate README's Linux setup)");
                None
            }
        }
    }

    #[tokio::test]
    #[ignore = "needs ADAM_TEST_FIRECRACKER=1, Linux, KVM, and a configured firecracker/kernel/rootfs — see the crate README"]
    async fn create_run_and_delete_round_trip_against_a_real_vm() {
        let Some(backend) = configured_backend() else {
            return;
        };

        let handle = backend
            .create(SandboxBackendCreateInput {
                template_key: None,
                session_key: format!("it-{}", std::process::id()),
                existing_metadata: None,
                tags: None,
                runtime_context: SandboxBackendRuntimeContext {
                    app_root: "/app".into(),
                },
            })
            .await
            .expect("create against a real firecracker");

        let session = handle.session();
        let result = session
            .run(SandboxRunOptions::shell("echo real-vm-ok"))
            .await
            .expect("run inside the real VM");
        assert_eq!(result.exit_code, 0);
        assert_eq!(result.stdout.trim(), "real-vm-ok");

        handle
            .delete(SandboxDeleteOptions::default())
            .await
            .expect("delete the real VM");
    }

    #[tokio::test]
    #[ignore = "needs ADAM_TEST_FIRECRACKER=1, Linux, KVM, and a configured firecracker/kernel/rootfs — see the crate README"]
    async fn stop_then_create_reattaches_from_the_snapshot() {
        let Some(backend) = configured_backend() else {
            return;
        };
        let session_key = format!("it-reattach-{}", std::process::id());

        let handle = backend
            .create(SandboxBackendCreateInput {
                template_key: None,
                session_key: session_key.clone(),
                existing_metadata: None,
                tags: None,
                runtime_context: SandboxBackendRuntimeContext {
                    app_root: "/app".into(),
                },
            })
            .await
            .expect("create against a real firecracker");
        handle
            .session()
            .write_text_file("marker.txt", "before-stop".to_string())
            .await
            .expect("write before stop");
        handle.stop().await.expect("stop");
        let state = handle.capture_state().await.expect("capture_state");

        let reattached = backend
            .create(SandboxBackendCreateInput {
                template_key: None,
                session_key,
                existing_metadata: Some(state.metadata),
                tags: None,
                runtime_context: SandboxBackendRuntimeContext {
                    app_root: "/app".into(),
                },
            })
            .await
            .expect("reattach after stop");
        let read = reattached
            .session()
            .read_text_file(adam_definitions::sandbox::SandboxReadTextFileOptions {
                path: "marker.txt".into(),
                ..Default::default()
            })
            .await
            .expect("read after reattach");
        assert_eq!(read.as_deref(), Some("before-stop"));

        reattached
            .delete(SandboxDeleteOptions::default())
            .await
            .expect("delete the reattached VM");
    }
}
