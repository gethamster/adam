//! [`FirecrackerClient`]: a minimal HTTP/1.1-over-Unix-socket client for Firecracker's REST API.
//!
//! Firecracker's control plane is HTTP served on a Unix domain socket (`--api-sock`); every call
//! here is a short-lived one-request-per-connection round trip (`Connection: close`), which keeps
//! the transport small enough to hand-roll rather than pull in a full HTTP client stack just to
//! talk to a socket. Because the client only needs a socket path, it is exercised in tests against
//! [`fake::FakeFirecrackerServer`], an in-process Unix-socket server that scripts responses and
//! records the requests it received — no real `firecracker` binary needed.

use std::path::{Path, PathBuf};

use adam_definitions::BoxError;
use serde::Serialize;
use serde::de::DeserializeOwned;
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;

use super::types::{
    BootSource, Drive, InstanceAction, MachineConfig, NetworkInterface, SnapshotCreateParams,
    SnapshotLoadParams, VmState, VmStateValue, VsockDevice,
};

#[derive(Debug, Error)]
pub enum FirecrackerApiError {
    #[error("connecting to the Firecracker API socket at {path}: {source}")]
    Connect { path: PathBuf, source: BoxError },
    #[error("Firecracker API request failed: {0}")]
    Transport(#[from] std::io::Error),
    #[error("Firecracker returned a malformed HTTP response")]
    MalformedResponse,
    #[error("decoding Firecracker's JSON response: {0}")]
    Decode(#[from] serde_json::Error),
    /// A non-2xx response, with the `{"fault_message": ...}` body Firecracker sends.
    #[error("Firecracker API returned {status}: {fault_message}")]
    Fault { status: u16, fault_message: String },
}

/// A parsed HTTP/1.1 response: status code and raw body bytes.
struct HttpResponse {
    status: u16,
    body: Vec<u8>,
}

/// Sends one HTTP/1.1 request over a fresh connection to the Unix socket at `socket_path` and
/// returns the parsed response. `Connection: close` is always sent, and the response is read to
/// EOF, so this doesn't need to track `Content-Length` on the way in.
async fn send_request(
    socket_path: &Path,
    method: &str,
    path: &str,
    body: Option<&[u8]>,
) -> Result<HttpResponse, FirecrackerApiError> {
    let mut stream =
        UnixStream::connect(socket_path)
            .await
            .map_err(|error| FirecrackerApiError::Connect {
                path: socket_path.to_path_buf(),
                source: Box::new(error),
            })?;

    let mut head = format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n");
    if let Some(body) = body {
        head.push_str("Content-Type: application/json\r\n");
        head.push_str(&format!("Content-Length: {}\r\n", body.len()));
    }
    head.push_str("\r\n");

    stream.write_all(head.as_bytes()).await?;
    if let Some(body) = body {
        stream.write_all(body).await?;
    }
    // Half-close so the peer sees EOF on its read side and sends its response; we keep reading
    // ours below.
    stream.shutdown().await?;

    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await?;
    parse_http_response(&raw)
}

fn parse_http_response(raw: &[u8]) -> Result<HttpResponse, FirecrackerApiError> {
    let separator = b"\r\n\r\n";
    let split = raw
        .windows(separator.len())
        .position(|w| w == separator)
        .ok_or(FirecrackerApiError::MalformedResponse)?;
    let head =
        std::str::from_utf8(&raw[..split]).map_err(|_| FirecrackerApiError::MalformedResponse)?;
    let body = raw[split + separator.len()..].to_vec();

    let status_line = head
        .lines()
        .next()
        .ok_or(FirecrackerApiError::MalformedResponse)?;
    let status = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse::<u16>().ok())
        .ok_or(FirecrackerApiError::MalformedResponse)?;

    Ok(HttpResponse { status, body })
}

/// A small HTTP/1.1-over-Unix-socket client for one Firecracker instance's API socket.
pub struct FirecrackerClient {
    socket_path: PathBuf,
}

impl FirecrackerClient {
    pub fn new(socket_path: impl Into<PathBuf>) -> Self {
        Self {
            socket_path: socket_path.into(),
        }
    }

    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    async fn call<Req: Serialize>(
        &self,
        method: &str,
        path: &str,
        body: Option<&Req>,
    ) -> Result<Vec<u8>, FirecrackerApiError> {
        let encoded = body.map(serde_json::to_vec).transpose()?;
        let response = send_request(&self.socket_path, method, path, encoded.as_deref()).await?;
        if !(200..300).contains(&response.status) {
            let fault_message =
                serde_json::from_slice::<super::types::FirecrackerFault>(&response.body)
                    .map(|f| f.fault_message)
                    .unwrap_or_else(|_| String::from_utf8_lossy(&response.body).into_owned());
            return Err(FirecrackerApiError::Fault {
                status: response.status,
                fault_message,
            });
        }
        Ok(response.body)
    }

    async fn call_unit<Req: Serialize>(
        &self,
        method: &str,
        path: &str,
        body: Option<&Req>,
    ) -> Result<(), FirecrackerApiError> {
        self.call(method, path, body).await?;
        Ok(())
    }

    #[allow(dead_code)] // used by tests and by callers that inspect e.g. GET / for diagnostics
    async fn call_json<Resp: DeserializeOwned>(
        &self,
        method: &str,
        path: &str,
    ) -> Result<Resp, FirecrackerApiError> {
        let body = self.call::<()>(method, path, None).await?;
        Ok(serde_json::from_slice(&body)?)
    }

    pub async fn put_machine_config(
        &self,
        config: &MachineConfig,
    ) -> Result<(), FirecrackerApiError> {
        self.call_unit("PUT", "/machine-config", Some(config)).await
    }

    pub async fn put_boot_source(&self, boot: &BootSource) -> Result<(), FirecrackerApiError> {
        self.call_unit("PUT", "/boot-source", Some(boot)).await
    }

    pub async fn put_drive(&self, drive: &Drive) -> Result<(), FirecrackerApiError> {
        let path = format!("/drives/{}", drive.drive_id);
        self.call_unit("PUT", &path, Some(drive)).await
    }

    pub async fn put_network_interface(
        &self,
        iface: &NetworkInterface,
    ) -> Result<(), FirecrackerApiError> {
        let path = format!("/network-interfaces/{}", iface.iface_id);
        self.call_unit("PUT", &path, Some(iface)).await
    }

    pub async fn put_vsock(&self, vsock: &VsockDevice) -> Result<(), FirecrackerApiError> {
        self.call_unit("PUT", "/vsock", Some(vsock)).await
    }

    pub async fn start_instance(&self) -> Result<(), FirecrackerApiError> {
        self.call_unit("PUT", "/actions", Some(&InstanceAction::InstanceStart))
            .await
    }

    pub async fn patch_vm_state(&self, state: VmStateValue) -> Result<(), FirecrackerApiError> {
        self.call_unit("PATCH", "/vm", Some(&VmState { state }))
            .await
    }

    pub async fn create_snapshot(
        &self,
        params: &SnapshotCreateParams,
    ) -> Result<(), FirecrackerApiError> {
        self.call_unit("PUT", "/snapshot/create", Some(params))
            .await
    }

    pub async fn load_snapshot(
        &self,
        params: &SnapshotLoadParams,
    ) -> Result<(), FirecrackerApiError> {
        self.call_unit("PUT", "/snapshot/load", Some(params)).await
    }
}

/// An in-process fake Firecracker Unix-socket server, for testing [`FirecrackerClient`] without a
/// real `firecracker` binary: scripts a fixed sequence of `(status, json body)` responses and
/// records every request it receives (method, path, decoded JSON body) for assertions.
#[cfg(test)]
pub(crate) mod fake {
    use std::path::PathBuf;
    use std::sync::Arc;

    use parking_lot::Mutex;
    use tokio::net::UnixListener;
    use tokio::task::JoinHandle;

    #[derive(Clone, Debug, PartialEq)]
    pub struct RecordedRequest {
        pub method: String,
        pub path: String,
        pub body: Option<serde_json::Value>,
    }

    pub struct FakeFirecrackerServer {
        pub socket_path: PathBuf,
        pub requests: Arc<Mutex<Vec<RecordedRequest>>>,
        _task: JoinHandle<()>,
    }

    impl FakeFirecrackerServer {
        /// Starts listening and serves `responses` in order, one per accepted connection. A
        /// client request beyond the scripted list gets `500` with an empty fault message.
        pub async fn start(responses: Vec<(u16, serde_json::Value)>) -> Self {
            let dir = tempfile::tempdir().expect("tempdir");
            let socket_path = dir.path().join("firecracker.sock");
            let listener = UnixListener::bind(&socket_path).expect("bind fake firecracker socket");
            let requests = Arc::new(Mutex::new(Vec::new()));
            let requests_for_task = requests.clone();

            let task = tokio::spawn(async move {
                // Keep `dir` alive for the server's lifetime by moving it into the task.
                let _dir = dir;
                let mut responses = responses.into_iter();
                loop {
                    let Ok((mut stream, _)) = listener.accept().await else {
                        return;
                    };
                    use tokio::io::{AsyncReadExt, AsyncWriteExt};
                    let mut raw = Vec::new();
                    if stream.read_to_end(&mut raw).await.is_err() {
                        continue;
                    }
                    let Some((method, path, body)) = parse_request(&raw) else {
                        continue;
                    };
                    requests_for_task.lock().push(RecordedRequest {
                        method,
                        path,
                        body: body
                            .as_ref()
                            .filter(|b| !b.is_empty())
                            .and_then(|b| serde_json::from_slice(b).ok()),
                    });

                    let (status, json) = responses.next().unwrap_or((
                        500,
                        serde_json::json!({"fault_message": "no scripted response"}),
                    ));
                    let encoded = serde_json::to_vec(&json).unwrap_or_default();
                    let response = format!(
                        "HTTP/1.1 {status} {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        reason_phrase(status),
                        encoded.len()
                    );
                    let _ = stream.write_all(response.as_bytes()).await;
                    let _ = stream.write_all(&encoded).await;
                    let _ = stream.shutdown().await;
                }
            });

            Self {
                socket_path,
                requests,
                _task: task,
            }
        }
    }

    fn parse_request(raw: &[u8]) -> Option<(String, String, Option<Vec<u8>>)> {
        let separator = b"\r\n\r\n";
        let split = raw.windows(separator.len()).position(|w| w == separator)?;
        let head = std::str::from_utf8(&raw[..split]).ok()?;
        let body = raw[split + separator.len()..].to_vec();
        let request_line = head.lines().next()?;
        let mut parts = request_line.split_whitespace();
        let method = parts.next()?.to_string();
        let path = parts.next()?.to_string();
        Some((method, path, Some(body)))
    }

    fn reason_phrase(status: u16) -> &'static str {
        match status {
            200 => "OK",
            204 => "No Content",
            400 => "Bad Request",
            404 => "Not Found",
            500 => "Internal Server Error",
            _ => "Unknown",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::fake::FakeFirecrackerServer;
    use super::*;
    use crate::vm::types::{MemBackend, MemBackendType, SnapshotType};

    #[tokio::test]
    async fn put_machine_config_sends_expected_body_and_path() {
        let server = FakeFirecrackerServer::start(vec![(204, serde_json::json!({}))]).await;
        let client = FirecrackerClient::new(&server.socket_path);
        client
            .put_machine_config(&MachineConfig {
                vcpu_count: 2,
                mem_size_mib: 512,
                smt: None,
                track_dirty_pages: None,
            })
            .await
            .unwrap();

        let requests = server.requests.lock().clone();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].method, "PUT");
        assert_eq!(requests[0].path, "/machine-config");
        assert_eq!(
            requests[0].body,
            Some(serde_json::json!({"vcpu_count": 2, "mem_size_mib": 512}))
        );
    }

    #[tokio::test]
    async fn put_drive_targets_the_drive_id_path() {
        let server = FakeFirecrackerServer::start(vec![(204, serde_json::json!({}))]).await;
        let client = FirecrackerClient::new(&server.socket_path);
        client
            .put_drive(&Drive {
                drive_id: "rootfs".into(),
                path_on_host: "rootfs.ext4".into(),
                is_root_device: true,
                is_read_only: false,
                cache_type: None,
            })
            .await
            .unwrap();
        let requests = server.requests.lock().clone();
        assert_eq!(requests[0].path, "/drives/rootfs");
        assert_eq!(
            requests[0].body.as_ref().unwrap()["path_on_host"],
            "rootfs.ext4"
        );
    }

    #[tokio::test]
    async fn start_instance_sends_instance_start_action() {
        let server = FakeFirecrackerServer::start(vec![(204, serde_json::json!({}))]).await;
        let client = FirecrackerClient::new(&server.socket_path);
        client.start_instance().await.unwrap();
        let requests = server.requests.lock().clone();
        assert_eq!(requests[0].path, "/actions");
        assert_eq!(
            requests[0].body,
            Some(serde_json::json!({"action_type": "InstanceStart"}))
        );
    }

    #[tokio::test]
    async fn patch_vm_state_pauses_and_resumes() {
        let server = FakeFirecrackerServer::start(vec![
            (204, serde_json::json!({})),
            (204, serde_json::json!({})),
        ])
        .await;
        let client = FirecrackerClient::new(&server.socket_path);
        client.patch_vm_state(VmStateValue::Paused).await.unwrap();
        client.patch_vm_state(VmStateValue::Resumed).await.unwrap();
        let requests = server.requests.lock().clone();
        assert_eq!(
            requests[0].body,
            Some(serde_json::json!({"state": "Paused"}))
        );
        assert_eq!(
            requests[1].body,
            Some(serde_json::json!({"state": "Resumed"}))
        );
    }

    #[tokio::test]
    async fn create_and_load_snapshot_round_trip() {
        let server = FakeFirecrackerServer::start(vec![
            (204, serde_json::json!({})),
            (204, serde_json::json!({})),
        ])
        .await;
        let client = FirecrackerClient::new(&server.socket_path);
        client
            .create_snapshot(&SnapshotCreateParams {
                snapshot_type: SnapshotType::Full,
                snapshot_path: "vmstate.snap".into(),
                mem_file_path: "mem.snap".into(),
            })
            .await
            .unwrap();
        client
            .load_snapshot(&SnapshotLoadParams {
                snapshot_path: "vmstate.snap".into(),
                mem_backend: MemBackend {
                    backend_type: MemBackendType::File,
                    backend_path: "mem.snap".into(),
                },
                resume_vm: true,
            })
            .await
            .unwrap();
        let requests = server.requests.lock().clone();
        assert_eq!(requests[0].path, "/snapshot/create");
        assert_eq!(requests[1].path, "/snapshot/load");
        assert_eq!(requests[1].body.as_ref().unwrap()["resume_vm"], true);
    }

    #[tokio::test]
    async fn non_2xx_response_surfaces_fault_message() {
        let server = FakeFirecrackerServer::start(vec![(
            400,
            serde_json::json!({"fault_message": "invalid vcpu count"}),
        )])
        .await;
        let client = FirecrackerClient::new(&server.socket_path);
        let error = client
            .put_machine_config(&MachineConfig {
                vcpu_count: 0,
                mem_size_mib: 512,
                smt: None,
                track_dirty_pages: None,
            })
            .await
            .unwrap_err();
        match error {
            FirecrackerApiError::Fault {
                status,
                fault_message,
            } => {
                assert_eq!(status, 400);
                assert_eq!(fault_message, "invalid vcpu count");
            }
            other => panic!("expected Fault, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn connect_failure_on_a_missing_socket_is_reported() {
        let client = FirecrackerClient::new("/no/such/socket/adam-test.sock");
        let error = client.start_instance().await.unwrap_err();
        assert!(matches!(error, FirecrackerApiError::Connect { .. }));
    }
}
