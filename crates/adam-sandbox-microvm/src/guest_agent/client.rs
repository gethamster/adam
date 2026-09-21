//! [`GuestAgentClient`]: opens one connection per call to the guest agent (real vsock in
//! production via a [`GuestConnector`] impl in [`crate::network`]/the backend, an in-process
//! `tokio::io::duplex` pair through [`InProcessGuestConnector`] in tests) and speaks
//! [`crate::guest_agent::protocol`].

use std::path::PathBuf;
use std::sync::Arc;

use adam_definitions::sandbox::{SandboxProcess, SandboxRemovePathOptions, SandboxSpawnOptions};
use adam_definitions::{BoxError, BoxFuture, BoxStream};
use base64::Engine;
use bytes::Bytes;
use futures::StreamExt;
use parking_lot::Mutex as SyncMutex;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, BufReader, WriteHalf};
use tokio::sync::{Mutex as AsyncMutex, mpsc, oneshot};

use super::protocol::{GuestFrame, GuestRequest, read_frame, write_frame};
use super::server::serve_connection;

/// One full-duplex byte connection to a guest agent. Implemented by the real vsock transport
/// (Linux) and by the in-process duplex pair tests use; the trait exists only so
/// [`GuestAgentClient`] doesn't care which.
pub trait GuestDuplex: AsyncRead + AsyncWrite + Unpin + Send + 'static {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send + 'static> GuestDuplex for T {}

/// Opens a fresh connection to a guest agent for one call.
pub trait GuestConnector: Send + Sync {
    fn connect(&self) -> BoxFuture<'_, Result<Box<dyn GuestDuplex>, BoxError>>;
}

/// A [`GuestConnector`] that never leaves this process: each `connect()` wires up a
/// `tokio::io::duplex` pair and spawns [`serve_connection`] on the server end, rooted at a fixed
/// directory. Stands in for a real vsock connection to a guest agent in every test in this crate
/// that doesn't require `ADAM_TEST_FIRECRACKER=1` — the exact same request-handling code
/// ([`serve_connection`]) that the shipped `guest/` binary runs.
pub struct InProcessGuestConnector {
    pub root: PathBuf,
}

impl GuestConnector for InProcessGuestConnector {
    fn connect(&self) -> BoxFuture<'_, Result<Box<dyn GuestDuplex>, BoxError>> {
        let root = self.root.clone();
        Box::pin(async move {
            let (client_end, server_end) = tokio::io::duplex(64 * 1024);
            tokio::spawn(async move {
                if let Err(error) = serve_connection(server_end, root).await {
                    tracing::debug!(%error, "in-process guest agent connection ended with an error");
                }
            });
            Ok(Box::new(client_end) as Box<dyn GuestDuplex>)
        })
    }
}

/// Talks [`crate::guest_agent::protocol`] to a guest agent through a [`GuestConnector`].
pub struct GuestAgentClient {
    connector: Arc<dyn GuestConnector>,
}

impl GuestAgentClient {
    pub fn new(connector: Arc<dyn GuestConnector>) -> Self {
        Self { connector }
    }

    pub async fn ping(&self) -> Result<(), BoxError> {
        let transport = self.connector.connect().await?;
        let (read_half, mut write_half) = tokio::io::split(transport);
        write_frame(&mut write_half, &GuestRequest::Ping).await?;
        let mut reader = BufReader::new(read_half);
        match read_frame::<_, GuestFrame>(&mut reader).await? {
            Some(GuestFrame::Pong) => Ok(()),
            Some(GuestFrame::Error { message }) => Err(message.into()),
            other => Err(format!("unexpected guest agent reply to ping: {other:?}").into()),
        }
    }

    pub async fn read_file(&self, path: &str) -> Result<Option<Bytes>, BoxError> {
        let transport = self.connector.connect().await?;
        let (read_half, mut write_half) = tokio::io::split(transport);
        write_frame(
            &mut write_half,
            &GuestRequest::ReadFile {
                path: path.to_string(),
            },
        )
        .await?;
        let mut reader = BufReader::new(read_half);
        match read_frame::<_, GuestFrame>(&mut reader).await? {
            Some(GuestFrame::FileData { data: Some(data) }) => {
                let bytes = base64::engine::general_purpose::STANDARD.decode(data)?;
                Ok(Some(Bytes::from(bytes)))
            }
            Some(GuestFrame::FileData { data: None }) => Ok(None),
            Some(GuestFrame::Error { message }) => Err(message.into()),
            other => Err(format!("unexpected guest agent reply to read_file: {other:?}").into()),
        }
    }

    pub async fn write_file(&self, path: &str, data: Bytes) -> Result<(), BoxError> {
        let transport = self.connector.connect().await?;
        let (read_half, mut write_half) = tokio::io::split(transport);
        let encoded = base64::engine::general_purpose::STANDARD.encode(&data);
        write_frame(
            &mut write_half,
            &GuestRequest::WriteFile {
                path: path.to_string(),
                data: encoded,
            },
        )
        .await?;
        expect_ok(&mut BufReader::new(read_half)).await
    }

    pub async fn remove_path(&self, options: SandboxRemovePathOptions) -> Result<(), BoxError> {
        let transport = self.connector.connect().await?;
        let (read_half, mut write_half) = tokio::io::split(transport);
        write_frame(
            &mut write_half,
            &GuestRequest::RemovePath {
                path: options.path,
                recursive: options.recursive,
                force: options.force,
            },
        )
        .await?;
        expect_ok(&mut BufReader::new(read_half)).await
    }

    /// Starts a process and returns a [`SandboxProcess`] streaming its output over the same
    /// connection, mirroring `adam-sandbox-docker`'s `DockerProcess`.
    pub async fn spawn(
        &self,
        options: SandboxSpawnOptions,
    ) -> Result<Box<dyn SandboxProcess>, BoxError> {
        let transport = self.connector.connect().await?;
        let (read_half, mut write_half) = tokio::io::split(transport);
        write_frame(
            &mut write_half,
            &GuestRequest::Run {
                cmd: options.cmd,
                args: options.args,
                cwd: options.cwd,
                env: options.env.into_iter().collect(),
                timeout_ms: options.timeout_ms,
            },
        )
        .await?;
        if let Some(stdin) = options.stdin {
            write_half.write_all(&stdin).await?;
        }

        let (stdout_tx, stdout_rx) = mpsc::unbounded_channel::<Result<Bytes, BoxError>>();
        let (stderr_tx, stderr_rx) = mpsc::unbounded_channel::<Result<Bytes, BoxError>>();
        let (exit_tx, exit_rx) = oneshot::channel::<Result<i32, BoxError>>();

        tokio::spawn(pump_frames(
            BufReader::new(read_half),
            stdout_tx,
            stderr_tx,
            exit_tx,
        ));

        Ok(Box::new(GuestProcess {
            stdin: AsyncMutex::new(Some(write_half)),
            stdout: SyncMutex::new(Some(
                tokio_stream::wrappers::UnboundedReceiverStream::new(stdout_rx).boxed(),
            )),
            stderr: SyncMutex::new(Some(
                tokio_stream::wrappers::UnboundedReceiverStream::new(stderr_rx).boxed(),
            )),
            exit: AsyncMutex::new(Some(exit_rx)),
        }))
    }
}

async fn expect_ok<R: AsyncRead + Unpin>(reader: &mut BufReader<R>) -> Result<(), BoxError> {
    match read_frame::<_, GuestFrame>(reader).await? {
        Some(GuestFrame::Ok) => Ok(()),
        Some(GuestFrame::Error { message }) => Err(message.into()),
        other => Err(format!("unexpected guest agent reply: {other:?}").into()),
    }
}

async fn pump_frames<R: AsyncRead + Unpin + Send + 'static>(
    mut reader: BufReader<R>,
    stdout_tx: mpsc::UnboundedSender<Result<Bytes, BoxError>>,
    stderr_tx: mpsc::UnboundedSender<Result<Bytes, BoxError>>,
    exit_tx: oneshot::Sender<Result<i32, BoxError>>,
) {
    loop {
        match read_frame::<_, GuestFrame>(&mut reader).await {
            Ok(Some(GuestFrame::Stdout { data })) => {
                if let Ok(bytes) = base64::engine::general_purpose::STANDARD.decode(data) {
                    let _ = stdout_tx.send(Ok(Bytes::from(bytes)));
                }
            }
            Ok(Some(GuestFrame::Stderr { data })) => {
                if let Ok(bytes) = base64::engine::general_purpose::STANDARD.decode(data) {
                    let _ = stderr_tx.send(Ok(Bytes::from(bytes)));
                }
            }
            Ok(Some(GuestFrame::Exit { code })) => {
                let _ = exit_tx.send(Ok(code));
                return;
            }
            Ok(Some(GuestFrame::Error { message })) => {
                let _ = exit_tx.send(Err(message.into()));
                return;
            }
            Ok(Some(other)) => {
                let _ = exit_tx.send(Err(format!("unexpected frame during run: {other:?}").into()));
                return;
            }
            Ok(None) => {
                let _ = exit_tx.send(Err("guest agent connection closed before Exit".into()));
                return;
            }
            Err(error) => {
                let _ = exit_tx.send(Err(error));
                return;
            }
        }
    }
}

struct GuestProcess {
    stdin: AsyncMutex<Option<WriteHalf<Box<dyn GuestDuplex>>>>,
    stdout: SyncMutex<Option<BoxStream<'static, Result<Bytes, BoxError>>>>,
    stderr: SyncMutex<Option<BoxStream<'static, Result<Bytes, BoxError>>>>,
    exit: AsyncMutex<Option<oneshot::Receiver<Result<i32, BoxError>>>>,
}

impl SandboxProcess for GuestProcess {
    fn stdout(&self) -> BoxStream<'_, Result<Bytes, BoxError>> {
        self.stdout
            .lock()
            .take()
            .unwrap_or_else(|| futures::stream::empty().boxed())
    }

    fn stderr(&self) -> BoxStream<'_, Result<Bytes, BoxError>> {
        self.stderr
            .lock()
            .take()
            .unwrap_or_else(|| futures::stream::empty().boxed())
    }

    fn write_stdin(&self, bytes: Bytes) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move {
            let mut guard = self.stdin.lock().await;
            match guard.as_mut() {
                Some(stdin) => {
                    stdin.write_all(&bytes).await?;
                    Ok(())
                }
                None => Err("stdin is already closed".into()),
            }
        })
    }

    fn close_stdin(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move {
            if let Some(mut stdin) = self.stdin.lock().await.take() {
                stdin.shutdown().await?;
            }
            Ok(())
        })
    }

    fn wait(&self) -> BoxFuture<'_, Result<i32, BoxError>> {
        Box::pin(async move {
            let mut guard = self.exit.lock().await;
            match guard.take() {
                Some(rx) => rx.await.map_err(|_| -> BoxError {
                    "guest agent connection dropped before reporting an exit code".into()
                })?,
                None => Err("wait() was already called".into()),
            }
        })
    }

    fn kill(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        // The wire protocol has no "kill" request (the guest agent's child is only reachable by
        // this connection); closing stdin is the closest cooperative signal, matching
        // `adam-sandbox-docker`'s `DockerProcess::kill` for the same reason.
        self.close_stdin()
    }
}

#[cfg(test)]
mod tests {
    use adam_definitions::sandbox::SandboxRunOptions;

    use super::*;

    fn client() -> GuestAgentClient {
        let dir = tempfile::tempdir().unwrap();
        // Leak the tempdir for the test's lifetime: the connector holds only the path, and each
        // test process gets its own directory anyway.
        let root = dir.keep();
        GuestAgentClient::new(Arc::new(InProcessGuestConnector { root }))
    }

    #[tokio::test]
    async fn ping_round_trips() {
        client().ping().await.unwrap();
    }

    #[tokio::test]
    async fn write_then_read_file_round_trips() {
        let client = client();
        client
            .write_file("greeting.txt", Bytes::from_static(b"hello from the guest"))
            .await
            .unwrap();
        let read = client.read_file("greeting.txt").await.unwrap();
        assert_eq!(read.unwrap(), Bytes::from_static(b"hello from the guest"));
    }

    #[tokio::test]
    async fn reading_a_missing_file_returns_none() {
        let client = client();
        assert!(client.read_file("nope.txt").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn remove_path_deletes_a_written_file() {
        let client = client();
        client
            .write_file("temp.txt", Bytes::from_static(b"x"))
            .await
            .unwrap();
        client
            .remove_path(SandboxRemovePathOptions {
                path: "temp.txt".into(),
                force: false,
                recursive: false,
                abort: None,
            })
            .await
            .unwrap();
        assert!(client.read_file("temp.txt").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn spawn_streams_stdout_and_exit_code() {
        let client = client();
        let process = client
            .spawn(SandboxRunOptions::shell("echo hello-from-child"))
            .await
            .unwrap();
        let mut stdout = process.stdout();
        let mut collected = Vec::new();
        while let Some(chunk) = stdout.next().await {
            collected.extend_from_slice(&chunk.unwrap());
        }
        let code = process.wait().await.unwrap();
        assert_eq!(code, 0);
        assert_eq!(
            String::from_utf8_lossy(&collected).trim(),
            "hello-from-child"
        );
    }

    #[tokio::test]
    async fn spawn_delivers_provided_stdin() {
        let client = client();
        let mut options = SandboxRunOptions::shell("cat");
        options.stdin = Some(Bytes::from_static(b"piped-in"));
        let process = client.spawn(options).await.unwrap();
        process.close_stdin().await.unwrap();
        let mut stdout = process.stdout();
        let mut collected = Vec::new();
        while let Some(chunk) = stdout.next().await {
            collected.extend_from_slice(&chunk.unwrap());
        }
        assert_eq!(process.wait().await.unwrap(), 0);
        assert_eq!(collected.as_slice(), b"piped-in");
    }

    #[tokio::test]
    async fn spawn_reports_a_nonzero_exit_code() {
        let client = client();
        let process = client
            .spawn(SandboxRunOptions::shell("exit 7"))
            .await
            .unwrap();
        assert_eq!(process.wait().await.unwrap(), 7);
    }

    #[tokio::test]
    async fn spawn_of_a_missing_binary_reports_an_error_instead_of_hanging() {
        let client = client();
        let process = client
            .spawn(SandboxSpawnOptions {
                cmd: "definitely-not-a-real-binary-adam".into(),
                ..SandboxRunOptions::shell("")
            })
            .await
            .unwrap();
        let error = process.wait().await.unwrap_err();
        assert!(error.to_string().contains("spawning"));
    }
}
