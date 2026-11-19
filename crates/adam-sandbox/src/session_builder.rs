//! Builds a public [`SandboxSession`] from backend-specific primitives
//! (`execution/sandbox/session.ts`, `execution/sandbox/stream-utils.ts`).
//!
//! Encoding handling, line-range slicing, and the binary/text/stream read and write variants
//! live here so each backend only has to implement the byte-oriented primitives on
//! [`InternalSandboxSession`] (already defined in `adam-definitions`, which additionally folds
//! in `remove_path`/`set_network_policy` that eve leaves to a separate override). `run` is a
//! wrapper over `spawn`: collect at most 64 MiB of combined stdout/stderr, await `wait()`,
//! then return the result. Exceeding the capture budget kills and reaps the process with
//! a bounded cleanup wait and returns an explicit error. `spawn` and file streams remain
//! available for large outputs.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use adam_definitions::sandbox::{
    InternalSandboxSession, SandboxCommandResult, SandboxNetworkPolicy, SandboxProcess,
    SandboxReadTextFileOptions, SandboxRemovePathOptions, SandboxRunOptions, SandboxSession,
    SandboxSpawnOptions,
};
use adam_definitions::{BoxError, BoxFuture, BoxStream};
use bytes::Bytes;
use futures::StreamExt;

const COMMAND_CAPTURE_LIMIT: usize = 64 * 1024 * 1024;

/// Builds a public [`SandboxSession`] on top of backend primitives.
pub fn build_sandbox_session(
    primitives: Arc<dyn InternalSandboxSession>,
) -> Arc<dyn SandboxSession> {
    Arc::new(BuiltSandboxSession { primitives })
}

struct BuiltSandboxSession {
    primitives: Arc<dyn InternalSandboxSession>,
}

impl SandboxSession for BuiltSandboxSession {
    fn run_credential_control(
        &self,
        command: adam_definitions::sandbox::SandboxCredentialControlCommand,
        abort: Option<adam_definitions::context::CancelToken>,
    ) -> BoxFuture<'_, Result<adam_definitions::sandbox::SandboxCommandResult, BoxError>> {
        self.primitives.run_credential_control(command, abort)
    }

    fn current_base_network_policy(
        &self,
    ) -> BoxFuture<'_, Result<Option<SandboxNetworkPolicy>, BoxError>> {
        self.primitives.current_base_network_policy()
    }

    fn open_credential_command_session(
        &self,
    ) -> BoxFuture<
        '_,
        Result<
            Option<Box<dyn adam_definitions::sandbox::SandboxCredentialCommandSession>>,
            BoxError,
        >,
    > {
        self.primitives.open_credential_command_session()
    }

    fn command_uid(&self) -> BoxFuture<'_, Result<Option<u32>, BoxError>> {
        self.primitives.command_uid()
    }

    fn supports_ephemeral_credential_overlays(&self) -> bool {
        self.primitives.supports_ephemeral_credential_overlays()
    }
    fn install_credential_overlay(
        &self,
        overlay: adam_definitions::sandbox::SandboxCredentialOverlay,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        if !self.supports_ephemeral_credential_overlays() {
            return Box::pin(async {
                Err("This sandbox does not support ephemeral credential overlays.".into())
            });
        }
        self.primitives.install_credential_overlay(overlay)
    }
    fn remove_credential_overlay(
        &self,
        owner: String,
        lease_id: String,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        if !self.supports_ephemeral_credential_overlays() {
            return Box::pin(async {
                Err("This sandbox does not support ephemeral credential overlays.".into())
            });
        }
        self.primitives.remove_credential_overlay(owner, lease_id)
    }

    fn supports_conditional_header_transforms(&self) -> bool {
        self.primitives.supports_conditional_header_transforms()
    }

    fn acquire_operation_lease(
        &self,
    ) -> BoxFuture<
        '_,
        Result<Option<Box<dyn adam_definitions::sandbox::SandboxOperationLease>>, BoxError>,
    > {
        self.primitives.acquire_operation_lease()
    }

    fn filesystem(
        &self,
    ) -> Option<Arc<dyn adam_definitions::sandbox_filesystem::SandboxFileSystem>> {
        self.primitives.filesystem()
    }

    fn id(&self) -> &str {
        self.primitives.id()
    }

    fn resolve_path(&self, path: &str) -> String {
        self.primitives.resolve_path(path)
    }

    fn run(
        &self,
        options: SandboxRunOptions,
    ) -> BoxFuture<'_, Result<SandboxCommandResult, BoxError>> {
        Box::pin(async move {
            let process = self.primitives.spawn(options).await?;
            capture_process(&*process, COMMAND_CAPTURE_LIMIT).await
        })
    }

    fn spawn(
        &self,
        options: SandboxSpawnOptions,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
        self.primitives.spawn(options)
    }

    fn read_file(
        &self,
        path: &str,
    ) -> BoxFuture<'_, Result<Option<BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>> {
        let resolved = self.primitives.resolve_path(path);
        Box::pin(async move { self.primitives.read_file(&resolved).await })
    }

    fn read_binary_file(&self, path: &str) -> BoxFuture<'_, Result<Option<Bytes>, BoxError>> {
        let resolved = self.primitives.resolve_path(path);
        Box::pin(async move {
            let Some(stream) = self.primitives.read_file(&resolved).await? else {
                return Ok(None);
            };
            Ok(Some(stream_to_bytes(stream).await?))
        })
    }

    fn read_text_file(
        &self,
        options: SandboxReadTextFileOptions,
    ) -> BoxFuture<'_, Result<Option<String>, BoxError>> {
        Box::pin(async move {
            validate_read_text_file_options(&options)?;
            let resolved = self.primitives.resolve_path(&options.path);
            let Some(stream) = self.primitives.read_file(&resolved).await? else {
                return Ok(None);
            };
            let bytes = stream_to_bytes(stream).await?;
            let text = decode_bytes(&bytes, options.encoding.as_deref().unwrap_or("utf-8"))?;
            Ok(Some(apply_line_range(
                &text,
                options.start_line,
                options.end_line,
            )))
        })
    }

    fn write_file(
        &self,
        path: &str,
        data: BoxStream<'static, Result<Bytes, BoxError>>,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        let resolved = self.primitives.resolve_path(path);
        Box::pin(async move { self.primitives.write_file(&resolved, data).await })
    }

    fn write_binary_file(&self, path: &str, data: Bytes) -> BoxFuture<'_, Result<(), BoxError>> {
        let resolved = self.primitives.resolve_path(path);
        Box::pin(async move {
            self.primitives
                .write_file(&resolved, bytes_to_stream(data))
                .await
        })
    }

    fn write_text_file(&self, path: &str, text: String) -> BoxFuture<'_, Result<(), BoxError>> {
        let resolved = self.primitives.resolve_path(path);
        Box::pin(async move {
            self.primitives
                .write_file(&resolved, bytes_to_stream(Bytes::from(text.into_bytes())))
                .await
        })
    }

    fn remove_path(
        &self,
        mut options: SandboxRemovePathOptions,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        options.path = self.primitives.resolve_path(&options.path);
        self.primitives.remove_path(options)
    }

    fn set_network_policy(
        &self,
        policy: SandboxNetworkPolicy,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        if let Err(error) =
            policy.ensure_conditional_header_support(self.supports_conditional_header_transforms())
        {
            return Box::pin(async move { Err(error) });
        }
        self.primitives.set_network_policy(policy)
    }
}

/// Collects all chunks of a byte stream into a single [`Bytes`].
pub async fn stream_to_bytes(
    mut stream: BoxStream<'static, Result<Bytes, BoxError>>,
) -> Result<Bytes, BoxError> {
    let mut buf = Vec::new();
    while let Some(chunk) = stream.next().await {
        buf.extend_from_slice(&chunk?);
    }
    Ok(Bytes::from(buf))
}

/// Wraps a byte buffer as a single-chunk stream.
pub fn bytes_to_stream(data: Bytes) -> BoxStream<'static, Result<Bytes, BoxError>> {
    futures::stream::once(async move { Ok(data) }).boxed()
}

/// Captures a provider-owned process with the existing bounded output/cleanup behavior.
pub async fn capture_process(
    process: &dyn SandboxProcess,
    limit: usize,
) -> Result<SandboxCommandResult, BoxError> {
    let remaining = Mutex::new(limit);
    let result = futures::try_join!(
        collect_stream_to_string(process.stdout(), &remaining),
        collect_stream_to_string(process.stderr(), &remaining),
        process.wait(),
    );
    match result {
        Ok((stdout, stderr, exit_code)) => Ok(SandboxCommandResult {
            exit_code,
            stdout,
            stderr,
        }),
        Err(error) => {
            // Real backend cleanup is I/O, outside replayed workflow bodies. A
            // failed kill can mean the child exited concurrently, so verify wait.
            #[allow(clippy::disallowed_methods)]
            let cleanup = tokio::time::timeout(Duration::from_secs(5), async {
                let _ = process.kill().await;
                process.wait().await
            })
            .await;
            match cleanup {
                Ok(Ok(_)) => Err(error),
                Ok(Err(cleanup)) => {
                    Err(format!("{error}; process cleanup failed: {cleanup}").into())
                }
                Err(_) => Err(format!(
                    "{error}; process cleanup was not confirmed within 5 seconds"
                )
                .into()),
            }
        }
    }
}

async fn collect_stream_to_string(
    stream: BoxStream<'_, Result<Bytes, BoxError>>,
    remaining: &Mutex<usize>,
) -> Result<String, BoxError> {
    let mut buf = Vec::new();
    let mut stream = stream;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        {
            let mut remaining = remaining.lock().map_err(|_| "capture budget poisoned")?;
            *remaining = remaining.checked_sub(chunk.len()).ok_or_else(|| -> BoxError {
                "captured command output exceeds 64 MiB limit; use streaming spawn for large output".into()
            })?;
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(String::from_utf8_lossy(&buf).into_owned())
}

/// Validates the optional line-range options for `read_text_file`.
fn validate_read_text_file_options(options: &SandboxReadTextFileOptions) -> Result<(), BoxError> {
    if let Some(start) = options.start_line
        && start < 1
    {
        return Err("startLine must be a positive integer (1-based).".into());
    }
    if let Some(end) = options.end_line
        && end < 1
    {
        return Err("endLine must be a positive integer (1-based).".into());
    }
    if let (Some(start), Some(end)) = (options.start_line, options.end_line)
        && start > end
    {
        return Err("startLine must not be greater than endLine.".into());
    }
    Ok(())
}

/// Splits content into lines, preserving original line endings (`\n` or `\r\n`).
fn split_lines_preserving_endings(content: &str) -> Vec<&str> {
    let mut lines = Vec::new();
    let bytes = content.as_bytes();
    let mut start = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'\r' {
            if i + 1 < bytes.len() && bytes[i + 1] == b'\n' {
                lines.push(&content[start..i + 2]);
                i += 2;
            } else {
                lines.push(&content[start..i + 1]);
                i += 1;
            }
            start = i;
        } else if bytes[i] == b'\n' {
            i += 1;
            lines.push(&content[start..i]);
            start = i;
        } else {
            i += 1;
        }
    }
    if start < content.len() {
        lines.push(&content[start..]);
    }
    lines
}

/// Returns the 1-based inclusive line-range slice of `content`, preserving original endings.
fn apply_line_range(content: &str, start_line: Option<u64>, end_line: Option<u64>) -> String {
    if start_line.is_none() && end_line.is_none() {
        return content.to_string();
    }
    let lines = split_lines_preserving_endings(content);
    let total_lines = lines.len() as u64;
    let start = start_line.unwrap_or(1);
    let end = end_line.unwrap_or(total_lines).min(total_lines);
    if start > total_lines {
        return String::new();
    }
    lines[(start - 1) as usize..end as usize].concat()
}

/// Decodes raw bytes to a string. `"utf-8"`/`"utf8"` decode strictly; `"ascii"`/`"latin1"`/
/// `"binary"` map each byte to its Unicode code point; `"hex"` and `"base64"` decode the encoded
/// text itself. Unknown encodings are rejected, matching eve's `Buffer.toString` fallback being
/// limited to Node's known encodings.
fn decode_bytes(bytes: &Bytes, encoding: &str) -> Result<String, BoxError> {
    match encoding.to_ascii_lowercase().as_str() {
        "utf-8" | "utf8" => String::from_utf8(bytes.to_vec())
            .map_err(|error| -> BoxError { error.to_string().into() }),
        "ascii" | "latin1" | "binary" => Ok(bytes.iter().map(|&b| b as char).collect()),
        "hex" => Ok(hex::encode(bytes)),
        "base64" => {
            use base64::Engine;
            Ok(base64::engine::general_purpose::STANDARD.encode(bytes))
        }
        other => Err(format!("unsupported text file encoding \"{other}\"").into()),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, Ordering};

    use adam_definitions::sandbox::SandboxRemovePathOptions;

    use super::*;

    struct CaptureProcess {
        killed: AtomicBool,
    }

    impl SandboxProcess for CaptureProcess {
        fn stdout(&self) -> BoxStream<'_, Result<Bytes, BoxError>> {
            futures::stream::once(async { Ok(Bytes::from_static(b"123456789")) }).boxed()
        }
        fn stderr(&self) -> BoxStream<'_, Result<Bytes, BoxError>> {
            futures::stream::once(async { Ok(Bytes::from_static(b"abcdefgh")) }).boxed()
        }
        fn write_stdin(&self, _: Bytes) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
        fn close_stdin(&self) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
        fn wait(&self) -> BoxFuture<'_, Result<i32, BoxError>> {
            Box::pin(async {
                if self.killed.load(Ordering::Acquire) {
                    Ok(137)
                } else {
                    std::future::pending().await
                }
            })
        }
        fn kill(&self) -> BoxFuture<'_, Result<(), BoxError>> {
            self.killed.store(true, Ordering::Release);
            // A concurrently exiting child may report a kill error. wait must
            // still confirm termination before the capture error is returned.
            Box::pin(async { Err("already exited".into()) })
        }
    }

    #[tokio::test]
    async fn capture_budget_is_shared_across_streams_and_waits_after_kill() {
        let process = CaptureProcess {
            killed: AtomicBool::new(false),
        };
        let error = capture_process(&process, 16).await.unwrap_err();
        assert!(error.to_string().contains("capture") || error.to_string().contains("captured"));
        assert!(process.killed.load(Ordering::Acquire));
    }

    struct FakePrimitives {
        id: String,
        files: Mutex<std::collections::HashMap<String, Bytes>>,
        conditional_headers: bool,
        policies: Mutex<Vec<SandboxNetworkPolicy>>,
    }

    impl InternalSandboxSession for FakePrimitives {
        fn supports_conditional_header_transforms(&self) -> bool {
            self.conditional_headers
        }
        fn id(&self) -> &str {
            &self.id
        }
        fn resolve_path(&self, path: &str) -> String {
            if path.starts_with('/') {
                path.to_string()
            } else {
                format!("/workspace/{path}")
            }
        }
        fn spawn(
            &self,
            _options: SandboxSpawnOptions,
        ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
            Box::pin(async { Err("spawn not supported in this fake".into()) })
        }
        fn read_file(
            &self,
            path: &str,
        ) -> BoxFuture<'_, Result<Option<BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>>
        {
            let value = self.files.lock().unwrap().get(path).cloned();
            Box::pin(async move { Ok(value.map(bytes_to_stream)) })
        }
        fn write_file(
            &self,
            path: &str,
            data: BoxStream<'static, Result<Bytes, BoxError>>,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            let path = path.to_string();
            Box::pin(async move {
                let bytes = stream_to_bytes(data).await?;
                self.files.lock().unwrap().insert(path, bytes);
                Ok(())
            })
        }
        fn remove_path(
            &self,
            options: SandboxRemovePathOptions,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            self.files.lock().unwrap().remove(&options.path);
            Box::pin(async { Ok(()) })
        }
        fn set_network_policy(
            &self,
            policy: SandboxNetworkPolicy,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            self.policies.lock().unwrap().push(policy);
            Box::pin(async { Ok(()) })
        }
    }

    #[tokio::test]
    async fn conditional_policies_require_explicit_backend_capability_before_forwarding() {
        let policy: SandboxNetworkPolicy = serde_json::from_value(serde_json::json!({"allow":{"github.com":[{
            "match":{"headers":[{"key":{"exact":"authorization"},"value":{"exact":"placeholder"}}]},
            "transform":[{"headers":{"authorization":"real-secret"}}]
        }]}})).unwrap();
        assert!(policy.requires_conditional_header_transforms());
        for supported in [false, true] {
            let backend = Arc::new(FakePrimitives {
                id: "capability-test".into(),
                files: Mutex::new(Default::default()),
                conditional_headers: supported,
                policies: Mutex::new(Vec::new()),
            });
            let session = crate::logging_session::create_logging_sandbox_session(
                build_sandbox_session(backend.clone()),
                None,
            );
            assert_eq!(session.supports_conditional_header_transforms(), supported);
            let result = session.set_network_policy(policy.clone()).await;
            assert_eq!(result.is_ok(), supported);
            assert_eq!(
                *backend.policies.lock().unwrap(),
                if supported {
                    vec![policy.clone()]
                } else {
                    vec![]
                }
            );
        }
        assert!(serde_json::from_value::<SandboxNetworkPolicy>(serde_json::json!({"allow":{"github.com":[{
            "match":{"headers":[{"key":{"exact":"authorization"},"unknown":"ignored"}]},"transform":[]
        }]}})).is_err());
    }

    fn session() -> Arc<dyn SandboxSession> {
        build_sandbox_session(Arc::new(FakePrimitives {
            id: "s1".into(),
            files: Mutex::new(std::collections::HashMap::new()),
            conditional_headers: false,
            policies: Mutex::new(Vec::new()),
        }))
    }

    #[tokio::test]
    async fn unsupported_current_base_snapshot_is_unknown() {
        assert_eq!(session().current_base_network_policy().await.unwrap(), None);
    }

    #[tokio::test]
    async fn resolves_relative_paths_under_workspace() {
        let session = session();
        assert_eq!(session.resolve_path("foo.txt"), "/workspace/foo.txt");
        assert_eq!(session.resolve_path("/abs/foo.txt"), "/abs/foo.txt");
    }

    #[tokio::test]
    async fn writes_and_reads_text_round_trip() {
        let session = session();
        session
            .write_text_file("greeting.txt", "line1\nline2\nline3\n".to_string())
            .await
            .unwrap();
        let read = session
            .read_text_file(SandboxReadTextFileOptions {
                path: "greeting.txt".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(read.as_deref(), Some("line1\nline2\nline3\n"));
    }

    #[tokio::test]
    async fn applies_line_range() {
        let session = session();
        session
            .write_text_file("f.txt", "a\nb\nc\nd\n".to_string())
            .await
            .unwrap();
        let read = session
            .read_text_file(SandboxReadTextFileOptions {
                path: "f.txt".into(),
                start_line: Some(2),
                end_line: Some(3),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(read.as_deref(), Some("b\nc\n"));
    }

    #[tokio::test]
    async fn rejects_start_after_end() {
        let session = session();
        let err = session
            .read_text_file(SandboxReadTextFileOptions {
                path: "f.txt".into(),
                start_line: Some(3),
                end_line: Some(2),
                ..Default::default()
            })
            .await;
        assert!(err.is_err());
    }

    #[tokio::test]
    async fn missing_file_reads_as_none() {
        let session = session();
        assert!(
            session
                .read_binary_file("missing.txt")
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn remove_path_resolves_relative_paths() {
        let session = session();
        session
            .write_text_file("f.txt", "x".to_string())
            .await
            .unwrap();
        session
            .remove_path(SandboxRemovePathOptions {
                path: "f.txt".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(session.read_binary_file("f.txt").await.unwrap().is_none());
    }
}
