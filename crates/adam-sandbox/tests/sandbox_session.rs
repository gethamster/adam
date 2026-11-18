//! Port of eve's `execution/sandbox/session.test.ts`: `buildSandboxSession` over recording
//! backend primitives.
//!
//! Adaptations: adam folds eve's separate `setNetworkPolicy` applier into
//! [`InternalSandboxSession::set_network_policy`], so "no applier" is a primitive whose
//! implementation is a no-op. `startLine`/`endLine` are `u64`, so eve's non-integer and negative
//! cases are unrepresentable; the zero cases keep the runtime check honest.

use std::sync::{Arc, Mutex};

use adam_definitions::sandbox::{
    DomainRule, HeaderTransform, InternalSandboxSession, SandboxCommandResult,
    SandboxNetworkPolicy, SandboxProcess, SandboxReadTextFileOptions, SandboxRemovePathOptions,
    SandboxRunOptions, SandboxSession, SandboxSpawnOptions,
};
use adam_definitions::{BoxError, BoxFuture, BoxStream};
use adam_sandbox::build_sandbox_session;
use adam_sandbox::session_builder::{bytes_to_stream, stream_to_bytes};
use bytes::Bytes;
use futures::StreamExt;

struct SyntheticProcess {
    exit_code: i32,
    stdout: Bytes,
    stderr: Bytes,
}

impl SyntheticProcess {
    fn boxed(exit_code: i32, stdout: &str, stderr: &str) -> Box<dyn SandboxProcess> {
        Box::new(Self {
            exit_code,
            stdout: Bytes::from(stdout.to_string()),
            stderr: Bytes::from(stderr.to_string()),
        })
    }
}

impl SandboxProcess for SyntheticProcess {
    fn stdout(&self) -> BoxStream<'_, Result<Bytes, BoxError>> {
        bytes_to_stream(self.stdout.clone())
    }
    fn stderr(&self) -> BoxStream<'_, Result<Bytes, BoxError>> {
        bytes_to_stream(self.stderr.clone())
    }
    fn write_stdin(&self, _bytes: Bytes) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn close_stdin(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn wait(&self) -> BoxFuture<'_, Result<i32, BoxError>> {
        let code = self.exit_code;
        Box::pin(async move { Ok(code) })
    }
    fn kill(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
}

type Resolver = Box<dyn Fn(&str) -> String + Send + Sync>;

/// Recording primitives, the counterpart of eve's `createTestPrimitives` with `vi.fn` spies.
struct TestPrimitives {
    id: String,
    resolve: Resolver,
    /// Content served by `read_file`; `None` means the file is missing.
    content: Option<Bytes>,
    process: Mutex<Option<(i32, String, String)>>,
    resolved_paths: Mutex<Vec<String>>,
    reads: Mutex<Vec<String>>,
    writes: Mutex<Vec<(String, Bytes)>>,
    removes: Mutex<Vec<SandboxRemovePathOptions>>,
    spawns: Mutex<Vec<(String, Vec<String>)>>,
    policies: Mutex<Vec<SandboxNetworkPolicy>>,
}

impl TestPrimitives {
    fn new() -> Self {
        Self {
            id: "test-session-id".to_string(),
            resolve: Box::new(|path| format!("/resolved/{path}")),
            content: None,
            process: Mutex::new(None),
            resolved_paths: Mutex::new(Vec::new()),
            reads: Mutex::new(Vec::new()),
            writes: Mutex::new(Vec::new()),
            removes: Mutex::new(Vec::new()),
            spawns: Mutex::new(Vec::new()),
            policies: Mutex::new(Vec::new()),
        }
    }
    fn id(mut self, id: &str) -> Self {
        self.id = id.to_string();
        self
    }
    fn resolve_under(mut self, root: &'static str) -> Self {
        self.resolve = Box::new(move |path| format!("{root}/{path}"));
        self
    }
    fn content(mut self, content: impl Into<Bytes>) -> Self {
        self.content = Some(content.into());
        self
    }
    fn process(self, exit_code: i32, stdout: &str, stderr: &str) -> Self {
        *self.process.lock().unwrap() = Some((exit_code, stdout.to_string(), stderr.to_string()));
        self
    }
}

impl InternalSandboxSession for TestPrimitives {
    fn id(&self) -> &str {
        &self.id
    }
    fn resolve_path(&self, path: &str) -> String {
        self.resolved_paths.lock().unwrap().push(path.to_string());
        (self.resolve)(path)
    }
    fn spawn(
        &self,
        options: SandboxSpawnOptions,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
        self.spawns
            .lock()
            .unwrap()
            .push((options.cmd.clone(), options.args.clone()));
        let (code, stdout, stderr) =
            self.process
                .lock()
                .unwrap()
                .clone()
                .unwrap_or((0, String::new(), String::new()));
        Box::pin(async move { Ok(SyntheticProcess::boxed(code, &stdout, &stderr)) })
    }
    fn read_file(
        &self,
        path: &str,
    ) -> BoxFuture<'_, Result<Option<BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>> {
        self.reads.lock().unwrap().push(path.to_string());
        // Serve the content in single-byte chunks so collectors must reassemble the stream.
        let content = self.content.clone().map(|bytes| {
            futures::stream::iter(
                bytes
                    .iter()
                    .map(|b| Ok::<_, BoxError>(Bytes::from(vec![*b])))
                    .collect::<Vec<_>>(),
            )
            .boxed()
        });
        Box::pin(async move { Ok(content) })
    }
    fn write_file(
        &self,
        path: &str,
        data: BoxStream<'static, Result<Bytes, BoxError>>,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        let path = path.to_string();
        Box::pin(async move {
            let bytes = stream_to_bytes(data).await?;
            self.writes.lock().unwrap().push((path, bytes));
            Ok(())
        })
    }
    fn remove_path(
        &self,
        options: SandboxRemovePathOptions,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        self.removes.lock().unwrap().push(options);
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

/// Primitives whose network-policy applier is a no-op (eve: no applier supplied).
struct NoApplierPrimitives;

impl InternalSandboxSession for NoApplierPrimitives {
    fn id(&self) -> &str {
        "test-session-id"
    }
    fn resolve_path(&self, path: &str) -> String {
        path.to_string()
    }
    fn spawn(
        &self,
        _options: SandboxSpawnOptions,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
        Box::pin(async { Ok(SyntheticProcess::boxed(0, "", "")) })
    }
    fn read_file(
        &self,
        _path: &str,
    ) -> BoxFuture<'_, Result<Option<BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>> {
        Box::pin(async { Ok(None) })
    }
    fn write_file(
        &self,
        _path: &str,
        _data: BoxStream<'static, Result<Bytes, BoxError>>,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn remove_path(
        &self,
        _options: SandboxRemovePathOptions,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn set_network_policy(
        &self,
        _policy: SandboxNetworkPolicy,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
}

fn build(primitives: TestPrimitives) -> (Arc<TestPrimitives>, Arc<dyn SandboxSession>) {
    let primitives = Arc::new(primitives);
    let session = build_sandbox_session(primitives.clone());
    (primitives, session)
}

fn text_options(path: &str, start: Option<u64>, end: Option<u64>) -> SandboxReadTextFileOptions {
    SandboxReadTextFileOptions {
        path: path.to_string(),
        start_line: start,
        end_line: end,
        ..Default::default()
    }
}

async fn read_range(content: &str, start: Option<u64>, end: Option<u64>) -> Option<String> {
    let (_, session) = build(TestPrimitives::new().content(content.to_string()));
    session
        .read_text_file(text_options("f.txt", start, end))
        .await
        .unwrap()
}

async fn read_range_error(start: Option<u64>, end: Option<u64>) -> String {
    let (primitives, session) = build(TestPrimitives::new());
    let error = session
        .read_text_file(text_options("f.txt", start, end))
        .await
        .unwrap_err()
        .to_string();
    assert!(
        primitives.reads.lock().unwrap().is_empty(),
        "validation runs before the read"
    );
    error
}

// --- id ---------------------------------------------------------------------------------------

#[test]
fn exposes_the_primitives_id_as_the_public_session_id() {
    let (_, session) = build(TestPrimitives::new().id("sbx-123"));
    assert_eq!(session.id(), "sbx-123");
}

// --- setNetworkPolicy -------------------------------------------------------------------------

#[tokio::test]
async fn forwards_set_network_policy_to_the_supplied_applier() {
    let (primitives, session) = build(TestPrimitives::new());
    let policy = SandboxNetworkPolicy::Allow {
        allow: [
            (
                "github.com".to_string(),
                vec![DomainRule {
                    match_: None,
                    transform: Some(vec![HeaderTransform {
                        headers: [("authorization".to_string(), "Basic abc".to_string())].into(),
                    }]),
                }],
            ),
            ("*".to_string(), Vec::new()),
        ]
        .into(),
    };

    session.set_network_policy(policy.clone()).await.unwrap();

    assert_eq!(*primitives.policies.lock().unwrap(), vec![policy]);
}

#[tokio::test]
async fn defaults_set_network_policy_to_a_no_op_when_no_applier_is_supplied() {
    let session = build_sandbox_session(Arc::new(NoApplierPrimitives));
    session
        .set_network_policy(SandboxNetworkPolicy::DENY_ALL)
        .await
        .unwrap();
}

// --- resolvePath ------------------------------------------------------------------------------

#[test]
fn exposes_resolve_path_through_the_public_session() {
    let (primitives, session) = build(TestPrimitives::new());
    assert_eq!(
        session.resolve_path("notes/todo.txt"),
        "/resolved/notes/todo.txt"
    );
    assert_eq!(
        *primitives.resolved_paths.lock().unwrap(),
        vec!["notes/todo.txt".to_string()]
    );
}

// --- removePath -------------------------------------------------------------------------------

#[tokio::test]
async fn resolves_remove_path_paths_before_delegating_to_the_primitive() {
    let (primitives, session) = build(TestPrimitives::new().resolve_under("/workspace"));

    session
        .remove_path(SandboxRemovePathOptions {
            path: "skills/tenant".to_string(),
            force: true,
            recursive: true,
            abort: None,
        })
        .await
        .unwrap();

    let removes = primitives.removes.lock().unwrap();
    assert_eq!(removes.len(), 1);
    assert_eq!(removes[0].path, "/workspace/skills/tenant");
    assert!(removes[0].force);
    assert!(removes[0].recursive);
    assert!(removes[0].abort.is_none());
}

// --- run / spawn ------------------------------------------------------------------------------

#[tokio::test]
async fn implements_run_by_collecting_stdout_stderr_from_the_spawn_primitive() {
    let (primitives, session) = build(TestPrimitives::new().process(0, "hello", ""));

    let result = session
        .run(SandboxRunOptions::shell("echo hello"))
        .await
        .unwrap();

    assert_eq!(
        *primitives.spawns.lock().unwrap(),
        vec![(
            "bash".to_string(),
            vec!["-c".to_string(), "echo hello".to_string()]
        )]
    );
    assert_eq!(
        result,
        SandboxCommandResult {
            exit_code: 0,
            stderr: String::new(),
            stdout: "hello".to_string(),
        }
    );
}

/// adam's framework progress goes through `tracing`, never the command's stderr.
#[tokio::test]
async fn does_not_pollute_stderr_with_framework_command_progress_logs() {
    let (_, session) = build(TestPrimitives::new().process(0, "hello", ""));
    let result = session
        .run(SandboxRunOptions::shell("echo hello"))
        .await
        .unwrap();
    assert_eq!(result.stderr, "");
}

#[tokio::test]
async fn delegates_spawn_directly_to_the_primitive() {
    let (primitives, session) = build(TestPrimitives::new().process(7, "live", "warn"));

    let handle = session
        .spawn(SandboxRunOptions::shell("tail -f log"))
        .await
        .unwrap();

    assert_eq!(
        *primitives.spawns.lock().unwrap(),
        vec![(
            "bash".to_string(),
            vec!["-c".to_string(), "tail -f log".to_string()]
        )]
    );
    // The handle is the primitive's own process: its streams are untouched and its exit code
    // is the primitive's.
    assert_eq!(
        stream_to_bytes_borrowed(handle.stdout()).await,
        Bytes::from("live")
    );
    assert_eq!(
        stream_to_bytes_borrowed(handle.stderr()).await,
        Bytes::from("warn")
    );
    assert_eq!(handle.wait().await.unwrap(), 7);
}

async fn stream_to_bytes_borrowed(mut stream: BoxStream<'_, Result<Bytes, BoxError>>) -> Bytes {
    let mut buf = Vec::new();
    while let Some(chunk) = stream.next().await {
        buf.extend_from_slice(&chunk.unwrap());
    }
    Bytes::from(buf)
}

// --- writeFile (stream) -----------------------------------------------------------------------

#[tokio::test]
async fn resolves_the_path_and_forwards_the_stream_verbatim_to_the_primitive() {
    let (primitives, session) = build(TestPrimitives::new().resolve_under("/workspace"));

    session
        .write_file("notes/todo.txt", bytes_to_stream(Bytes::from("buy milk")))
        .await
        .unwrap();

    assert_eq!(
        *primitives.writes.lock().unwrap(),
        vec![(
            "/workspace/notes/todo.txt".to_string(),
            Bytes::from("buy milk")
        )]
    );
}

// --- writeBinaryFile --------------------------------------------------------------------------

#[tokio::test]
async fn passes_uint8_array_content_through_write_binary_file_without_lossy_conversion() {
    let (primitives, session) = build(TestPrimitives::new().resolve_under("/workspace"));
    let bytes = Bytes::from_static(&[0x00, 0x01, 0x02, 0xff]);

    session
        .write_binary_file("assets/binary.bin", bytes.clone())
        .await
        .unwrap();

    assert_eq!(primitives.writes.lock().unwrap()[0].1, bytes);
}

// --- writeTextFile ----------------------------------------------------------------------------

#[tokio::test]
async fn encodes_a_string_as_utf8_bytes_through_write_text_file_by_default() {
    let (primitives, session) = build(TestPrimitives::new().resolve_under("/workspace"));

    session
        .write_text_file("notes/todo.txt", "buy milk".to_string())
        .await
        .unwrap();

    assert_eq!(
        *primitives.writes.lock().unwrap(),
        vec![(
            "/workspace/notes/todo.txt".to_string(),
            Bytes::from("buy milk".as_bytes())
        )]
    );
}

// --- readBinaryFile ---------------------------------------------------------------------------

#[tokio::test]
async fn collects_the_read_file_stream_into_a_uint8_array_for_read_binary_file() {
    let bytes = Bytes::from_static(&[0x00, 0x01, 0x02, 0xff]);
    let (primitives, session) = build(
        TestPrimitives::new()
            .resolve_under("/workspace")
            .content(bytes.clone()),
    );

    let result = session.read_binary_file("assets/binary.bin").await.unwrap();

    assert_eq!(
        *primitives.reads.lock().unwrap(),
        vec!["/workspace/assets/binary.bin".to_string()]
    );
    assert_eq!(result, Some(bytes));
}

#[tokio::test]
async fn returns_null_when_read_binary_file_target_is_missing() {
    let (_, session) = build(TestPrimitives::new());
    assert_eq!(session.read_binary_file("missing.bin").await.unwrap(), None);
}

// --- readFile (stream) ------------------------------------------------------------------------

#[tokio::test]
async fn returns_the_underlying_stream_from_read_file_verbatim() {
    let (_, session) = build(TestPrimitives::new().content("streamed content"));

    let stream = session.read_file("f.txt").await.unwrap().expect("stream");

    assert_eq!(
        stream_to_bytes(stream).await.unwrap(),
        Bytes::from("streamed content")
    );
}

// --- readTextFile: basic ----------------------------------------------------------------------

#[tokio::test]
async fn returns_null_when_the_file_does_not_exist() {
    let (_, session) = build(TestPrimitives::new());
    let result = session
        .read_text_file(text_options("missing.txt", None, None))
        .await
        .unwrap();
    assert_eq!(result, None);
}

#[tokio::test]
async fn returns_the_full_file_content_when_no_options_are_provided() {
    assert_eq!(
        read_range("line one\nline two\n", None, None)
            .await
            .as_deref(),
        Some("line one\nline two\n")
    );
}

#[tokio::test]
async fn resolves_the_path_before_reading() {
    let (primitives, session) = build(
        TestPrimitives::new()
            .resolve_under("/cwd")
            .content("content"),
    );

    session
        .read_text_file(text_options("relative.txt", None, None))
        .await
        .unwrap();

    assert_eq!(
        *primitives.reads.lock().unwrap(),
        vec!["/cwd/relative.txt".to_string()]
    );
}

// --- readTextFile: line ranges ----------------------------------------------------------------

#[tokio::test]
async fn returns_a_single_line_with_start_line_and_end_line_equal() {
    assert_eq!(
        read_range("alpha\nbeta\ngamma\n", Some(2), Some(2))
            .await
            .as_deref(),
        Some("beta\n")
    );
}

#[tokio::test]
async fn returns_a_range_of_lines() {
    assert_eq!(
        read_range("one\ntwo\nthree\nfour\n", Some(2), Some(3))
            .await
            .as_deref(),
        Some("two\nthree\n")
    );
}

#[tokio::test]
async fn returns_from_start_line_through_eof_when_end_line_is_omitted() {
    assert_eq!(
        read_range("a\nb\nc", Some(2), None).await.as_deref(),
        Some("b\nc")
    );
}

#[tokio::test]
async fn clamps_end_line_to_eof_without_error() {
    assert_eq!(
        read_range("a\nb\n", Some(1), Some(999)).await.as_deref(),
        Some("a\nb\n")
    );
}

#[tokio::test]
async fn returns_empty_string_when_start_line_is_past_eof() {
    assert_eq!(
        read_range("only\n", Some(5), None).await.as_deref(),
        Some("")
    );
}

#[tokio::test]
async fn returns_from_line_1_through_end_line_when_start_line_is_omitted() {
    assert_eq!(
        read_range("a\nb\nc\n", None, Some(2)).await.as_deref(),
        Some("a\nb\n")
    );
}

// --- readTextFile: preserves original line endings --------------------------------------------

#[tokio::test]
async fn preserves_crlf_line_endings_in_ranged_reads() {
    assert_eq!(
        read_range("alpha\r\nbeta\r\ngamma\r\n", Some(1), Some(2))
            .await
            .as_deref(),
        Some("alpha\r\nbeta\r\n")
    );
}

#[tokio::test]
async fn preserves_bare_cr_line_endings_in_ranged_reads() {
    assert_eq!(
        read_range("alpha\rbeta\rgamma\r", Some(2), Some(2))
            .await
            .as_deref(),
        Some("beta\r")
    );
}

#[tokio::test]
async fn handles_file_without_trailing_newline() {
    assert_eq!(
        read_range("first\nsecond", Some(2), Some(2))
            .await
            .as_deref(),
        Some("second")
    );
}

// --- readTextFile: validation -----------------------------------------------------------------

/// eve: "throws for non-integer startLine". `start_line` is a `u64`, so a fractional line is
/// unrepresentable; the runtime check that remains is the positive-integer one.
#[tokio::test]
async fn throws_for_non_integer_start_line() {
    assert_eq!(
        read_range_error(Some(0), None).await,
        "startLine must be a positive integer (1-based)."
    );
}

#[tokio::test]
async fn throws_for_zero_start_line() {
    assert_eq!(
        read_range_error(Some(0), None).await,
        "startLine must be a positive integer (1-based)."
    );
}

/// eve: "throws for negative endLine". `end_line` is a `u64`; zero is the non-positive value
/// that reaches the runtime check.
#[tokio::test]
async fn throws_for_negative_end_line() {
    assert_eq!(
        read_range_error(None, Some(0)).await,
        "endLine must be a positive integer (1-based)."
    );
}

#[tokio::test]
async fn throws_when_start_line_exceeds_end_line() {
    assert_eq!(
        read_range_error(Some(5), Some(3)).await,
        "startLine must not be greater than endLine."
    );
}

#[tokio::test]
async fn does_not_throw_for_valid_range_options() {
    assert_eq!(
        read_range("a\nb\nc\n", Some(1), Some(3)).await.as_deref(),
        Some("a\nb\nc\n")
    );
}
