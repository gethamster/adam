//! Ported from `execution/sandbox/bindings/just-bash.scenario.test.ts`.
//!
//! eve's `just-bash` backend (a JS bash interpreter over a virtual filesystem) is replaced in adam
//! by the `shell` backend (a pure-Rust bash interpreter over a jailed session directory; see
//! `docs/sandbox.md`, decision 10). The session-surface, template and seeding cases run against
//! it 1:1. Not ported: the custom-filesystem and custom-command cases (adam's shell backend takes
//! no authored filesystem or command factories) and the template prune/touch cases (the shell
//! backend keeps no template recency index to prune).

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use adam_definitions::sandbox::{
    SandboxBackend, SandboxBackendCreateInput, SandboxBackendHandle, SandboxBackendPrewarmInput,
    SandboxBackendRuntimeContext, SandboxBootstrapContext, SandboxNetworkPolicy,
    SandboxReadTextFileOptions, SandboxRemovePathOptions, SandboxRunOptions, SandboxSeedFile,
};
use adam_sandbox_shell::{BACKEND_NAME, ShellBackend};
use bytes::Bytes;
use futures::StreamExt;

fn runtime_context(app_root: &Path) -> SandboxBackendRuntimeContext {
    SandboxBackendRuntimeContext {
        app_root: app_root.to_str().expect("utf-8 path").to_string(),
    }
}

fn create_input(
    app_root: &Path,
    session_key: &str,
    template_key: Option<&str>,
) -> SandboxBackendCreateInput {
    SandboxBackendCreateInput {
        template_key: template_key.map(str::to_string),
        session_key: session_key.to_string(),
        existing_metadata: None,
        tags: None,
        runtime_context: runtime_context(app_root),
    }
}

fn prewarm_input(
    app_root: &Path,
    template_key: &str,
    seed_files: Vec<SandboxSeedFile>,
) -> SandboxBackendPrewarmInput {
    SandboxBackendPrewarmInput {
        template_key: template_key.to_string(),
        bootstrap: None,
        log: None,
        runtime_context: runtime_context(app_root),
        seed_files,
    }
}

fn seed(path: &str, content: &'static str) -> SandboxSeedFile {
    SandboxSeedFile {
        path: path.to_string(),
        content: Bytes::from_static(content.as_bytes()),
    }
}

async fn fresh_session(app_root: &Path) -> Box<dyn SandboxBackendHandle> {
    ShellBackend
        .create(create_input(app_root, "session-1", None))
        .await
        .expect("session")
}

async fn read(handle: &dyn SandboxBackendHandle, path: &str) -> Option<String> {
    handle
        .session()
        .read_text_file(SandboxReadTextFileOptions {
            path: path.to_string(),
            ..Default::default()
        })
        .await
        .expect("read")
}

/// "writes a file via the public session and reads it back"
#[tokio::test]
async fn writes_a_file_via_the_public_session_and_reads_it_back() {
    let app_root = tempfile::tempdir().unwrap();
    let handle = fresh_session(app_root.path()).await;
    handle
        .session()
        .write_text_file("hello.txt", "hi there".to_string())
        .await
        .unwrap();
    assert_eq!(
        read(handle.as_ref(), "hello.txt").await.as_deref(),
        Some("hi there")
    );
}

/// "passes env vars to a command run via the public session"
#[tokio::test]
async fn passes_env_vars_to_a_command_run_via_the_public_session() {
    let app_root = tempfile::tempdir().unwrap();
    let handle = fresh_session(app_root.path()).await;
    let mut options = SandboxRunOptions::shell("echo \"$GREETING\"");
    options.env = BTreeMap::from([("GREETING".to_string(), "hello-env".to_string())]);
    let result = handle.session().run(options).await.unwrap();
    assert_eq!(result.exit_code, 0);
    assert_eq!(result.stdout.trim(), "hello-env");
}

/// "passes env vars to a process spawned via the public session"
#[tokio::test]
async fn passes_env_vars_to_a_process_spawned_via_the_public_session() {
    let app_root = tempfile::tempdir().unwrap();
    let handle = fresh_session(app_root.path()).await;
    let mut options = SandboxRunOptions::shell("echo \"$GREETING\"");
    options.env = BTreeMap::from([("GREETING".to_string(), "hello-spawn".to_string())]);
    let process = handle.session().spawn(options).await.unwrap();
    let mut stdout = Vec::new();
    {
        let mut stream = process.stdout();
        while let Some(chunk) = stream.next().await {
            stdout.extend_from_slice(&chunk.unwrap());
        }
    }
    assert_eq!(process.wait().await.unwrap(), 0);
    assert_eq!(String::from_utf8_lossy(&stdout).trim(), "hello-spawn");
}

/// "rejects setNetworkPolicy — the just-bash engine cannot broker"
#[tokio::test]
async fn rejects_set_network_policy_the_engine_cannot_broker() {
    let app_root = tempfile::tempdir().unwrap();
    let handle = fresh_session(app_root.path()).await;
    let error = handle
        .session()
        .set_network_policy(SandboxNetworkPolicy::DENY_ALL)
        .await
        .expect_err("rejected");
    assert!(error.to_string().contains("not supported"), "{error}");
}

/// "readFile returns null for a missing file"
#[tokio::test]
async fn read_file_returns_null_for_a_missing_file() {
    let app_root = tempfile::tempdir().unwrap();
    let handle = fresh_session(app_root.path()).await;
    assert_eq!(read(handle.as_ref(), "missing.txt").await, None);
    assert!(
        handle
            .session()
            .read_binary_file("missing.bin")
            .await
            .unwrap()
            .is_none()
    );
}

/// "writeFile creates parent directories recursively"
#[tokio::test]
async fn write_file_creates_parent_directories_recursively() {
    let app_root = tempfile::tempdir().unwrap();
    let handle = fresh_session(app_root.path()).await;
    handle
        .session()
        .write_text_file("a/b/c/deep.txt", "deep".to_string())
        .await
        .unwrap();
    assert_eq!(
        read(handle.as_ref(), "a/b/c/deep.txt").await.as_deref(),
        Some("deep")
    );
}

/// "writeFile overwrites an existing file"
#[tokio::test]
async fn write_file_overwrites_an_existing_file() {
    let app_root = tempfile::tempdir().unwrap();
    let handle = fresh_session(app_root.path()).await;
    let session = handle.session();
    session
        .write_text_file("note.txt", "first version".to_string())
        .await
        .unwrap();
    session
        .write_text_file("note.txt", "second".to_string())
        .await
        .unwrap();
    assert_eq!(
        read(handle.as_ref(), "note.txt").await.as_deref(),
        Some("second")
    );
}

/// "removePath deletes a recursive directory tree"
#[tokio::test]
async fn remove_path_deletes_a_recursive_directory_tree() {
    let app_root = tempfile::tempdir().unwrap();
    let handle = fresh_session(app_root.path()).await;
    let session = handle.session();
    session
        .write_text_file("skills/tenant/SKILL.md", "# Tenant".to_string())
        .await
        .unwrap();
    session
        .write_text_file("skills/tenant/references/policy.md", "policy".to_string())
        .await
        .unwrap();
    session
        .remove_path(SandboxRemovePathOptions {
            path: "skills/tenant".into(),
            force: true,
            recursive: true,
            abort: None,
        })
        .await
        .unwrap();
    assert_eq!(read(handle.as_ref(), "skills/tenant/SKILL.md").await, None);
    assert_eq!(
        read(handle.as_ref(), "skills/tenant/references/policy.md").await,
        None
    );
}

/// "preserves files across capture and reconnect"
#[tokio::test]
async fn preserves_files_across_capture_and_reconnect() {
    let app_root = tempfile::tempdir().unwrap();
    let backend = ShellBackend;
    backend
        .prewarm(prewarm_input(app_root.path(), "tpl-reconnect", vec![]))
        .await
        .unwrap();
    let first = backend
        .create(create_input(
            app_root.path(),
            "session-reconnect",
            Some("tpl-reconnect"),
        ))
        .await
        .unwrap();
    first
        .session()
        .write_text_file("persisted.txt", "survives reconnect".to_string())
        .await
        .unwrap();
    first.stop().await.unwrap();
    let state = first.capture_state().await.unwrap();
    assert_eq!(state.backend_name, BACKEND_NAME);
    assert_eq!(state.session_key, "session-reconnect");

    let mut input = create_input(app_root.path(), "session-reconnect", Some("tpl-reconnect"));
    input.existing_metadata = Some(state.metadata);
    let second = backend.create(input).await.unwrap();
    assert_eq!(
        read(second.as_ref(), "persisted.txt").await.as_deref(),
        Some("survives reconnect")
    );
}

/// "supports readFile with line range options"
#[tokio::test]
async fn supports_read_file_with_line_range_options() {
    let app_root = tempfile::tempdir().unwrap();
    let handle = fresh_session(app_root.path()).await;
    handle
        .session()
        .write_text_file("lines.txt", "alpha\nbeta\ngamma\ndelta\n".to_string())
        .await
        .unwrap();
    let range = handle
        .session()
        .read_text_file(SandboxReadTextFileOptions {
            path: "lines.txt".into(),
            start_line: Some(2),
            end_line: Some(3),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(range.as_deref(), Some("beta\ngamma\n"));
}

/// "resolves relative paths from the sandbox working directory"
#[tokio::test]
async fn resolves_relative_paths_from_the_sandbox_working_directory() {
    let app_root = tempfile::tempdir().unwrap();
    let handle = fresh_session(app_root.path()).await;
    handle
        .session()
        .write_text_file("relative.txt", "relative".to_string())
        .await
        .unwrap();
    assert_eq!(
        read(handle.as_ref(), "/workspace/relative.txt")
            .await
            .as_deref(),
        Some("relative")
    );
    let result = handle
        .session()
        .run(SandboxRunOptions::shell("cat relative.txt"))
        .await
        .unwrap();
    assert_eq!(result.stdout, "relative");
}

/// "preserves Buffer bytes written through the public session"
#[tokio::test]
async fn preserves_buffer_bytes_written_through_the_public_session() {
    let app_root = tempfile::tempdir().unwrap();
    let handle = fresh_session(app_root.path()).await;
    let bytes = Bytes::from_static(&[0x00, 0x01, 0xff, 0xfe, 0x80, 0x7f]);
    handle
        .session()
        .write_binary_file("bytes.bin", bytes.clone())
        .await
        .unwrap();
    assert_eq!(
        handle
            .session()
            .read_binary_file("bytes.bin")
            .await
            .unwrap(),
        Some(bytes)
    );
}

/// "exposes a distinct stable backend name"
#[test]
fn exposes_a_distinct_stable_backend_name() {
    assert_eq!(ShellBackend.name(), "shell");
    assert_eq!(BACKEND_NAME, "shell");
}

/// "creates a fresh session when no template key is requested"
#[tokio::test]
async fn creates_a_fresh_session_when_no_template_key_is_requested() {
    let app_root = tempfile::tempdir().unwrap();
    let handle = fresh_session(app_root.path()).await;
    let result = handle
        .session()
        .run(SandboxRunOptions::shell("find . -type f | wc -l"))
        .await
        .unwrap();
    assert_eq!(result.stdout.trim(), "0");
}

/// "reports a fresh build on first prewarm and a reuse on the second"
#[tokio::test]
async fn reports_a_fresh_build_on_first_prewarm_and_a_reuse_on_the_second() {
    let app_root = tempfile::tempdir().unwrap();
    let first = ShellBackend
        .prewarm(prewarm_input(app_root.path(), "tpl-reuse", vec![]))
        .await
        .unwrap();
    let second = ShellBackend
        .prewarm(prewarm_input(app_root.path(), "tpl-reuse", vec![]))
        .await
        .unwrap();
    assert!(!first.reused);
    assert!(second.reused);
}

/// "creates a session from a prewarmed template with seed files"
#[tokio::test]
async fn creates_a_session_from_a_prewarmed_template_with_seed_files() {
    let app_root = tempfile::tempdir().unwrap();
    ShellBackend
        .prewarm(prewarm_input(
            app_root.path(),
            "tpl-seeded",
            vec![seed("/workspace/skills/weather.md", "# Weather skill\n")],
        ))
        .await
        .unwrap();
    let handle = ShellBackend
        .create(create_input(
            app_root.path(),
            "session-seeded",
            Some("tpl-seeded"),
        ))
        .await
        .unwrap();
    assert_eq!(
        read(handle.as_ref(), "skills/weather.md").await.as_deref(),
        Some("# Weather skill\n")
    );
}

/// "writes seed files before bootstrap and captures bootstrap outputs"
#[tokio::test]
async fn writes_seed_files_before_bootstrap_and_captures_bootstrap_outputs() {
    let app_root = tempfile::tempdir().unwrap();
    let seen = Arc::new(parking_lot::Mutex::new(None::<Option<String>>));
    let observed = Arc::clone(&seen);
    let mut input = prewarm_input(
        app_root.path(),
        "tpl-seed-before-bootstrap",
        vec![seed("/workspace/seed.txt", "authored seed")],
    );
    input.bootstrap = Some(Arc::new(move |context: SandboxBootstrapContext| {
        let observed = Arc::clone(&observed);
        Box::pin(async move {
            let sandbox = (context.use_template)(None).await?;
            let seed = sandbox
                .read_text_file(SandboxReadTextFileOptions {
                    path: "/workspace/seed.txt".into(),
                    ..Default::default()
                })
                .await?;
            *observed.lock() = Some(seed);
            sandbox
                .write_text_file("/workspace/bootstrap.txt", "bootstrap output".to_string())
                .await?;
            Ok(())
        })
    }));
    ShellBackend.prewarm(input).await.unwrap();
    assert_eq!(
        seen.lock().clone(),
        Some(Some("authored seed".to_string())),
        "bootstrap sees the seed files"
    );

    let handle = ShellBackend
        .create(create_input(
            app_root.path(),
            "session-bootstrapped",
            Some("tpl-seed-before-bootstrap"),
        ))
        .await
        .unwrap();
    assert_eq!(
        read(handle.as_ref(), "seed.txt").await.as_deref(),
        Some("authored seed")
    );
    assert_eq!(
        read(handle.as_ref(), "bootstrap.txt").await.as_deref(),
        Some("bootstrap output")
    );
}

/// "does not repair an existing session directory with later seed files"
#[tokio::test]
async fn does_not_repair_an_existing_session_directory_with_later_seed_files() {
    let app_root = tempfile::tempdir().unwrap();
    let backend = ShellBackend;
    backend
        .prewarm(prewarm_input(app_root.path(), "tpl-seeded-later", vec![]))
        .await
        .unwrap();
    let initial = backend
        .create(create_input(
            app_root.path(),
            "session-seeded-later",
            Some("tpl-seeded-later"),
        ))
        .await
        .unwrap();
    let state = initial.capture_state().await.unwrap();
    initial.shutdown().await.unwrap();

    backend
        .prewarm(prewarm_input(
            app_root.path(),
            "tpl-seeded-later-next",
            vec![seed("/workspace/skills/weather.md", "# Weather skill\n")],
        ))
        .await
        .unwrap();
    let mut input = create_input(
        app_root.path(),
        "session-seeded-later",
        Some("tpl-seeded-later-next"),
    );
    input.existing_metadata = Some(state.metadata);
    let seeded = backend.create(input).await.unwrap();
    let result = seeded
        .session()
        .run(SandboxRunOptions::shell("find . -type f | wc -l"))
        .await
        .unwrap();
    assert_eq!(result.stdout.trim(), "0");
}

/// `just-bash-runtime.integration.test.ts`: "disposes the interpreter and removes the session root"
#[tokio::test]
async fn disposes_the_interpreter_and_removes_the_session_root() {
    let app_root = tempfile::tempdir().unwrap();
    let handle = fresh_session(app_root.path()).await;
    handle
        .session()
        .write_text_file("scratch.txt", "x".to_string())
        .await
        .unwrap();
    let session_root = app_root
        .path()
        .join(".adam/sandbox/shell/sessions/session-1");
    assert!(session_root.exists());
    handle
        .delete(adam_definitions::sandbox::SandboxDeleteOptions::default())
        .await
        .unwrap();
    assert!(!session_root.exists());
}
