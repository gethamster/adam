//! `execution/sandbox/bindings/docker.scenario.test.ts`: the Docker backend end to end against a
//! real daemon. eve gates these behind `EVE_RUN_DOCKER_SANDBOX_SCENARIOS=1`; here they run
//! whenever a daemon and the `adam-sandbox-base` image are present and skip cleanly otherwise.

// Real-daemon scenarios poll container state on the real clock, like the backend crate itself
// (see this crate's lib.rs).
#![allow(clippy::disallowed_methods)]

use std::sync::Arc;
use std::time::Duration;

use adam_definitions::sandbox::{
    SandboxBackend, SandboxBackendCreateInput, SandboxBackendHandle, SandboxBackendPrewarmInput,
    SandboxBackendRuntimeContext, SandboxDeleteOptions, SandboxNetworkPolicy,
    SandboxReadTextFileOptions, SandboxRemovePathOptions, SandboxRunOptions, SandboxSeedFile,
};
use adam_sandbox_docker::{
    BASE_IMAGE, DockerBackend, DockerDaemonUnavailableError, DockerSandboxCreateOptions,
};
use bytes::Bytes;
use futures::StreamExt;

/// A live backend, or `None` (the test skips) without a daemon or the base image.
async fn require_docker(options: DockerSandboxCreateOptions) -> Option<DockerBackend> {
    if !adam_sandbox_docker::is_docker_daemon_available() {
        eprintln!("skipping: no Docker daemon reachable");
        return None;
    }
    let backend = DockerBackend::with_options(options).ok()?;
    if backend.client().ping().await.is_err()
        || backend.client().inspect_image(BASE_IMAGE).await.is_err()
    {
        eprintln!("skipping: Docker daemon unreachable or {BASE_IMAGE} not built");
        return None;
    }
    Some(backend)
}

fn unique(label: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("adam-sbx-scenario-{label}-{nanos}")
}

fn runtime_context(app_root: &tempfile::TempDir) -> SandboxBackendRuntimeContext {
    SandboxBackendRuntimeContext {
        app_root: app_root.path().display().to_string(),
    }
}

fn create_input(
    app_root: &tempfile::TempDir,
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

/// Prewarms a template carrying one seed file and returns its key and image reference.
async fn prewarm_template(
    backend: &DockerBackend,
    app_root: &tempfile::TempDir,
) -> (String, String) {
    let template_key = unique("tpl");
    let input = || SandboxBackendPrewarmInput {
        template_key: template_key.clone(),
        bootstrap: None,
        log: None,
        runtime_context: runtime_context(app_root),
        seed_files: vec![SandboxSeedFile {
            path: "/workspace/skills/weather.md".to_string(),
            content: Bytes::from_static(b"# Weather skill\n"),
        }],
    };
    assert!(!backend.prewarm(input()).await.unwrap().reused);
    assert!(backend.prewarm(input()).await.unwrap().reused);
    let image = backend
        .template_image_reference(&template_key)
        .await
        .unwrap()
        .unwrap();
    (template_key, image)
}

async fn remove_image(backend: &DockerBackend, image: &str) {
    backend
        .client()
        .remove_image(
            image,
            Some(bollard::query_parameters::RemoveImageOptions {
                force: true,
                ..Default::default()
            }),
            None,
        )
        .await
        .ok();
}

async fn run(handle: &dyn SandboxBackendHandle, command: &str) -> (i32, String) {
    let result = handle
        .session()
        .run(SandboxRunOptions::shell(command))
        .await
        .unwrap();
    (result.exit_code, result.stdout)
}

async fn delete(handle: Box<dyn SandboxBackendHandle>) {
    handle
        .delete(SandboxDeleteOptions::default())
        .await
        .unwrap();
}

async fn collect(
    stream: adam_definitions::BoxStream<'_, Result<Bytes, adam_definitions::BoxError>>,
) -> String {
    let chunks: Vec<_> = stream.collect().await;
    chunks
        .into_iter()
        .map(|chunk| String::from_utf8(chunk.unwrap().to_vec()).unwrap())
        .collect()
}

/// "fails with an actionable error when the docker executable is missing": adam talks to the
/// daemon API rather than a `docker` executable, so the missing piece is a reachable daemon.
#[tokio::test]
async fn fails_with_an_actionable_error_when_docker_is_unreachable() {
    let unreachable =
        bollard::Docker::connect_with_http("http://127.0.0.1:1", 2, bollard::API_DEFAULT_VERSION)
            .unwrap();
    let backend = DockerBackend::from_client(unreachable, Default::default());
    let app_root = tempfile::tempdir().unwrap();
    let Err(error) = backend
        .prewarm(SandboxBackendPrewarmInput {
            template_key: "tpl-x".to_string(),
            bootstrap: None,
            log: None,
            runtime_context: runtime_context(&app_root),
            seed_files: Vec::new(),
        })
        .await
    else {
        panic!("prewarm must fail without a daemon");
    };
    assert!(
        error
            .downcast_ref::<DockerDaemonUnavailableError>()
            .is_some()
    );
}

/// "prewarms a template with seed files and opens a session from it"
#[tokio::test]
async fn prewarms_a_template_with_seed_files_and_opens_a_session_from_it() {
    let Some(backend) = require_docker(Default::default()).await else {
        return;
    };
    let app_root = tempfile::tempdir().unwrap();
    let (template_key, image) = prewarm_template(&backend, &app_root).await;
    let handle = backend
        .create(create_input(
            &app_root,
            &unique("seeded"),
            Some(&template_key),
        ))
        .await
        .unwrap();
    assert_eq!(
        run(handle.as_ref(), "cat /workspace/skills/weather.md").await,
        (0, "# Weather skill\n".to_string())
    );
    delete(handle).await;
    remove_image(&backend, &image).await;
}

/// "runs commands with env vars and streams spawned output"
#[tokio::test]
async fn runs_commands_with_env_vars_and_streams_spawned_output() {
    let Some(backend) = require_docker(Default::default()).await else {
        return;
    };
    let app_root = tempfile::tempdir().unwrap();
    let handle = backend
        .create(create_input(&app_root, &unique("env"), None))
        .await
        .unwrap();
    let mut options = SandboxRunOptions::shell(r#"echo "$DEPLOY_ENV""#);
    options.env.insert("DEPLOY_ENV".into(), "staging".into());
    let result = handle.session().run(options).await.unwrap();
    assert_eq!(result.exit_code, 0);
    assert_eq!(result.stdout.trim(), "staging");

    let spawned = handle
        .session()
        .spawn(SandboxRunOptions::shell("printf out; printf err >&2"))
        .await
        .unwrap();
    let (stdout, stderr, waited) = tokio::join!(
        collect(spawned.stdout()),
        collect(spawned.stderr()),
        spawned.wait()
    );
    assert_eq!(waited.unwrap(), 0);
    assert_eq!(stdout, "out");
    assert_eq!(stderr, "err");
    delete(handle).await;
}

/// "kill() terminates the spawned process tree inside the container"
#[tokio::test]
async fn kill_terminates_the_spawned_process_tree_inside_the_container() {
    let Some(backend) = require_docker(Default::default()).await else {
        return;
    };
    let app_root = tempfile::tempdir().unwrap();
    let handle = backend
        .create(create_input(&app_root, &unique("kill-tree"), None))
        .await
        .unwrap();
    // The patterns are assembled at runtime so the counting command never matches itself.
    let count_survivors = [
        r#"pat_a="sleep 3"; pat_a="${pat_a}27""#,
        r#"pat_b="sleep 3"; pat_b="${pat_b}13""#,
        "count=0",
        "for f in /proc/[0-9]*/cmdline; do",
        r#"  c="$(tr "\0" " " < "$f" 2>/dev/null)""#,
        r#"  case "$c" in *"$pat_a"*|*"$pat_b"*) count=$((count+1)) ;; esac"#,
        "done",
        r#"echo "$count""#,
    ]
    .join("\n");

    // A foreground child plus a backgrounded one exercises the recursive tree kill beyond the
    // immediate wrapper pid.
    let spawned = handle
        .session()
        .spawn(SandboxRunOptions::shell("sleep 327 & sleep 313"))
        .await
        .unwrap();
    let mut running = 0;
    for _ in 0..50 {
        running = run(handle.as_ref(), &count_survivors)
            .await
            .1
            .trim()
            .parse()
            .unwrap();
        if running >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(running >= 2, "{running}");

    spawned.kill().await.unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(10), spawned.wait()).await;
    assert_eq!(
        run(handle.as_ref(), &count_survivors).await,
        (0, "0\n".to_string())
    );
    delete(handle).await;
}

/// "round-trips files, preserves binary bytes, and removes paths"
#[tokio::test]
async fn round_trips_files_preserves_binary_bytes_and_removes_paths() {
    let Some(backend) = require_docker(Default::default()).await else {
        return;
    };
    let app_root = tempfile::tempdir().unwrap();
    let handle = backend
        .create(create_input(&app_root, &unique("files"), None))
        .await
        .unwrap();
    let session = handle.session();
    let read = |path: &'static str| {
        let session = session.clone();
        async move {
            session
                .read_text_file(SandboxReadTextFileOptions {
                    path: path.into(),
                    ..Default::default()
                })
                .await
                .unwrap()
        }
    };

    session
        .write_text_file("deep/nested/note.txt", "hello".to_string())
        .await
        .unwrap();
    assert_eq!(
        read("/workspace/deep/nested/note.txt").await.as_deref(),
        Some("hello")
    );

    let bytes = Bytes::from_static(&[0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0xff, 0x00]);
    session
        .write_binary_file("assets/fixture.bin", bytes.clone())
        .await
        .unwrap();
    assert_eq!(
        run(handle.as_ref(), "wc -c < assets/fixture.bin")
            .await
            .1
            .trim(),
        bytes.len().to_string()
    );
    assert_eq!(
        session
            .read_binary_file("assets/fixture.bin")
            .await
            .unwrap(),
        Some(bytes)
    );
    assert_eq!(read("missing.txt").await, None);

    session
        .remove_path(SandboxRemovePathOptions {
            path: "deep".into(),
            force: true,
            recursive: true,
            abort: None,
        })
        .await
        .unwrap();
    assert_eq!(read("deep/nested/note.txt").await, None);
    delete(handle).await;
}

/// "flips a deny-all-created session to allow-all and back". The base image has no `ip`, so the
/// default route is read from `/proc/net/route` (destination `00000000`).
#[tokio::test]
async fn flips_a_deny_all_created_session_to_allow_all_and_back() {
    let Some(prewarmer) = require_docker(Default::default()).await else {
        return;
    };
    let app_root = tempfile::tempdir().unwrap();
    let backend = DockerBackend::with_options(DockerSandboxCreateOptions {
        network_policy: Some(SandboxNetworkPolicy::DENY_ALL),
        ..Default::default()
    })
    .unwrap();
    // The deny-all backend's own template (options participate in the template tag).
    let (template_key, image) = prewarm_template(&backend, &app_root).await;
    let handle = backend
        .create(create_input(
            &app_root,
            &unique("network-flip"),
            Some(&template_key),
        ))
        .await
        .unwrap();
    let default_routes = r#"awk '$2 == "00000000"' /proc/net/route | wc -l"#;

    assert_eq!(run(handle.as_ref(), default_routes).await.1.trim(), "0");
    handle
        .session()
        .set_network_policy(SandboxNetworkPolicy::ALLOW_ALL)
        .await
        .unwrap();
    assert_eq!(run(handle.as_ref(), default_routes).await.1.trim(), "1");
    handle
        .session()
        .set_network_policy(SandboxNetworkPolicy::DENY_ALL)
        .await
        .unwrap();
    assert_eq!(run(handle.as_ref(), default_routes).await.1.trim(), "0");
    delete(handle).await;
    remove_image(&prewarmer, &image).await;
}

/// "persists session state across shutdown and reattach"
#[tokio::test]
async fn persists_session_state_across_shutdown_and_reattach() {
    let Some(backend) = require_docker(Default::default()).await else {
        return;
    };
    let app_root = tempfile::tempdir().unwrap();
    let session_key = unique("reconnect");
    let first = backend
        .create(create_input(&app_root, &session_key, None))
        .await
        .unwrap();
    first
        .session()
        .write_text_file("persisted.txt", "survives reconnect".to_string())
        .await
        .unwrap();
    let state = first.capture_state().await.unwrap();
    assert!(state.metadata.contains_key("containerId"));
    // Server shutdown stops the container; reattach must restart it transparently.
    first.shutdown().await.unwrap();

    let mut input = create_input(&app_root, &session_key, None);
    input.existing_metadata = Some(state.metadata);
    let reconnected = Arc::new(backend.create(input).await.unwrap());
    assert_eq!(
        reconnected
            .session()
            .read_text_file(SandboxReadTextFileOptions {
                path: "persisted.txt".into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .as_deref(),
        Some("survives reconnect")
    );
    reconnected
        .delete(SandboxDeleteOptions::default())
        .await
        .unwrap();
}
