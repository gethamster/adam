mod cancellation;
mod contracts;
mod protocol;
mod transport;
use std::{path::PathBuf, sync::Arc};

use adam_definitions::{
    context::CancelToken,
    sandbox::{
        SandboxBackend, SandboxBackendCreateInput, SandboxBackendHandle,
        SandboxBackendRuntimeContext, SandboxSession,
    },
    sandbox_filesystem::SandboxPathPolicy,
};
use adam_sandbox::{
    pi_remote_ops::{PiExecOptions, PiGrepOptions},
    pi_remote_unix_ops::{RemoteUnixLimits, RemoteUnixPiOps},
};
use adam_sandbox_process::ProcessBackend;

struct Fixture {
    _directory: tempfile::TempDir,
    root: PathBuf,
    handle: Box<dyn SandboxBackendHandle>,
    session: Arc<dyn SandboxSession>,
    calls: Arc<transport::Calls>,
}
impl Fixture {
    async fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let handle = ProcessBackend::default()
            .create(SandboxBackendCreateInput {
                template_key: None,
                session_key: "pi-remote-unix".into(),
                existing_metadata: None,
                tags: None,
                runtime_context: SandboxBackendRuntimeContext {
                    app_root: directory.path().to_str().unwrap().into(),
                },
            })
            .await
            .unwrap();
        let state = handle.capture_state().await.unwrap();
        // Fixture-only canonical host spelling: production consumer never touches ambient host I/O.
        let root = PathBuf::from(state.metadata["sessionDir"].as_str().unwrap())
            .canonicalize()
            .unwrap();
        for name in ["repo", "skills", "outside"] {
            std::fs::create_dir(root.join(name)).unwrap();
        }
        let (session, calls) = transport::wrap(handle.session());
        Self {
            _directory: directory,
            root,
            handle,
            session,
            calls,
        }
    }
    fn policy(&self) -> SandboxPathPolicy {
        SandboxPathPolicy {
            workspace: self.root.join("repo").to_str().unwrap().into(),
            readable_roots: vec![self.root.join("skills").to_str().unwrap().into()],
        }
    }
    async fn ops(&self) -> RemoteUnixPiOps {
        assert!(
            self.session.filesystem().is_none(),
            "explicit remote route must exercise a provider without native typed filesystem"
        );
        RemoteUnixPiOps::new(
            self.session.clone(),
            self.policy(),
            CancelToken::new(),
            RemoteUnixLimits::default(),
        )
        .await
        .unwrap()
    }
    fn seed(&self, path: &str, bytes: &[u8]) {
        let target = self.root.join(path);
        std::fs::create_dir_all(target.parent().unwrap()).unwrap();
        std::fs::write(target, bytes).unwrap();
    }
    #[cfg(unix)]
    fn link(&self, target: &str, path: &str) {
        std::os::unix::fs::symlink(target, self.root.join(path)).unwrap();
    }
}

#[cfg(unix)]
#[tokio::test]
async fn real_remote_consumer_completes_all_six_operations_after_chained_resolution() {
    let f = Fixture::new().await;
    f.seed("repo/target/read.bin", b"raw\0bytes\xff");
    f.seed("repo/target/edit.txt", b"old and old\n");
    f.link(f.root.join("repo/target").to_str().unwrap(), "repo/first");
    f.link("first", "repo/chain");
    let ops = f.ops().await;
    assert_eq!(
        ops.read_buffer("chain/read.bin").await.unwrap().as_ref(),
        b"raw\0bytes\xff"
    );
    ops.write_file("chain/missing/nested/new.txt", "created\n")
        .await
        .unwrap();
    assert_eq!(
        ops.edit_file("chain/edit.txt", "old", "new").await.unwrap(),
        "new and old\n"
    );
    assert_eq!(
        ops.list_directory("chain", 500).await.unwrap(),
        ["edit.txt", "missing/", "read.bin"]
    );
    assert_eq!(
        ops.find_files("**/*.txt", "chain", 1000).await.unwrap(),
        ["edit.txt", "missing/nested/new.txt"]
    );
    assert!(
        ops.grep_files(
            "created",
            PiGrepOptions {
                path: "chain".into(),
                ..Default::default()
            }
        )
        .await
        .unwrap()
        .contains("target/missing/nested/new.txt:1:created")
    );
    ops.access("chain/read.bin").await.unwrap();
    assert!(ops.access("absent").await.is_err());
    assert_eq!(
        std::fs::read(f.root.join("repo/target/missing/nested/new.txt")).unwrap(),
        b"created\n"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn remote_policy_denies_all_outside_effects_and_keeps_read_only_roots() {
    let f = Fixture::new().await;
    f.seed("outside/secret", b"unchanged");
    f.seed("skills/skill", b"approved");
    f.link("../outside", "repo/escape");
    f.link(
        f.root.join("outside").to_str().unwrap(),
        "repo/absolute-escape",
    );
    f.link("../skills", "repo/skill-link");
    let ops = f.ops().await;
    assert_eq!(
        ops.read_buffer("skill-link/skill").await.unwrap().as_ref(),
        b"approved"
    );
    assert!(ops.read_buffer("escape/secret").await.is_err());
    assert!(ops.read_buffer("absolute-escape/secret").await.is_err());
    assert!(
        ops.write_file("absolute-escape/new", "forbidden")
            .await
            .is_err()
    );
    assert!(ops.write_file("escape/new", "forbidden").await.is_err());
    assert!(
        ops.edit_file("escape/secret", "unchanged", "bad")
            .await
            .is_err()
    );
    assert!(ops.list_directory("escape", 10).await.is_err());
    assert!(ops.find_files("**", "escape", 10).await.is_err());
    assert!(
        ops.grep_files(
            "unchanged",
            PiGrepOptions {
                path: "escape".into(),
                ..Default::default()
            }
        )
        .await
        .is_err()
    );
    assert!(ops.write_file("skill-link/skill", "bad").await.is_err());
    assert_eq!(
        std::fs::read(f.root.join("outside/secret")).unwrap(),
        b"unchanged"
    );
    assert!(!f.root.join("outside/new").exists());
    assert_eq!(
        std::fs::read(f.root.join("skills/skill")).unwrap(),
        b"approved"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn remote_path_framing_preserves_trailing_spaces_newlines_and_marker_like_names() {
    let f = Fixture::new().await;
    f.seed("outside/secret", b"outside unchanged");
    let ops = f.ops().await;
    for (index, name) in [
        "space ",
        "internal\nnewline",
        "trailing\n",
        "__PI_REALPATH_FRAME__",
        "quote' $(printf injected); ",
    ]
    .into_iter()
    .enumerate()
    {
        f.seed(&format!("repo/{name}"), b"inside");
        if name.trim() != name {
            f.link("../outside/secret", &format!("repo/{}", name.trim()));
        }
        let alias = format!("alias-{index}");
        f.link(name, &format!("repo/{alias}"));
        assert_eq!(ops.read_buffer(&alias).await.unwrap().as_ref(), b"inside");
        ops.write_file(&alias, "updated").await.unwrap();
        assert_eq!(
            std::fs::read(f.root.join("repo").join(name)).unwrap(),
            b"updated"
        );
    }
    assert_eq!(
        std::fs::read(f.root.join("outside/secret")).unwrap(),
        b"outside unchanged"
    );
    assert!(
        ops.list_directory(".", 500)
            .await
            .unwrap()
            .contains(&"trailing\n".into())
    );
}

#[tokio::test]
async fn remote_exec_preserves_environment_cwd_and_raw_buffered_output() {
    let f = Fixture::new().await;
    let output = Arc::new(std::sync::Mutex::new(Vec::new()));
    let record = output.clone();
    let ops = f
        .ops()
        .await
        .with_env([("PI_APPROVED_VALUE".into(), "configured".into())].into());
    let result = ops
        .exec(
            "printf '%s' \"$PI_APPROVED_VALUE\"; printf stderr >&2; printf cwd > cwd-file",
            ".",
            PiExecOptions {
                on_data: Some(Arc::new(move |bytes| record.lock().unwrap().push(bytes))),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(result.exit_code, 0);
    assert_eq!(output.lock().unwrap().concat(), b"configuredstderr");
    assert_eq!(std::fs::read(f.root.join("repo/cwd-file")).unwrap(), b"cwd");
}
