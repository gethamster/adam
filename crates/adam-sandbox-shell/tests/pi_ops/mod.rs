mod contracts;
mod runtime_context;
mod safety;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use adam_definitions::sandbox::{
    SandboxBackend, SandboxBackendCreateInput, SandboxBackendHandle, SandboxBackendRuntimeContext,
    SandboxSession,
};
use adam_definitions::sandbox_filesystem::SandboxPathPolicy;
use adam_sandbox::pi_remote_ops::{PiGrepOptions, PiRemoteOps};
use adam_sandbox_shell::ShellBackend;

struct Fixture {
    _directory: tempfile::TempDir,
    root: PathBuf,
    handle: Box<dyn SandboxBackendHandle>,
}

impl Fixture {
    async fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let handle = ShellBackend
            .create(SandboxBackendCreateInput {
                template_key: None,
                session_key: "pi-remote-ops".into(),
                existing_metadata: None,
                tags: None,
                runtime_context: SandboxBackendRuntimeContext {
                    app_root: directory.path().to_str().unwrap().into(),
                },
            })
            .await
            .unwrap();
        let root = directory
            .path()
            .join(".adam/sandbox/shell/sessions/pi-remote-ops");
        for name in ["repo", "skills", "outside"] {
            std::fs::create_dir(root.join(name)).unwrap();
        }
        Self {
            _directory: directory,
            root,
            handle,
        }
    }

    fn policy() -> SandboxPathPolicy {
        SandboxPathPolicy {
            workspace: "/workspace/repo".into(),
            readable_roots: vec!["/workspace/skills".into()],
        }
    }

    async fn ops(&self) -> PiRemoteOps {
        Self::from_session(self.handle.session()).await
    }

    async fn from_session(session: Arc<dyn SandboxSession>) -> PiRemoteOps {
        PiRemoteOps::new(session, Self::policy()).await.unwrap()
    }

    fn seed(&self, name: &str, content: &[u8]) {
        let target = self.root.join(name);
        std::fs::create_dir_all(target.parent().unwrap()).unwrap();
        std::fs::write(target, content).unwrap();
    }

    #[cfg(unix)]
    fn link(&self, target: impl AsRef<Path>, name: &str) {
        std::os::unix::fs::symlink(target, self.root.join(name)).unwrap();
    }
}

#[cfg(unix)]
#[tokio::test]
async fn native_public_consumer_completes_six_operations_through_chained_paths() {
    let fixture = Fixture::new().await;
    fixture.seed("repo/target/docs/read.txt", b"read content\n");
    fixture.seed("repo/target/docs/edit.txt", b"old content\nold again\n");
    fixture.seed("repo/target/docs/search.txt", b"search needle\n");
    fixture.link("target", "repo/intermediate");
    fixture.link("intermediate/docs", "repo/linked-docs");
    let ops = fixture.ops().await;
    assert_eq!(
        ops.read_buffer("linked-docs/read.txt")
            .await
            .unwrap()
            .as_ref(),
        b"read content\n"
    );
    ops.write_file(
        "linked-docs/missing/nested/written.txt",
        "written content\n",
    )
    .await
    .unwrap();
    assert_eq!(
        ops.edit_file("linked-docs/edit.txt", "old", "updated")
            .await
            .unwrap(),
        "updated content\nold again\n"
    );
    assert_eq!(
        ops.list_directory("linked-docs", 500).await.unwrap(),
        ["edit.txt", "missing/", "read.txt", "search.txt"]
    );
    assert_eq!(
        ops.find_files("**/*.txt", "linked-docs", 1000)
            .await
            .unwrap(),
        [
            "edit.txt",
            "missing/nested/written.txt",
            "read.txt",
            "search.txt"
        ]
    );
    let matches = ops
        .grep_files(
            "needle",
            PiGrepOptions {
                path: "linked-docs".into(),
                literal: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(
        matches.contains("target/docs/search.txt:1:search needle"),
        "{matches}"
    );
    assert_eq!(
        std::fs::read(
            fixture
                .root
                .join("repo/target/docs/missing/nested/written.txt")
        )
        .unwrap(),
        b"written content\n"
    );
    ops.access("linked-docs/read.txt").await.unwrap();
    assert!(ops.access("missing").await.is_err());
    assert!(
        ops.edit_file("linked-docs/edit.txt", "absent text", "replacement")
            .await
            .is_err()
    );
}

#[cfg(unix)]
#[tokio::test]
async fn native_all_operations_reject_intermediate_links_outside_read_or_write_roots() {
    let fixture = Fixture::new().await;
    fixture.seed("outside/secret.txt", b"outside needle\n");
    fixture.link("../outside", "repo/outside-link");
    fixture.link("../skills", "repo/skill-link");
    fixture.seed("skills/SKILL.md", b"approved skill\n");
    let ops = fixture.ops().await;
    assert!(
        ops.read_buffer("outside-link/secret.txt")
            .await
            .unwrap_err()
            .to_string()
            .contains("readable roots")
    );
    assert!(
        ops.write_file("outside-link/new.txt", "must not write")
            .await
            .is_err()
    );
    assert!(
        ops.edit_file("outside-link/secret.txt", "outside", "changed")
            .await
            .is_err()
    );
    assert!(ops.list_directory("outside-link", 500).await.is_err());
    assert!(ops.find_files("**", "outside-link", 1000).await.is_err());
    assert!(
        ops.grep_files(
            "needle",
            PiGrepOptions {
                path: "outside-link".into(),
                ..Default::default()
            }
        )
        .await
        .is_err()
    );
    assert_eq!(
        ops.read_buffer("/workspace/skills/SKILL.md")
            .await
            .unwrap()
            .as_ref(),
        b"approved skill\n"
    );
    assert_eq!(
        ops.read_buffer("skill-link/SKILL.md")
            .await
            .unwrap()
            .as_ref(),
        b"approved skill\n"
    );
    assert!(
        ops.write_file("skill-link/SKILL.md", "forbidden")
            .await
            .is_err()
    );
    assert!(
        ops.write_file("/workspace/skills/new", "forbidden")
            .await
            .is_err()
    );
    assert_eq!(
        std::fs::read(fixture.root.join("outside/secret.txt")).unwrap(),
        b"outside needle\n"
    );
    assert!(!fixture.root.join("outside/new.txt").exists());
    assert_eq!(
        std::fs::read(fixture.root.join("skills/SKILL.md")).unwrap(),
        b"approved skill\n"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn native_lossless_names_do_not_alias_outside_decoys() {
    let fixture = Fixture::new().await;
    fixture.seed("outside/secret", b"outside unchanged");
    let ops = fixture.ops().await;
    for (index, name) in [
        "target ",
        "internal\nnewline",
        "trailing\n",
        "__PI_REALPATH_FRAME__",
    ]
    .into_iter()
    .enumerate()
    {
        fixture.seed(&format!("repo/{name}"), b"inside");
        let trimmed = name.trim();
        if trimmed != name {
            fixture.link("../outside/secret", &format!("repo/{trimmed}"));
        }
        let alias = format!("alias-{index}");
        fixture.link(name, &format!("repo/{alias}"));
        assert_eq!(ops.read_buffer(&alias).await.unwrap().as_ref(), b"inside");
        ops.write_file(&alias, "updated").await.unwrap();
        assert_eq!(
            std::fs::read(fixture.root.join("repo").join(name)).unwrap(),
            b"updated"
        );
    }
    assert_eq!(
        std::fs::read(fixture.root.join("outside/secret")).unwrap(),
        b"outside unchanged"
    );
    let listed = ops.list_directory(".", 500).await.unwrap();
    assert!(listed.contains(&"trailing\n".into()));
    assert!(listed.contains(&"internal\nnewline".into()));
    let found = ops.find_files("**", ".", 1000).await.unwrap();
    assert!(found.contains(&"trailing\n".into()));
}

#[cfg(unix)]
#[tokio::test]
async fn native_invalid_utf8_target_rejects_before_read_write_or_callback() {
    use std::ffi::OsString;
    use std::os::unix::ffi::OsStringExt;
    let fixture = Fixture::new().await;
    fixture.seed("repo/raw-\u{fffd}", b"replacement unchanged");
    fixture.link(OsString::from_vec(b"raw-\xff".to_vec()), "repo/raw-alias");
    let ops = fixture.ops().await;
    assert!(ops.read_buffer("raw-alias").await.is_err());
    assert!(ops.write_file("raw-alias", "forbidden").await.is_err());
    assert_eq!(
        std::fs::read(fixture.root.join("repo/raw-\u{fffd}")).unwrap(),
        b"replacement unchanged"
    );
}

#[tokio::test]
async fn native_logging_and_existing_session_lifecycle_preserve_actual_capability() {
    let fixture = Fixture::new().await;
    fixture.seed("repo/existing", b"before reopen");
    let wrapped = adam_sandbox::create_logging_sandbox_session(fixture.handle.session(), None);
    let ops = Fixture::from_session(wrapped).await;
    ops.write_file("existing", "after write").await.unwrap();
    assert_eq!(
        ops.edit_file("existing", "after", "after").await.unwrap(),
        "after write"
    );
    assert_eq!(
        ops.read_buffer("existing").await.unwrap().as_ref(),
        b"after write"
    );
    assert_eq!(ops.list_directory(".", 10).await.unwrap(), ["existing"]);
    assert_eq!(ops.find_files("**", ".", 10).await.unwrap(), ["existing"]);
    assert_eq!(
        ops.grep_files("after", PiGrepOptions::default())
            .await
            .unwrap(),
        "existing:1:after write"
    );
    drop(ops);
    let state = fixture.handle.capture_state().await.unwrap();
    fixture.handle.stop().await.unwrap();
    let resumed = ShellBackend
        .create(SandboxBackendCreateInput {
            template_key: None,
            session_key: state.session_key,
            existing_metadata: Some(state.metadata),
            tags: None,
            runtime_context: SandboxBackendRuntimeContext {
                app_root: fixture._directory.path().to_str().unwrap().into(),
            },
        })
        .await
        .unwrap();
    let reopened = Fixture::from_session(resumed.session()).await;
    assert_eq!(
        reopened.read_buffer("existing").await.unwrap().as_ref(),
        b"after write"
    );
    drop(reopened);
    // A facade borrows session authority; dropping it must not delete the sandbox.
    assert!(fixture.root.join("repo/existing").exists());
}

#[cfg(unix)]
#[tokio::test]
async fn native_policy_roots_are_canonical_capabilities_not_mutable_symlink_aliases() {
    let fixture = Fixture::new().await;
    fixture.seed("outside/secret", b"outside unchanged");
    fixture.link("outside", "workspace-alias");
    let invalid = SandboxPathPolicy {
        workspace: "/workspace/workspace-alias".into(),
        readable_roots: vec![],
    };
    assert!(
        PiRemoteOps::new(fixture.handle.session(), invalid)
            .await
            .is_err()
    );
    let ops = fixture.ops().await;
    std::fs::rename(
        fixture.root.join("repo"),
        fixture.root.join("original-repo"),
    )
    .unwrap();
    fixture.link("outside", "repo");
    assert!(ops.read_buffer("secret").await.is_err());
    assert!(ops.write_file("new", "forbidden").await.is_err());
    assert!(!fixture.root.join("outside/new").exists());
    assert_eq!(
        std::fs::read(fixture.root.join("outside/secret")).unwrap(),
        b"outside unchanged"
    );
}
