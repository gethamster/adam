//! Native regressions derived from immutable AI SDK #20989. This qualifies the owning
//! managed-shell prerequisite, not the separately unfinished Pi remote-operations adapter.

use std::path::{Path, PathBuf};

use adam_definitions::sandbox::{
    SandboxBackend, SandboxBackendCreateInput, SandboxBackendHandle, SandboxBackendRuntimeContext,
    SandboxReadTextFileOptions, SandboxRunOptions,
};
use adam_sandbox_shell::{ShellBackend, shell_quote::shell_quote};
use bytes::Bytes;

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
                session_key: "canonical-paths".into(),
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
            .join(".adam/sandbox/shell/sessions/canonical-paths");
        Self {
            _directory: directory,
            root,
            handle,
        }
    }

    async fn run(
        &self,
        command: impl Into<String>,
    ) -> adam_definitions::sandbox::SandboxCommandResult {
        let mut options = SandboxRunOptions::shell(command);
        options.timeout_ms = Some(5_000);
        self.handle.session().run(options).await.unwrap()
    }

    fn seed(&self, path: &str, bytes: &[u8]) {
        let path = self.root.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, bytes).unwrap();
    }

    #[cfg(unix)]
    fn link(&self, target: impl AsRef<Path>, link: &str) {
        std::os::unix::fs::symlink(target, self.root.join(link)).unwrap();
    }
}

#[cfg(unix)]
#[tokio::test]
async fn upstream_realpath_chains_roundtrip_through_public_read_write_and_search() {
    let fixture = Fixture::new().await;
    fixture.seed("target/docs/read.txt", b"original needle\n");
    fixture.link("target", "intermediate");
    fixture.link("intermediate/docs", "linked-docs");
    let resolved = fixture.run("realpath linked-docs/read.txt").await;
    assert_eq!(resolved.exit_code, 0, "{}", resolved.stderr);
    assert_eq!(resolved.stdout, "/workspace/target/docs/read.txt\n");
    let path = resolved.stdout.strip_suffix('\n').unwrap();
    let text = fixture
        .handle
        .session()
        .read_text_file(SandboxReadTextFileOptions {
            path: path.into(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(text.as_deref(), Some("original needle\n"));
    fixture
        .handle
        .session()
        .write_text_file(path, "updated needle\n".into())
        .await
        .unwrap();
    assert_eq!(
        std::fs::read(fixture.root.join("target/docs/read.txt")).unwrap(),
        b"updated needle\n"
    );
    let root = fixture.run("realpath linked-docs").await;
    assert_eq!(root.exit_code, 0, "{}", root.stderr);
    let root = shell_quote(root.stdout.strip_suffix('\n').unwrap());
    for command in [
        format!("cat {root}/read.txt"),
        format!("ls {root}"),
        format!("find {root} --type f"),
        format!("grep needle {root}/read.txt"),
    ] {
        let result = fixture.run(&command).await;
        assert_eq!(result.exit_code, 0, "{command}: {}", result.stderr);
        assert!(!result.stdout.is_empty(), "{command}");
    }
}

#[tokio::test]
async fn upstream_realpath_supports_missing_suffix_and_jail_absolute_operands() {
    let fixture = Fixture::new().await;
    fixture.seed("target/docs/read.txt", b"inside");
    for (input, expected) in [
        (
            "target/docs/missing/new.txt",
            "/workspace/target/docs/missing/new.txt\n",
        ),
        (
            "/target/./docs/../docs/read.txt",
            "/workspace/target/docs/read.txt\n",
        ),
        (".", "/workspace\n"),
        ("/", "/workspace\n"),
    ] {
        let result = fixture
            .run(format!("realpath {}", shell_quote(input)))
            .await;
        assert_eq!(result.exit_code, 0, "{input}: {}", result.stderr);
        assert_eq!(result.stdout, expected);
        assert!(!result.stdout.contains(fixture.root.to_str().unwrap()));
    }
}

#[cfg(unix)]
#[tokio::test]
async fn upstream_realpath_resolves_symlink_before_parent_component() {
    let fixture = Fixture::new().await;
    fixture.seed("target/docs/read.txt", b"inside");
    fixture.link("target/docs", "linked");
    let result = fixture.run("realpath linked/../new.txt").await;
    assert_eq!(result.exit_code, 0, "{}", result.stderr);
    assert_eq!(result.stdout, "/workspace/target/new.txt\n");
}

#[cfg(unix)]
#[tokio::test]
async fn upstream_realpath_preserves_spaces_newlines_and_marker_like_names() {
    let fixture = Fixture::new().await;
    for (index, target) in [
        "read-target ",
        "read\nname",
        "trailing\n",
        "__PI_REALPATH_FRAME__",
    ]
    .into_iter()
    .enumerate()
    {
        fixture.seed(target, b"inside");
        let alias = format!("alias-{index}");
        fixture.link(target, &alias);
        let result = fixture.run(format!("realpath {alias}")).await;
        assert_eq!(result.exit_code, 0, "{}", result.stderr);
        assert_eq!(result.stdout, format!("/workspace/{target}\n"));
        let readlink = fixture.run(format!("readlink {alias}")).await;
        assert_eq!(readlink.exit_code, 0, "{}", readlink.stderr);
        assert_eq!(readlink.stdout, format!("{target}\n"));
    }
}

#[cfg(unix)]
#[tokio::test]
async fn upstream_realpath_rejects_invalid_utf8_without_lossy_aliasing() {
    use std::ffi::OsString;
    use std::os::unix::ffi::OsStringExt;

    let fixture = Fixture::new().await;
    let invalid = OsString::from_vec(b"raw-\xff".to_vec());
    // APFS rejects invalid-UTF8 filenames, but permits these raw bytes in symlink contents.
    // Missing suffixes are intentionally supported, so resolution must reject the raw target
    // before any lossy conversion can alias the distinct replacement-character filename.
    fixture.seed("raw-\u{fffd}", b"replacement secret");
    fixture.link(invalid, "raw-alias");
    let result = fixture.run("realpath raw-alias").await;
    assert_ne!(result.exit_code, 0);
    assert_ne!(result.exit_code, 127, "canonical-path builtin must exist");
    assert!(result.stderr.contains("UTF-8"), "{}", result.stderr);
    assert!(result.stdout.is_empty());
    assert!(!result.stderr.contains("replacement secret"));
    assert_eq!(
        std::fs::read(fixture.root.join("raw-\u{fffd}")).unwrap(),
        b"replacement secret"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn upstream_realpath_denies_relative_and_physical_absolute_escapes() {
    let fixture = Fixture::new().await;
    let outside = tempfile::tempdir().unwrap();
    let secret = outside.path().join("secret.txt");
    std::fs::write(&secret, b"outside unchanged").unwrap();
    fixture.link(&secret, "absolute-escape");
    fixture.link("../../../../../../../../etc", "relative-escape");
    for path in ["absolute-escape", "relative-escape/passwd", "../../escape"] {
        let result = fixture.run(format!("realpath {}", shell_quote(path))).await;
        assert_ne!(result.exit_code, 0, "{path}");
        assert!(result.stdout.is_empty(), "{path}");
    }
    for path in ["absolute-escape", "relative-escape/new-file"] {
        assert!(
            fixture
                .handle
                .session()
                .write_text_file(path, "must not escape".into())
                .await
                .is_err()
        );
    }
    assert_eq!(std::fs::read(secret).unwrap(), b"outside unchanged");
}

#[cfg(unix)]
#[tokio::test]
async fn upstream_realpath_bounds_symlink_cycles_and_accepts_exactly_64_links() {
    let fixture = Fixture::new().await;
    fixture.seed("target.txt", b"inside");
    for index in (0..65).rev() {
        let target = if index == 64 {
            "target.txt".into()
        } else {
            format!("link-{}", index + 1)
        };
        fixture.link(target, &format!("link-{index}"));
    }
    let allowed = fixture.run("realpath link-1").await;
    assert_eq!(allowed.exit_code, 0, "{}", allowed.stderr);
    assert_eq!(allowed.stdout, "/workspace/target.txt\n");
    assert_ne!(fixture.run("realpath link-0").await.exit_code, 0);
    fixture.link("cycle-b", "cycle-a");
    fixture.link("cycle-a", "cycle-b");
    assert_ne!(fixture.run("realpath cycle-a").await.exit_code, 0);
}

#[cfg(unix)]
#[tokio::test]
async fn upstream_native_ln_preserves_relative_readlink_and_rejects_absolute_targets() {
    let fixture = Fixture::new().await;
    fixture.seed("target/read.txt", b"inside");
    let result = fixture
        .run("ln -s target linked && readlink linked && realpath linked/read.txt")
        .await;
    assert_eq!(result.exit_code, 0, "{}", result.stderr);
    assert_eq!(result.stdout, "target\n/workspace/target/read.txt\n");
    assert_ne!(fixture.run("ln -s /target forbidden").await.exit_code, 0);
    assert!(!fixture.root.join("forbidden").exists());
    assert_ne!(fixture.run("ln target hard-link").await.exit_code, 0);
    assert_ne!(fixture.run("ln -s ../outside rejected").await.exit_code, 0);
    assert_ne!(fixture.run("ln -s target ../../escape").await.exit_code, 0);
    assert_ne!(
        fixture.run("ln -s missing target/read.txt").await.exit_code,
        0
    );
    assert_eq!(
        std::fs::read(fixture.root.join("target/read.txt")).unwrap(),
        b"inside"
    );
    assert_ne!(fixture.run("readlink target/read.txt").await.exit_code, 0);
    std::fs::create_dir(fixture.root.join("nested")).unwrap();
    let nested = fixture
        .run("ln -s ../target nested/link && readlink nested/link && realpath nested/link/read.txt")
        .await;
    assert_eq!(nested.exit_code, 0, "{}", nested.stderr);
    assert_eq!(nested.stdout, "../target\n/workspace/target/read.txt\n");
}

#[tokio::test]
async fn upstream_public_canonical_path_api_denies_empty_and_outside_cwd() {
    let root = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let jail = adam_sandbox_shell::Jail::open(root.path()).unwrap();
    assert!(jail.canonicalize_from(root.path(), "").is_err());
    assert!(jail.canonicalize_from(outside.path(), "relative").is_err());
    assert_eq!(
        jail.canonicalize_from(root.path(), "/").unwrap(),
        "/workspace"
    );
    std::fs::write(root.path().join("regular"), b"inside").unwrap();
    assert!(
        jail.canonicalize_from(root.path(), "regular/child")
            .is_err()
    );
}

#[tokio::test]
async fn upstream_canonical_workspace_namespace_roundtrips_distinct_literal_names() {
    let fixture = Fixture::new().await;
    for (name, bytes) in [
        ("evil", "different short name"),
        ("workspaceevil", "literal workspace prefix"),
        ("plain.txt", "legacy workspace alias"),
        ("workspace/plain.txt", "literal workspace directory"),
        (
            "workspace/workspace/plain.txt",
            "repeated literal directory",
        ),
    ] {
        fixture.seed(name, bytes.as_bytes());
        let result = fixture.run(format!("realpath {}", shell_quote(name))).await;
        assert_eq!(result.exit_code, 0, "{}", result.stderr);
        assert_eq!(result.stdout, format!("/workspace/{name}\n"));
        let path = result.stdout.strip_suffix('\n').unwrap();
        let read = fixture
            .handle
            .session()
            .read_text_file(SandboxReadTextFileOptions {
                path: path.into(),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(read.as_deref(), Some(bytes));
        let cat = fixture.run(format!("cat {}", shell_quote(path))).await;
        assert_eq!(cat.exit_code, 0, "{}", cat.stderr);
        assert_eq!(cat.stdout, bytes);
        let updated = format!("updated literal {name}");
        fixture
            .handle
            .session()
            .write_text_file(path, updated.clone())
            .await
            .unwrap();
        assert_eq!(
            std::fs::read_to_string(fixture.root.join(name)).unwrap(),
            updated
        );
    }
    let literal = fixture
        .handle
        .session()
        .read_text_file(SandboxReadTextFileOptions {
            path: "/workspaceevil".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(literal.as_deref(), Some("updated literal workspaceevil"));
    assert_eq!(
        fixture.run("realpath /workspace/plain.txt").await.stdout,
        "/workspace/plain.txt\n"
    );
    assert_eq!(
        fixture.run("realpath /workspace").await.stdout,
        "/workspace\n"
    );
}

#[tokio::test]
async fn upstream_canonical_logical_root_normalizes_repeated_leading_separators() {
    let fixture = Fixture::new().await;
    fixture.seed("target/read.txt", b"inside");
    for path in [
        "//target/read.txt",
        "////target///read.txt",
        "//workspace/target/read.txt",
    ] {
        let result = fixture.run(format!("realpath {}", shell_quote(path))).await;
        assert_eq!(result.exit_code, 0, "{path}: {}", result.stderr);
        assert_eq!(result.stdout, "/workspace/target/read.txt\n");
    }
}

#[cfg(unix)]
#[tokio::test]
async fn upstream_readlink_does_not_normalize_away_terminal_directory_components() {
    let fixture = Fixture::new().await;
    std::fs::create_dir(fixture.root.join("target")).unwrap();
    fixture.link("target", "linked");
    for path in ["linked/", "linked/.", "linked/.."] {
        let result = fixture.run(format!("readlink {}", shell_quote(path))).await;
        assert_ne!(result.exit_code, 0, "{path}: {}", result.stdout);
        assert!(result.stdout.is_empty());
    }
}

#[tokio::test]
async fn upstream_framing_pipeline_preserves_complete_path_without_host_binaries() {
    let fixture = Fixture::new().await;
    let mut input =
        SandboxRunOptions::shell("base64 | tr -d '\\r\\n'; printf '%s' '__PI_REALPATH_FRAME__'");
    input.stdin = Some(Bytes::from_static(b"/target/trailing \n"));
    input.timeout_ms = Some(5_000);
    let result = fixture.handle.session().run(input).await.unwrap();
    assert_eq!(result.exit_code, 0, "{}", result.stderr);
    assert_eq!(
        result.stdout,
        "L3RhcmdldC90cmFpbGluZyAK__PI_REALPATH_FRAME__"
    );
    let command = fixture.run("printf '%s' \"$PATH\"").await;
    assert_eq!(command.stdout, "");
}

#[cfg(unix)]
#[tokio::test]
async fn upstream_exact_marker_probe_preserves_trailing_newline_path() {
    let fixture = Fixture::new().await;
    fixture.seed("trailing\n", b"inside");
    fixture.link("trailing\n", "alias");
    let result = fixture
        .run(r#"target=alias; set -o pipefail; realpath_marker='__PI_REALPATH_FRAME__'; realpath_framed=$(realpath "$target" 2>/dev/null; realpath_status=$?; printf '%s' "$realpath_marker"; exit "$realpath_status"); realpath_status=$?; if [ "$realpath_status" -ne 0 ]; then echo '__PI_REALPATH_FAILED__'; exit 3; fi; resolved=${realpath_framed%$realpath_marker}; resolved=${resolved%$'\n'}; if ! printf '%s' "$resolved" | base64 | tr -d '\r\n'; then exit 4; fi; printf '%s' "$realpath_marker""#)
        .await;
    assert_eq!(result.exit_code, 0, "{}", result.stderr);
    assert_eq!(
        result.stdout,
        "L3dvcmtzcGFjZS90cmFpbGluZwo=__PI_REALPATH_FRAME__"
    );
}

#[tokio::test]
async fn upstream_base64_preserves_binary_input_and_gnu_line_wrapping() {
    let fixture = Fixture::new().await;
    for (bytes, expected) in [
        (Vec::new(), String::new()),
        (vec![0, 255, 10], "AP8K\n".into()),
        (vec![0; 57], format!("{}\n", "A".repeat(76))),
        (vec![0; 58], format!("{}\nAA==\n", "A".repeat(76))),
    ] {
        let mut options = SandboxRunOptions::shell("base64");
        options.stdin = Some(Bytes::from(bytes));
        options.timeout_ms = Some(5_000);
        let result = fixture.handle.session().run(options).await.unwrap();
        assert_eq!(result.exit_code, 0, "{}", result.stderr);
        assert_eq!(result.stdout, expected);
    }
}

#[tokio::test]
async fn upstream_authored_realpath_function_is_not_overwritten_after_session_start() {
    let fixture = Fixture::new().await;
    let result = fixture
        .run("realpath() { printf 'custom\\n'; }; realpath /anything")
        .await;
    assert_eq!(result.exit_code, 0, "{}", result.stderr);
    assert_eq!(result.stdout, "custom\n");
}

#[tokio::test]
async fn upstream_existing_path_probe_uses_the_jail_for_logical_absolute_paths() {
    let fixture = Fixture::new().await;
    fixture.seed("target/read.txt", b"inside");
    for command in [
        "test -e /target/read.txt",
        "[ -f /target/read.txt ]",
        "[ -d /target ]",
        "[ ! -e /etc/passwd ]",
        "[ ! -e ../../outside ]",
    ] {
        let result = fixture.run(command).await;
        assert_eq!(result.exit_code, 0, "{command}: {}", result.stderr);
    }
    let source_probe = fixture.run(r#"target='/target/read.txt'; set -o pipefail; realpath_marker='__PI_REALPATH_FRAME__'; realpath_framed=$(realpath "$target" 2>/dev/null; realpath_status=$?; printf '%s' "$realpath_marker"; exit "$realpath_status"); realpath_status=$?; if [ "$realpath_status" -ne 0 ]; then echo '__PI_REALPATH_FAILED__'; exit 3; fi; resolved=${realpath_framed%$realpath_marker}; resolved=${resolved%$'\n'}; if [ ! -e "$resolved" ]; then echo '__PI_REALPATH_NOT_FOUND__'; exit 2; fi; if ! printf '%s' "$resolved" | base64 | tr -d '\r\n'; then exit 4; fi; printf '%s' "$realpath_marker""#).await;
    assert_eq!(source_probe.exit_code, 0, "{}", source_probe.stderr);
    assert_eq!(
        source_probe.stdout,
        "L3dvcmtzcGFjZS90YXJnZXQvcmVhZC50eHQ=__PI_REALPATH_FRAME__"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn upstream_jail_file_predicates_preserve_native_unix_test_semantics() {
    use std::os::unix::fs::PermissionsExt;

    let fixture = Fixture::new().await;
    fixture.seed("regular", b"inside");
    fixture.seed("empty", b"");
    std::fs::create_dir(fixture.root.join("directory")).unwrap();
    fixture.link("regular", "link");
    fixture.link("missing", "dangling");
    std::fs::set_permissions(
        fixture.root.join("regular"),
        std::fs::Permissions::from_mode(0o750),
    )
    .unwrap();
    for operand in [
        "regular",
        "empty",
        "directory",
        "link",
        "dangling",
        "missing",
    ] {
        for flag in [
            "-e", "-f", "-d", "-L", "-b", "-c", "-p", "-S", "-s", "-r", "-w", "-x", "-O", "-G",
            "-u", "-g", "-k",
        ] {
            let host_reference = std::process::Command::new("/bin/test")
                .env_clear()
                .arg(flag)
                .arg(fixture.root.join(operand))
                .status()
                .unwrap()
                .success();
            // Seatbelt denies executing workspace files. Darwin access(X_OK)
            // includes that MAC policy (and returns EPERM), while this /bin/test
            // reference runs outside the worker. Directory search permission and
            // every other DAC/ACL predicate still use the native reference.
            #[cfg(target_os = "macos")]
            let reference = if flag == "-x"
                && std::fs::metadata(fixture.root.join(operand))
                    .is_ok_and(|metadata| metadata.is_file())
            {
                false
            } else {
                host_reference
            };
            #[cfg(not(target_os = "macos"))]
            let reference = host_reference;
            for spelling in [
                format!("test {flag} /{operand}"),
                format!("[ {flag} {operand} ]"),
            ] {
                let result = fixture.run(&spelling).await;
                assert!(result.stderr.is_empty(), "{spelling}: {}", result.stderr);
                assert_eq!(result.exit_code == 0, reference, "{spelling}");
            }
        }
    }
    assert_eq!(
        std::fs::metadata(fixture.root.join("regular"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o750,
        "confinement must preserve the file's native permission metadata"
    );
    for command in [
        "test literal = literal",
        "[ '-e' = '-e' ]",
        "[ 2 -gt 1 ]",
        "test ! ''",
        "test -n value -a 1 -eq 1",
        "test '(' '' -o value ')'",
        "test -e /regular -a 2 -gt 1",
        "test -L dangling -a ! -e dangling",
        "test /regular -ef /link",
    ] {
        let result = fixture.run(command).await;
        assert_eq!(result.exit_code, 0, "{command}: {}", result.stderr);
    }
}

#[cfg(unix)]
#[tokio::test]
async fn upstream_file_predicates_do_not_follow_physical_absolute_escape_targets() {
    let fixture = Fixture::new().await;
    let outside = tempfile::tempdir().unwrap();
    let secret = outside.path().join("secret");
    std::fs::write(&secret, b"outside unchanged").unwrap();
    fixture.link(&secret, "escape");
    for flag in ["-e", "-f", "-d", "-r", "-w", "-x", "-O", "-G", "-s"] {
        let result = fixture.run(format!("test {flag} escape")).await;
        assert_eq!(result.exit_code, 1, "{flag}: {}", result.stderr);
    }
    assert_eq!(fixture.run("test -L escape").await.exit_code, 0);
    assert_eq!(std::fs::read(secret).unwrap(), b"outside unchanged");
}

#[cfg(unix)]
#[tokio::test]
async fn upstream_file_comparison_predicates_preserve_native_missing_file_rules() {
    let fixture = Fixture::new().await;
    fixture.seed("old", b"old");
    fixture.seed("new", b"new");
    filetime::set_file_mtime(
        fixture.root.join("old"),
        filetime::FileTime::from_unix_time(1_000, 0),
    )
    .unwrap();
    filetime::set_file_mtime(
        fixture.root.join("new"),
        filetime::FileTime::from_unix_time(2_000, 0),
    )
    .unwrap();
    fixture.link("new", "alias");
    for (left, right) in [
        ("old", "new"),
        ("new", "old"),
        ("new", "alias"),
        ("new", "missing"),
        ("missing", "new"),
        ("missing", "missing"),
    ] {
        for flag in ["-nt", "-ot", "-ef"] {
            // Bash matches brush's missing-file comparison contract; Darwin /bin/test differs.
            let expected = std::process::Command::new("/bin/bash")
                .env_clear()
                .args(["-c", "test \"$1\" \"$2\" \"$3\"", "comparison-reference"])
                .arg(fixture.root.join(left))
                .arg(flag)
                .arg(fixture.root.join(right))
                .status()
                .unwrap()
                .success();
            let result = fixture.run(format!("test /{left} {flag} /{right}")).await;
            assert_eq!(
                result.exit_code == 0,
                expected,
                "{left} {flag} {right}: {}",
                result.stderr
            );
        }
    }
    assert_eq!(fixture.run("[ unmatched").await.exit_code, 2);
    assert_eq!(fixture.run("test").await.exit_code, 1);
    assert_eq!(fixture.run("test ''").await.exit_code, 1);
    assert_eq!(fixture.run("test -z ''").await.exit_code, 0);
    assert_eq!(
        fixture.run("value=present; test -v value").await.exit_code,
        0
    );
    assert_eq!(fixture.run("test -o pipefail").await.exit_code, 1);
}

#[cfg(unix)]
#[tokio::test]
async fn upstream_modified_since_read_predicate_uses_capability_timestamps() {
    let fixture = Fixture::new().await;
    fixture.seed("file", b"timestamp control");
    for (accessed, modified, expected) in [(1_000, 2_000, 0), (2_000, 2_000, 1), (3_000, 2_000, 1)]
    {
        filetime::set_file_times(
            fixture.root.join("file"),
            filetime::FileTime::from_unix_time(accessed, 0),
            filetime::FileTime::from_unix_time(modified, 0),
        )
        .unwrap();
        assert_eq!(
            fixture.run("test -N /workspace/file").await.exit_code,
            expected
        );
    }
    assert_eq!(fixture.run("test -N /workspace/missing").await.exit_code, 1);
}

#[cfg(unix)]
#[tokio::test]
async fn upstream_access_predicate_final_link_swaps_never_grant_outside_execute() {
    use std::os::unix::fs::PermissionsExt;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    struct Swapper {
        stop: Arc<AtomicBool>,
        thread: Option<std::thread::JoinHandle<()>>,
    }
    impl Drop for Swapper {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::Release);
            self.thread.take().unwrap().join().unwrap();
        }
    }
    let fixture = Fixture::new().await;
    fixture.seed("safe", b"never executable");
    std::fs::set_permissions(
        fixture.root.join("safe"),
        std::fs::Permissions::from_mode(0o000),
    )
    .unwrap();
    std::fs::hard_link(fixture.root.join("safe"), fixture.root.join("slot")).unwrap();
    let outside = tempfile::tempdir().unwrap();
    let secret = outside.path().join("executable");
    std::fs::write(&secret, b"outside unchanged").unwrap();
    std::fs::set_permissions(&secret, std::fs::Permissions::from_mode(0o700)).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let thread_stop = stop.clone();
    let root = fixture.root.clone();
    let outside_target = secret.clone();
    let thread = std::thread::spawn(move || {
        let mut link = false;
        while !thread_stop.load(Ordering::Acquire) {
            let replacement = root.join("replacement");
            if link {
                std::os::unix::fs::symlink(&outside_target, &replacement).unwrap();
            } else {
                std::fs::hard_link(root.join("safe"), &replacement).unwrap();
            }
            std::fs::rename(&replacement, root.join("slot")).unwrap();
            // POSIX rename is a no-op when both paths name the same inode.
            match std::fs::remove_file(&replacement) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => panic!("remove owned replacement: {error}"),
            }
            link = !link;
            std::thread::sleep(std::time::Duration::from_micros(100));
        }
    });
    let swapper = Swapper {
        stop,
        thread: Some(thread),
    };
    for _ in 0..128 {
        let result = fixture.run("test -x slot").await;
        assert_eq!(
            result.exit_code, 1,
            "outside executable permission must not leak: {}",
            result.stderr
        );
    }
    drop(swapper);
    assert_eq!(std::fs::read(secret).unwrap(), b"outside unchanged");
}
