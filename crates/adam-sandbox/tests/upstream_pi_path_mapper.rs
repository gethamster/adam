#![cfg(unix)]
use adam_definitions::sandbox_filesystem::SandboxPathPolicy;
use adam_sandbox::pi_paths::PiPathMapper;
use cap_std::fs::Dir;
use std::{path::PathBuf, sync::Arc};

struct Fixture {
    _temp: tempfile::TempDir,
    host: PathBuf,
    outside: PathBuf,
    mapper: Arc<PiPathMapper>,
}
impl Fixture {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let host = temp.path().join("mirror");
        let outside = temp.path().join("outside");
        std::fs::create_dir_all(host.join("sub")).unwrap();
        std::fs::create_dir(&outside).unwrap();
        std::fs::write(host.join("sub/file"), b"mirror only").unwrap();
        std::fs::write(outside.join("secret"), b"outside").unwrap();
        let dir = Dir::open_ambient_dir(&host, cap_std::ambient_authority()).unwrap();
        let mapper = Arc::new(
            PiPathMapper::new(
                host.clone(),
                dir,
                SandboxPathPolicy {
                    workspace: "/workspace/project".into(),
                    readable_roots: vec!["/skills".into()],
                },
            )
            .unwrap(),
        );
        Self {
            _temp: temp,
            host,
            outside,
            mapper,
        }
    }
    fn link(&self, target: impl AsRef<std::path::Path>, name: &str) {
        std::os::unix::fs::symlink(target, self.host.join(name)).unwrap();
    }
}

#[test]
fn translates_host_relative_host_absolute_and_existing_sandbox_paths_losslessly() {
    let f = Fixture::new();
    assert_eq!(f.mapper.host_work_dir(), f.host);
    assert_eq!(f.mapper.sandbox_work_dir(), "/workspace/project");
    for input in [
        "sub/file".into(),
        f.host.join("sub/file").to_str().unwrap().to_string(),
        "/workspace/project/sub/file".into(),
    ] {
        assert_eq!(
            f.mapper.to_sandbox_path(&input).unwrap(),
            "/workspace/project/sub/file"
        );
    }
    assert_eq!(
        f.mapper
            .to_sandbox_path("new space /internal\ntrailing\n")
            .unwrap(),
        "/workspace/project/new space /internal\ntrailing\n"
    );
    assert_eq!(
        f.mapper.to_relative_path("/workspace/project").unwrap(),
        "."
    );
    assert_eq!(
        f.mapper.to_relative_path("/skills/tool").unwrap(),
        "../../skills/tool"
    );
}

#[test]
fn validates_host_chains_and_missing_suffixes_without_authorizing_outside_links() {
    let f = Fixture::new();
    f.link("sub", "first");
    f.link("first", "chain");
    f.link("../outside", "escape");
    assert_eq!(
        f.mapper.to_sandbox_path("chain/missing/nested").unwrap(),
        "/workspace/project/chain/missing/nested"
    );
    assert_eq!(
        f.mapper.to_sandbox_path("chain/../sub/file").unwrap(),
        "/workspace/project/sub/file"
    );
    for input in [
        "escape/secret".into(),
        f.host.join("escape/secret").to_str().unwrap().to_string(),
        "../outside/secret".into(),
        f.outside.join("secret").to_str().unwrap().into(),
    ] {
        assert!(
            f.mapper.to_sandbox_path(&input).is_err(),
            "outside host mapping {input:?}"
        );
    }
}

#[test]
fn direct_read_only_sandbox_roots_do_not_widen_workspace_writes_or_prefix_matches() {
    let f = Fixture::new();
    for host in [PathBuf::from("relative"), PathBuf::from("/invalid\0label")] {
        assert!(
            PiPathMapper::new(
                host,
                Dir::open_ambient_dir(&f.host, cap_std::ambient_authority()).unwrap(),
                f.mapper.policy().clone()
            )
            .is_err()
        );
    }
    let invalid = SandboxPathPolicy {
        workspace: "relative".into(),
        readable_roots: vec![],
    };
    assert!(
        PiPathMapper::new(
            f.host.clone(),
            Dir::open_ambient_dir(&f.host, cap_std::ambient_authority()).unwrap(),
            invalid
        )
        .is_err()
    );

    assert_eq!(
        f.mapper.to_readable_sandbox_path("/skills/tool").unwrap(),
        "/skills/tool"
    );
    assert!(f.mapper.to_sandbox_path("/skills/tool").is_err());
    assert_eq!(
        f.mapper
            .assert_sandbox_path("/workspace/project/a/../b")
            .unwrap(),
        "/workspace/project/b"
    );
    assert!(
        f.mapper
            .assert_sandbox_path("/workspace/projectevil/file")
            .is_err()
    );
    assert!(
        f.mapper
            .assert_readable_sandbox_path("/skillsevil/file")
            .is_err()
    );
    assert!(f.mapper.to_sandbox_path("bad\0name").is_err());
}

#[test]
fn retained_mirror_capability_survives_root_rename_without_using_a_replacement() {
    let f = Fixture::new();
    f.link("../outside", "escape");
    let moved = f.host.with_file_name("moved");
    std::fs::rename(&f.host, &moved).unwrap();
    std::fs::create_dir(&f.host).unwrap();
    std::fs::write(f.host.join("escape"), b"replacement decoy").unwrap();
    assert_eq!(
        f.mapper.to_sandbox_path("sub/file").unwrap(),
        "/workspace/project/sub/file"
    );
    assert!(f.mapper.to_sandbox_path("escape/secret").is_err());
    assert_eq!(std::fs::read(f.outside.join("secret")).unwrap(), b"outside");
}

#[test]
fn sandbox_absolute_paths_take_precedence_when_host_and_sandbox_spellings_overlap() {
    let f = Fixture::new();
    f.link("../outside", "escape");
    let mapper = PiPathMapper::new(
        f.host.clone(),
        Dir::open_ambient_dir(&f.host, cap_std::ambient_authority()).unwrap(),
        SandboxPathPolicy {
            workspace: f.host.to_str().unwrap().into(),
            readable_roots: vec![],
        },
    )
    .unwrap();
    // Exact source precedence: an already-sandbox absolute path is not a host mirror lookup.
    // The operation consumer must still canonicalize and enforce its sandbox policy before I/O.
    assert_eq!(
        mapper
            .to_sandbox_path(f.host.join("escape/secret").to_str().unwrap())
            .unwrap(),
        f.host.join("escape/secret").to_str().unwrap()
    );
}

#[test]
fn absolute_host_symlink_targets_inside_the_bound_mirror_are_usable_and_outside_are_denied() {
    let f = Fixture::new();
    f.link(f.host.join("sub"), "absolute-inside");
    f.link(&f.outside, "absolute-outside");
    assert_eq!(
        f.mapper.to_sandbox_path("absolute-inside/file").unwrap(),
        "/workspace/project/absolute-inside/file"
    );
    assert!(f.mapper.to_sandbox_path("absolute-outside/secret").is_err());
    let moved = f.host.with_file_name("moved-absolute");
    std::fs::rename(&f.host, &moved).unwrap();
    std::fs::create_dir(&f.host).unwrap();
    // Absolute labels under hostWorkDir remain bound to the retained mirror namespace.
    assert_eq!(
        f.mapper.to_sandbox_path("absolute-inside/file").unwrap(),
        "/workspace/project/absolute-inside/file"
    );
    assert!(f.mapper.to_sandbox_path("absolute-outside/secret").is_err());
}

#[test]
fn host_link_resolution_preserves_symlink_then_parent_order() {
    let f = Fixture::new();
    std::fs::create_dir(f.host.join("sub/deep")).unwrap();
    std::fs::create_dir(f.host.join("outside")).unwrap();
    std::fs::write(f.host.join("outside/secret"), b"approved inside").unwrap();
    f.link("sub/deep", "goto");
    f.link("goto/../../outside/secret", "inside-parent");
    f.link("goto/../../../outside/secret", "outside-parent");
    assert_eq!(
        f.mapper.to_sandbox_path("inside-parent").unwrap(),
        "/workspace/project/inside-parent"
    );
    assert!(f.mapper.to_sandbox_path("outside-parent").is_err());
}

#[test]
fn host_symlink_loops_and_invalid_utf8_targets_fail_closed_with_meaningful_controls() {
    use std::os::unix::ffi::OsStringExt as _;
    let f = Fixture::new();
    assert_eq!(
        f.mapper.to_sandbox_path("sub/file").unwrap(),
        "/workspace/project/sub/file"
    );
    f.link("loop", "loop");
    assert!(f.mapper.to_sandbox_path("loop").is_err());
    f.link(
        std::ffi::OsString::from_vec(b"bad-\xff".to_vec()),
        "invalid-target",
    );
    let error = f
        .mapper
        .to_sandbox_path("invalid-target")
        .unwrap_err()
        .to_string();
    assert!(error.contains("UTF-8"), "{error}");
    for index in (0..40).rev() {
        f.link(
            if index == 39 {
                "sub".to_string()
            } else {
                format!("chain-{}", index + 1)
            },
            &format!("chain-{index}"),
        );
    }
    assert_eq!(
        f.mapper.to_sandbox_path("chain-0/file").unwrap(),
        "/workspace/project/chain-0/file"
    );
    f.link("chain-0", "too-many");
    assert!(f.mapper.to_sandbox_path("too-many/file").is_err());
    f.link(f.host.with_file_name("mirror-evil"), "prefix-lookalike");
    assert!(f.mapper.to_sandbox_path("prefix-lookalike/file").is_err());
}
