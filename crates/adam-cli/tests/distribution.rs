//! Projects created by `adam init` build outside this workspace.
//!
//! By default a scaffold depends on adam through release-tagged git dependencies (covered by
//! `adam-setup`'s scaffold tests, since fetching them needs the private repository). The
//! `ADAM_LOCAL_PATH` override swaps those for path dependencies on a checkout; these tests drive
//! the real binary with that override.

use std::path::Path;
use std::process::Command;

const CHECKOUT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../..");

fn init_with_local_path(target: &Path) {
    let output = Command::new(env!("CARGO_BIN_EXE_adam"))
        .arg("init")
        .arg(target)
        .arg("--model")
        .arg("anthropic/claude-sonnet-5")
        .arg("-y")
        .env("ADAM_LOCAL_PATH", CHECKOUT)
        .output()
        .expect("run adam init");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn adam_local_path_scaffolds_path_dependencies() {
    let dir = tempfile::tempdir().expect("tempdir");
    let target = dir.path().join("my-agent");
    init_with_local_path(&target);
    let manifest = std::fs::read_to_string(target.join("Cargo.toml")).expect("manifest");
    let checkout = std::path::absolute(CHECKOUT).expect("absolute checkout");
    assert!(
        manifest.contains(&format!(
            "adam = {{ path = {:?} }}",
            checkout.join("crates/adam").display().to_string()
        )),
        "{manifest}"
    );
    assert!(!manifest.contains("git ="), "{manifest}");
}

/// The full smoke test: `adam init` with `ADAM_LOCAL_PATH`, `adam add` from the embedded
/// registry, then `cargo build` in the generated project. Ignored by default because it compiles
/// the whole adam crate graph; run it with `cargo test -p adam-cli --test distribution --
/// --ignored` (it shares this workspace's target directory to reuse compiled dependencies).
#[test]
#[ignore = "compiles the full adam crate graph"]
fn an_initialized_project_builds_against_a_local_checkout() {
    let dir = tempfile::tempdir().expect("tempdir");
    let target = dir.path().join("smoke-agent");
    init_with_local_path(&target);

    let added = Command::new(env!("CARGO_BIN_EXE_adam"))
        .arg("--cwd")
        .arg(&target)
        .arg("add")
        .arg("memory/file")
        .output()
        .expect("run adam add");
    assert!(
        added.status.success(),
        "{}",
        String::from_utf8_lossy(&added.stderr)
    );
    assert!(target.join("agent/memory/file.rs").exists());

    let target_dir = std::env::var_os("CARGO_TARGET_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| Path::new(CHECKOUT).join("target"));
    let built = Command::new(env!("CARGO"))
        .arg("build")
        .current_dir(&target)
        .env("CARGO_TARGET_DIR", target_dir)
        .output()
        .expect("run cargo build");
    assert!(
        built.status.success(),
        "{}",
        String::from_utf8_lossy(&built.stderr)
    );
}
