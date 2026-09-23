//! Every embedded registry item's Rust files compile in a project created by `adam init`.
//!
//! The test scaffolds one project against this checkout (`ADAM_LOCAL_PATH`), installs every
//! embedded item that ships files and declares no setup with `adam add` (items with a setup run
//! an interactive integration flow; `memory/file` is covered by `distribution.rs`), and runs
//! `adam build` on the result. Ignored by default because it compiles the full adam crate graph;
//! run it with `cargo test -p adam-cli --test registry_items_compile -- --ignored` (it shares this
//! workspace's target directory to reuse compiled dependencies).
//!
//! `ADAM_REGISTRY_ITEMS` (comma-separated item names) narrows the run to a sample.

use std::path::Path;
use std::process::Command;

use serde_json::Value;

const CHECKOUT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../..");
const REGISTRY_INDEX: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../adam-registry/registry/registry.json"
);

/// Items with files and no declared setup, in catalog order.
fn installable_items() -> Vec<String> {
    let index: Value =
        serde_json::from_str(&std::fs::read_to_string(REGISTRY_INDEX).expect("registry index"))
            .expect("registry index parses");
    index["items"]
        .as_array()
        .expect("items")
        .iter()
        .filter(|item| {
            item["files"]
                .as_array()
                .is_some_and(|files| !files.is_empty())
                && item["meta"]["adam"]["setup"].is_null()
        })
        .map(|item| item["name"].as_str().expect("name").to_string())
        .collect()
}

#[test]
fn every_category_has_an_installable_item() {
    let items = installable_items();
    for category in ["connection/", "tool/", "instrumentation/", "channel/"] {
        assert!(
            items.iter().any(|item| item.starts_with(category)),
            "no installable {category} item in {items:?}"
        );
    }
}

#[test]
#[ignore = "compiles the full adam crate graph"]
fn embedded_registry_items_compile_in_a_generated_project() {
    let dir = tempfile::tempdir().expect("tempdir");
    // Canonical, so the paths build.rs links match the paths discovery walks (macOS temp dirs
    // sit behind the /var -> /private/var symlink).
    let target = dir
        .path()
        .canonicalize()
        .expect("canonical tempdir")
        .join("registry-agent");
    let init = Command::new(env!("CARGO_BIN_EXE_adam"))
        .arg("init")
        .arg(&target)
        .arg("--model")
        .arg("anthropic/claude-sonnet-5")
        .arg("-y")
        .env("ADAM_LOCAL_PATH", CHECKOUT)
        .output()
        .expect("run adam init");
    assert!(
        init.status.success(),
        "{}",
        String::from_utf8_lossy(&init.stderr)
    );

    let sample = std::env::var_os("ADAM_REGISTRY_ITEMS").and_then(|value| value.into_string().ok());
    let items: Vec<String> = match &sample {
        Some(list) => list.split(',').map(str::trim).map(String::from).collect(),
        None => installable_items(),
    };
    for item in &items {
        let added = Command::new(env!("CARGO_BIN_EXE_adam"))
            .arg("--cwd")
            .arg(&target)
            .arg("add")
            .arg(item)
            .arg("--non-interactive")
            .output()
            .expect("run adam add");
        assert!(
            added.status.success(),
            "adam add {item}: {}{}",
            String::from_utf8_lossy(&added.stdout),
            String::from_utf8_lossy(&added.stderr)
        );
    }

    let target_dir = std::env::var_os("CARGO_TARGET_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| Path::new(CHECKOUT).join("target"));
    // `adam build` compiles the agent binary and then runs it to freeze the compiled manifest, so
    // every installed module is both type-checked and evaluated by discovery.
    let built = Command::new(env!("CARGO_BIN_EXE_adam"))
        .arg("--cwd")
        .arg(&target)
        .arg("build")
        .env("CARGO_TARGET_DIR", target_dir)
        .output()
        .expect("run adam build");
    assert!(
        built.status.success(),
        "adam build with {} items: {}{}",
        items.len(),
        String::from_utf8_lossy(&built.stdout),
        String::from_utf8_lossy(&built.stderr)
    );
}
