//! Ports eve's `cli/commands/extension-build.integration.test.ts` (`runExtensionBuildCommand`):
//! drives the real `adam` binary's `extension build` subcommand instead of `adam-extension`'s
//! own unit tests (`crates/adam-extension/src/build_extension.rs`), which cover the same
//! rejection/success behavior at the library level but never exercise `extension_cmd::build`'s
//! CLI wiring the way eve's test drives its command function directly.
//!
//! "rejects a package that is not an extension and points at eve extension build" ->
//! [`rejects_a_package_that_is_not_an_extension`] (adam's own wording: "is not an adam
//! extension", not eve's "is not an eve extension" — expected divergence, adam's own name).
//! "builds a valid extension package" -> [`builds_a_valid_extension_package`].
#![allow(clippy::disallowed_methods)]

use std::path::Path;
use std::process::{Command, Output};

fn run_adam(cwd: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_adam"))
        .current_dir(cwd)
        .args(args)
        .env("NO_COLOR", "1")
        .stdin(std::process::Stdio::null())
        .output()
        .expect("run adam")
}

fn write(path: &Path, contents: &str) {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    std::fs::write(path, contents).unwrap();
}

#[test]
fn rejects_a_package_that_is_not_an_extension() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path();
    write(
        &root.join("Cargo.toml"),
        "[package]\nname = \"my-agent\"\nversion = \"0.1.0\"\nedition = \"2024\"\n",
    );

    let output = run_adam(root, &["extension", "build"]);

    assert!(!output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("is not an adam extension"),
        "stdout: {stdout}\nstderr: {stderr}"
    );
    assert_eq!(stdout, "");
}

#[test]
fn builds_a_valid_extension_package() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path();
    write(
        &root.join("Cargo.toml"),
        "[package]\nname = \"acme-crm\"\nversion = \"0.1.0\"\nedition = \"2024\"\nlinks = \"acme_crm\"\n\n[package.metadata.adam.extension]\nsource = \"extension\"\ndist = \"dist/extension\"\n",
    );
    write(
        &root.join("extension/extension.rs"),
        "adam::extension!();\n",
    );

    let output = run_adam(root, &["extension", "build"]);

    assert!(
        output.status.success(),
        "stdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("built extension"), "{stdout}");
    assert!(stdout.contains("acme-crm"), "{stdout}");
    assert!(
        stdout.contains(&root.join("dist").display().to_string()),
        "{stdout}"
    );
}
