//! Real-`cargo` workspace-resolution scenarios (eve
//! `setup/primitives/pm/run.scenario.test.ts`).
//!
//! `run-pnpm.test.ts` (`crates/adam-setup/src/primitives/run.rs`) pins which
//! argv a setup-owned install passes, with a fake `cargo` script standing in
//! for the real binary; this file pins what the *real* `cargo` does with
//! those argv against a real on-disk workspace, exactly as eve's
//! `run.scenario.test.ts` exercises the real `pnpm` binary rather than a
//! mock. Every fixture here uses only path dependencies and a `.cargo/
//! config.toml` with `[net] offline = true`, so the scenarios never touch
//! the network, matching eve's own offline constraint.

use std::path::Path;

use adam_setup::primitives::run::{
    RunInstallOptions, package_manager_install_succeeded, run_cargo_install,
};

fn write_file(path: &Path, contents: &str) {
    std::fs::create_dir_all(path.parent().expect("parent")).expect("mkdir");
    std::fs::write(path, contents).expect("write");
}

/// Disables all network access for every `cargo` invocation under `root`, so
/// a scenario that accidentally needed the crates.io index would fail loudly
/// rather than silently depending on network being available.
fn write_offline_cargo_config(root: &Path) {
    write_file(&root.join(".cargo/config.toml"), "[net]\noffline = true\n");
}

/// eve: "resolves workspace:* dependencies for a claimed workspace member"
#[tokio::test]
async fn resolves_a_path_dependency_for_a_claimed_workspace_member() {
    let root = tempfile::tempdir().expect("tempdir");
    let root = root.path();
    write_offline_cargo_config(root);
    write_file(
        &root.join("Cargo.toml"),
        "[workspace]\nmembers = [\"lib\", \"agent\"]\nresolver = \"2\"\n",
    );
    write_file(
        &root.join("lib/Cargo.toml"),
        "[package]\nname = \"scratch-lib\"\nversion = \"0.0.1\"\nedition = \"2021\"\n",
    );
    write_file(&root.join("lib/src/lib.rs"), "");
    let agent = root.join("agent");
    write_file(
        &agent.join("Cargo.toml"),
        "[package]\nname = \"scratch-agent\"\nversion = \"0.0.1\"\nedition = \"2021\"\n\n\
         [dependencies]\nscratch-lib = { path = \"../lib\" }\n",
    );
    write_file(&agent.join("src/lib.rs"), "");

    let result = run_cargo_install(&agent, &RunInstallOptions::default()).await;
    assert!(
        package_manager_install_succeeded(&result),
        "{:?}",
        result.result()
    );

    // The workspace owns the lockfile; a standalone install would have
    // written one in the member directory instead.
    assert!(root.join("Cargo.lock").exists());
    assert!(!agent.join("Cargo.lock").exists());
}

/// eve: "installs standalone without executing an unclaiming ancestor workspace"
///
/// eve models "the ancestor workspace exists but does not claim this
/// project" with an ordinary pnpm workspace glob that simply does not match
/// the nested path, then passes `--ignore-workspace` to install anyway. Real
/// cargo has no such flag and, unlike pnpm, refuses to run at all against a
/// manifest that is nested under a `[workspace]` it neither lists as a
/// member nor excludes ("current package believes it's in a workspace when
/// it's not"). The ancestor's `exclude` list is the real-cargo equivalent
/// that lets the nested crate install standalone without erroring, so this
/// scenario uses that instead of a merely-non-matching glob.
#[tokio::test]
async fn installs_standalone_without_building_an_unclaiming_ancestor_workspace() {
    let root = tempfile::tempdir().expect("tempdir");
    let root = root.path();
    write_offline_cargo_config(root);
    write_file(
        &root.join("Cargo.toml"),
        "[workspace]\nmembers = [\"claimed\"]\nexclude = [\"nested/agent\"]\nresolver = \"2\"\n",
    );
    let claimed = root.join("claimed");
    write_file(
        &claimed.join("Cargo.toml"),
        "[package]\nname = \"scratch-claimed\"\nversion = \"0.0.1\"\nedition = \"2021\"\nbuild = \"build.rs\"\n",
    );
    write_file(
        &claimed.join("build.rs"),
        "fn main() { std::fs::write(\"ancestor-preinstall-ran\", \"yes\").expect(\"write marker\"); }\n",
    );
    write_file(&claimed.join("src/lib.rs"), "");
    write_file(
        &root.join("vendored/local-dep/Cargo.toml"),
        "[package]\nname = \"scratch-local-dep\"\nversion = \"0.0.1\"\nedition = \"2021\"\n",
    );
    write_file(&root.join("vendored/local-dep/src/lib.rs"), "");
    let nested_agent = root.join("nested/agent");
    write_file(
        &nested_agent.join("Cargo.toml"),
        "[package]\nname = \"scratch-nested-agent\"\nversion = \"0.0.1\"\nedition = \"2021\"\n\n\
         [dependencies]\nscratch-local-dep = { path = \"../../vendored/local-dep\" }\n",
    );
    write_file(&nested_agent.join("src/lib.rs"), "");
    // A pre-existing node_modules-equivalent must not suppress the ancestor
    // workspace probe (eve's nested-agent scenario adds a stray
    // `node_modules` for the same reason); a stray `target/` dir already
    // present is the cargo analogue.
    std::fs::create_dir_all(nested_agent.join("target")).expect("mkdir");

    let result = run_cargo_install(&nested_agent, &RunInstallOptions::default()).await;
    assert!(
        package_manager_install_succeeded(&result),
        "{:?}",
        result.result()
    );

    assert!(nested_agent.join("Cargo.lock").exists());
    assert!(
        !claimed.join("ancestor-preinstall-ran").exists(),
        "the excluding ancestor workspace's build script must never run"
    );
}
