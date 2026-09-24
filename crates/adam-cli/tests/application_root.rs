//! Ports of eve's `cli/application-root.test.ts` (`cli/application-root.ts`).
//!
//! eve's `application-root.ts` is a thin wrapper around `discover/project.ts`'s
//! `resolveDiscoveryProject`, injecting a fake `resolveDiscoveryProject` to drive each case. adam
//! collapses the same three functions into [`adam_cli::project::resolve_project`],
//! [`adam_cli::project::find_application_root`] and
//! [`adam_cli::project::resolve_application_root`], which call real discovery against a temp-dir
//! fixture instead of a fake dependency (adam's `resolve_discovery_project` has no injectable seam
//! to mock, and none of the other 30-odd callers need one).
//!
//! eve's first two cases ("returns the complete project resolved by discovery" and "uses the
//! application root resolved by project discovery") both drive the same fake resolution and check
//! two different projections of it; they collapse onto one nested-layout fixture here
//! (hand-checked: both assertions are ported, just against one shared setup instead of two).

use std::path::Path;

use adam_cli::project::{find_application_root, resolve_application_root, resolve_project};

const AGENT: &str = "adam::agent! {\n    model: \"anthropic/claude-sonnet-5\",\n}\n";

/// A nested-layout adam project: `Cargo.toml` at `app_root`, the agent under `app_root/agent`.
fn nested_project() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("Cargo.toml"),
        "[package]\nname = \"weather\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[package.metadata.adam]\n",
    )
    .unwrap();
    std::fs::create_dir_all(dir.path().join("agent")).unwrap();
    std::fs::write(dir.path().join("agent/agent.rs"), AGENT).unwrap();
    dir
}

/// A flat-layout adam project: the agent lives directly at `app_root` (no `agent/` subdirectory).
fn flat_project() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("Cargo.toml"),
        "[package]\nname = \"billing\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[package.metadata.adam]\n",
    )
    .unwrap();
    std::fs::write(dir.path().join("agent.rs"), AGENT).unwrap();
    dir
}

/// A directory with no project markers of its own, under a parent whose `Cargo.toml` cannot even
/// be parsed: discovery's upward search for the nearest manifest reaches the parent and fails with
/// something other than "no project here" (`DiscoverError::Manifest`, not
/// `DiscoverError::ProjectResolution`). A malformed `Cargo.toml` right at the start path would not
/// do this — `Cargo.toml`'s mere presence is itself a project marker, so discovery would stop
/// there and report plain "not found" without ever parsing it.
fn unparsable_manifest_dir() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("Cargo.toml"), "not valid toml [[[").unwrap();
    std::fs::create_dir_all(dir.path().join("subdir")).unwrap();
    dir
}

/// eve "returns the complete project resolved by discovery" + "uses the application root resolved
/// by project discovery" (hand-checked: one fixture drives both assertions).
#[test]
fn returns_the_complete_project_and_its_application_root() {
    let project = nested_project();
    let tools = project.path().join("agent/tools");
    std::fs::create_dir_all(&tools).unwrap();

    let resolved = resolve_project(&tools.display().to_string()).expect("resolved");
    assert_eq!(resolved.app_root, project.path().display().to_string());
    assert_eq!(
        resolved.agent_root,
        project.path().join("agent").display().to_string()
    );

    let root = resolve_application_root(&tools.display().to_string()).expect("resolved");
    assert_eq!(root, project.path().display().to_string());
}

/// eve "finds a named agent workspace member".
#[test]
fn finds_a_named_agent_workspace_member() {
    let workspace = tempfile::tempdir().unwrap();
    std::fs::write(
        workspace.path().join("Cargo.toml"),
        "[package]\nname = \"workspace\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[package.metadata.adam]\n",
    )
    .unwrap();
    let member = workspace.path().join("agents/billing");
    std::fs::create_dir_all(member.join("agent")).unwrap();
    std::fs::write(member.join("agent/agent.rs"), AGENT).unwrap();
    let tools = member.join("tools");
    std::fs::create_dir_all(&tools).unwrap();

    let found = find_application_root(&tools.display().to_string()).expect("resolved");
    assert_eq!(
        found.as_deref(),
        Some(member.display().to_string().as_str())
    );
}

/// eve "finds flat application roots".
#[test]
fn finds_flat_application_roots() {
    let project = flat_project();
    let found = find_application_root(&project.path().display().to_string()).expect("resolved");
    assert_eq!(
        found.as_deref(),
        Some(project.path().display().to_string().as_str())
    );
}

/// eve "returns undefined when finding from outside an application".
#[test]
fn returns_none_when_finding_from_outside_an_application() {
    let outside = tempfile::tempdir().unwrap();
    let packages = outside.path().join("workspace/packages");
    std::fs::create_dir_all(&packages).unwrap();

    let found = find_application_root(&packages.display().to_string()).expect("resolved");
    assert_eq!(found, None);
}

/// eve "preserves cwd when resolving from outside an application".
#[test]
fn preserves_cwd_when_resolving_from_outside_an_application() {
    let outside = tempfile::tempdir().unwrap();
    let packages = outside.path().join("workspace/packages");
    std::fs::create_dir_all(&packages).unwrap();

    let root = resolve_application_root(&packages.display().to_string()).expect("resolved");
    assert_eq!(root, Path::new(&packages).display().to_string());
}

/// eve "does not hide unexpected discovery failures": an error other than "no project here"
/// (discovery cannot even parse the manifest) propagates instead of collapsing to `None`.
#[test]
fn does_not_hide_unexpected_discovery_failures() {
    let dir = unparsable_manifest_dir();
    let subdir = dir.path().join("subdir");
    let error = find_application_root(&subdir.display().to_string())
        .expect_err("unexpected discovery failure");
    assert!(!error.to_string().is_empty(), "{error}");
    // A real "no project here" case is reported as `Ok(None)`, never an error, so this failure
    // cannot itself be `DiscoverError::ProjectResolution` — the only way this test can fail
    // silently is if the manifest actually parsed, which it should not have.
    let resolve_error =
        resolve_application_root(&subdir.display().to_string()).expect_err("propagates");
    assert!(!resolve_error.to_string().is_empty(), "{resolve_error}");
}
