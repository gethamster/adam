//! Port of eve's `test/scenarios/sandbox-workspace-folders.scenario.test.ts` ("sandbox workspace
//! folder convention"): `agent/sandbox/workspace/**` flows from disk through discovery and
//! materialization into a live sandbox.
//!
//! eve's hermetic just-bash backend is adam's pure-Rust `shell` backend (see
//! `adam-sandbox-shell/tests/just_bash_scenario.rs`). The fixture is eve's `SANDBOX_WORKSPACES_DESCRIPTOR`, written to
//! a temporary app root and discovered under eve's module grammar (its `sandbox.ts`).

use std::path::Path;

use adam_definitions::sandbox::{
    SandboxBackend, SandboxBackendCreateInput, SandboxBackendPrewarmInput,
    SandboxBackendRuntimeContext, SandboxReadTextFileOptions, SandboxRunOptions, SandboxSeedFile,
};
use adam_discover::DiscoverContext;
use adam_discover::discover_agent::{DiscoverRole, discover_agent_with};
use adam_discover::module_grammar::ModuleGrammar;
use adam_discover::project::resolve_discovery_project;
use adam_discover::project_source::DiskProjectSource;
use adam_runtime::workspace::materialize_workspace_directory;
use adam_sandbox_shell::ShellBackend;
use bytes::Bytes;

const NOTES: &str =
    "# repo-shell notes\n\nAuthored workspace mounted into the repo-shell sandbox.\n";

/// eve's `SANDBOX_WORKSPACES_DESCRIPTOR`.
fn fixture_app() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let files = [
        ("package.json", r#"{ "name": "sandbox-workspaces" }"#),
        (
            "agent/sandbox/sandbox.ts",
            "import { defineSandbox } from \"eve/sandbox\";\n\nexport default defineSandbox({});\n",
        ),
        ("agent/sandbox/workspace/notes.md", NOTES),
        (
            "agent/instructions.md",
            "You are a fixture used to exercise per-sandbox workspace folders.\n",
        ),
    ];
    for (path, content) in files {
        let path = root.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
    }
    dir
}

/// Discovers the fixture and returns its sandbox workspace folders' source paths.
fn discovered_workspace_paths(app_root: &Path) -> Vec<String> {
    let grammar = ModuleGrammar::eve();
    let cx = DiscoverContext::new(&DiskProjectSource, &grammar);
    let project = resolve_discovery_project(cx, app_root.to_str().unwrap()).unwrap();
    let discovered = discover_agent_with(
        cx,
        &project.agent_root,
        &project.app_root,
        DiscoverRole::Agent,
    )
    .unwrap();
    assert!(
        discovered.diagnostics.is_empty(),
        "{:?}",
        discovered.diagnostics
    );
    discovered
        .manifest
        .sandbox_workspaces
        .iter()
        .map(|workspace| workspace.source_path.clone())
        .collect()
}

fn runtime_context(app_root: &Path) -> SandboxBackendRuntimeContext {
    SandboxBackendRuntimeContext {
        app_root: app_root.to_str().unwrap().to_string(),
    }
}

fn prewarm(
    app_root: &Path,
    template_key: &str,
    seed_files: Vec<SandboxSeedFile>,
) -> SandboxBackendPrewarmInput {
    SandboxBackendPrewarmInput {
        template_key: template_key.into(),
        bootstrap: None,
        log: None,
        runtime_context: runtime_context(app_root),
        seed_files,
    }
}

fn create(app_root: &Path, session_key: &str, template_key: &str) -> SandboxBackendCreateInput {
    SandboxBackendCreateInput {
        template_key: Some(template_key.into()),
        session_key: session_key.into(),
        existing_metadata: None,
        tags: None,
        runtime_context: runtime_context(app_root),
    }
}

fn read_options(path: &str) -> SandboxReadTextFileOptions {
    SandboxReadTextFileOptions {
        path: path.into(),
        ..Default::default()
    }
}

#[tokio::test]
async fn flows_authored_workspace_files_from_disk_through_discovery_into_a_live_sandbox() {
    let fixture = fixture_app();
    let files: Vec<SandboxSeedFile> = discovered_workspace_paths(fixture.path())
        .iter()
        .flat_map(|path| materialize_workspace_directory(Path::new(path)).unwrap())
        .map(|file| SandboxSeedFile {
            path: file.path,
            content: Bytes::from(file.content),
        })
        .collect();

    let app_root = tempfile::tempdir().unwrap();
    ShellBackend
        .prewarm(prewarm(
            app_root.path(),
            "template-default-workspace",
            files,
        ))
        .await
        .unwrap();
    let handle = ShellBackend
        .create(create(
            app_root.path(),
            "session-default-workspace",
            "template-default-workspace",
        ))
        .await
        .unwrap();
    let session = handle.session();

    let notes = session
        .read_text_file(read_options("/workspace/notes.md"))
        .await
        .unwrap();
    assert!(notes.is_some());
    assert_eq!(
        session.resolve_path("/workspace/notes.md"),
        "/workspace/notes.md"
    );
    assert_eq!(session.resolve_path("notes.md"), "/workspace/notes.md");

    // Missing files resolve to `None` instead of failing.
    let missing = session
        .read_text_file(read_options("/workspace/does-not-exist.txt"))
        .await
        .unwrap();
    assert_eq!(missing, None);

    // A write layers a new file on top of the seeded workspace without a shell command.
    session
        .write_text_file("/workspace/authored.txt", "round-trip".into())
        .await
        .unwrap();
    assert_eq!(
        session
            .read_text_file(read_options("/workspace/authored.txt"))
            .await
            .unwrap()
            .as_deref(),
        Some("round-trip")
    );

    handle.shutdown().await.unwrap();
}

#[tokio::test]
async fn opens_an_empty_prewarmed_template_when_the_sandbox_has_no_authored_workspace_files() {
    let app_root = tempfile::tempdir().unwrap();
    ShellBackend
        .prewarm(prewarm(app_root.path(), "template-empty-workspace", vec![]))
        .await
        .unwrap();
    let handle = ShellBackend
        .create(create(
            app_root.path(),
            "session-empty-workspace",
            "template-empty-workspace",
        ))
        .await
        .unwrap();

    // An empty prewarmed template snapshots a clean `/workspace` and nothing else.
    let result = handle
        .session()
        .run(SandboxRunOptions::shell(
            "ls /workspace 2>/dev/null | wc -l",
        ))
        .await
        .unwrap();
    assert_eq!(result.exit_code, 0);
    assert_eq!(result.stdout.trim(), "0");

    handle.shutdown().await.unwrap();
}

#[test]
fn materializes_a_fixture_default_workspace_folder_into_a_deterministic_file_list() {
    let fixture = fixture_app();
    let paths = discovered_workspace_paths(fixture.path());
    let default_workspace = paths
        .first()
        .expect("the fixture exposes a default sandbox workspace");

    let files = materialize_workspace_directory(Path::new(default_workspace)).unwrap();

    let mut logical: Vec<&str> = files.iter().map(|file| file.path.as_str()).collect();
    logical.sort();
    assert_eq!(logical, vec!["/workspace/notes.md"]);
    let on_disk = std::fs::read(Path::new(default_workspace).join("notes.md")).unwrap();
    assert_eq!(files[0].content, on_disk);
}
