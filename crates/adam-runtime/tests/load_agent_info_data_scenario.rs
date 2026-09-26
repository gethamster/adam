//! Port of eve's `test/scenarios/load-agent-info-data.scenario.test.ts` ("loadAgentInfoData").
//!
//! eve's `resolveAgentInfoCompiledArtifactsSource`/`loadAgentInfoManifestData`
//! (`internal/nitro/routes/agent-info/load-agent-info-data.ts`) prefer bundled compiled artifacts,
//! installed through `installBundledCompiledArtifacts`, over the app-root disk path; eve's one case
//! proves this by deleting the on-disk compile directory and confirming the agent-info data still
//! resolves.
//!
//! adam has the same source split as [`RuntimeCompiledArtifactsSource::Bundled`] vs `Disk`:
//! [`load_compiled_manifest`] and [`load_compiled_module_map`] read a `Bundled` source exclusively
//! from [`RuntimeSession::compiled_artifacts`] and never touch disk (`adam-runtime/src/loaders.rs`).
//! This ports the guarantee directly: compile a fixture agent to a temp app root, install its
//! compiled manifest and module map as bundled on a fresh session
//! (`install_bundled_compiled_artifacts`, matching eve's `installBundledCompiledArtifacts`), delete
//! the on-disk `.adam/compile` directory, then load through `Bundled` and confirm the data still
//! matches. Since `Bundled` never reads disk by construction, this locks in a guarantee adam
//! already has architecturally rather than fixing a gap.
//!
//! "prefers bundled compiled artifacts over the app-root disk path" ->
//! `prefers_bundled_compiled_artifacts_over_the_app_root_disk_path`

mod common;

use std::sync::Arc;

use adam_definitions::Export;
use adam_definitions::agent::AgentDefinition;
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::loaders::{
    load_compiled_manifest, load_compiled_module_map, resolve_runtime_compiler_artifact_paths,
};
use adam_runtime::runtime_session::{
    BundledCompiledArtifacts, RuntimeSession, get_active_runtime_session,
    install_bundled_compiled_artifacts, with_runtime_session,
};
use common::disk_app::App;

const PACKAGE_NAME: &str = "agent-info-data-test-agent";

#[tokio::test]
async fn prefers_bundled_compiled_artifacts_over_the_app_root_disk_path() {
    let app = App::new(PACKAGE_NAME)
        .module(
            "agent.mjs",
            Export::Agent(Arc::new(AgentDefinition::new("openai/gpt-5.4"))),
        )
        .file("instructions.md", "You are a precise assistant.\n");
    app.compile();

    let disk_session = app.session();
    let disk_source = app.source();
    let manifest = load_compiled_manifest(&disk_session, &disk_source).unwrap();
    let module_map = load_compiled_module_map(&disk_session, &disk_source, &manifest).unwrap();
    let expected_name = manifest.config.name.clone();
    let expected_sandbox_source_kind = manifest.sandbox.source_kind;
    let compile_directory_path =
        resolve_runtime_compiler_artifact_paths(&app.app_root()).compile_directory_path;

    with_runtime_session(RuntimeSession::new("agent-info-data-test"), async move {
        install_bundled_compiled_artifacts(BundledCompiledArtifacts {
            manifest: manifest.clone(),
            metadata: None,
            module_map: module_map.clone(),
        });

        std::fs::remove_dir_all(&compile_directory_path).unwrap();

        let bundled_session = get_active_runtime_session();
        let bundled_source = RuntimeCompiledArtifactsSource::bundled();
        assert!(matches!(
            bundled_source,
            RuntimeCompiledArtifactsSource::Bundled
        ));

        let data = load_compiled_manifest(&bundled_session, &bundled_source).unwrap();

        assert_eq!(data.config.name, expected_name);
        assert_eq!(data.sandbox.source_kind, expected_sandbox_source_kind);
        assert!(data.schedules.is_empty());
    })
    .await;
}
