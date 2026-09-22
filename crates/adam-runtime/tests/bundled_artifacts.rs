//! Port of eve's `runtime/loaders/bundled-artifacts.test.ts` ("withBundledCompiledArtifacts").

mod common;

use std::sync::Arc;

use common::compile;

use adam_compiler::artifacts::{
    CompileMetadata, CreateCompileMetadataInput, create_compile_metadata,
    resolve_compiler_artifact_paths,
};
use adam_compiler::compile_from_memory::{CompileFromMemoryResult, CompileFromMemorySkillInput};
use adam_compiler::manifest::CompiledAgentManifest;
use adam_discover::diagnostics::DiscoverDiagnosticsSummary;
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::compiled_agent_cache::{
    CompiledRuntimeAgentBundle, get_compiled_runtime_agent_bundle,
};
use adam_runtime::runtime_session::{
    BundledCompiledArtifacts, RuntimeSession, get_active_runtime_session,
    read_bundled_compiled_artifacts, set_runtime_session_compiled_artifacts,
    with_bundled_compiled_artifacts, with_runtime_session,
};

fn create_test_compile_metadata(
    manifest: &CompiledAgentManifest,
    module_map_source: &str,
) -> Arc<CompileMetadata> {
    let paths = resolve_compiler_artifact_paths("/tmp/app");
    let manifest_json = serde_json::to_string(manifest).unwrap();
    Arc::new(create_compile_metadata(CreateCompileMetadataInput {
        app_root: "/tmp/app",
        compiled_manifest_json: &manifest_json,
        diagnostics_artifact_json: "{}",
        diagnostics_summary: DiscoverDiagnosticsSummary {
            errors: 0,
            warnings: 0,
        },
        discovery_manifest_json: "{}",
        module_map_source,
        paths: &paths,
    }))
}

fn snapshot(
    compiled: &CompileFromMemoryResult,
    metadata: Option<Arc<CompileMetadata>>,
) -> BundledCompiledArtifacts {
    BundledCompiledArtifacts {
        manifest: Arc::new(compiled.manifest.clone()),
        metadata,
        module_map: Arc::new(compiled.module_map.clone()),
    }
}

async fn bundle() -> Arc<CompiledRuntimeAgentBundle> {
    get_compiled_runtime_agent_bundle(&RuntimeCompiledArtifactsSource::bundled(), None)
        .await
        .unwrap()
}

fn skill_names(bundle: &CompiledRuntimeAgentBundle) -> Vec<String> {
    bundle
        .node
        .agent
        .skills
        .iter()
        .map(|skill| skill.name.clone())
        .collect()
}

#[tokio::test]
async fn installs_artifacts_only_for_the_scoped_runtime_session() {
    let compiled = compile(vec![]);
    let artifacts = snapshot(&compiled, None);
    let manifest = Arc::clone(&artifacts.manifest);
    with_runtime_session(RuntimeSession::new("outer"), async move {
        assert!(read_bundled_compiled_artifacts().is_none());

        let (session_id, inner) =
            with_bundled_compiled_artifacts(artifacts, Some("inner"), async {
                (
                    get_active_runtime_session().id.clone(),
                    read_bundled_compiled_artifacts(),
                )
            })
            .await;

        assert_eq!(session_id, "inner");
        assert!(Arc::ptr_eq(&inner.unwrap().manifest, &manifest));
        assert!(read_bundled_compiled_artifacts().is_none());
    })
    .await;
}

#[tokio::test]
async fn invalidates_resolved_bundles_when_the_installed_snapshot_changes() {
    let initial = compile(vec![]);
    let updated = compile(vec![CompileFromMemorySkillInput {
        description: "Use for deployment notes".into(),
        markdown: Some("# Deployment note\n".into()),
        name: "deploy-note".into(),
    }]);
    let initial_snapshot = snapshot(
        &initial,
        Some(create_test_compile_metadata(&initial.manifest, "initial")),
    );
    let updated_snapshot = snapshot(
        &updated,
        Some(create_test_compile_metadata(&updated.manifest, "updated")),
    );

    let session = RuntimeSession::new("redeploy");
    with_runtime_session(Arc::clone(&session), async {
        set_runtime_session_compiled_artifacts(&session, initial_snapshot);
        assert!(skill_names(&*bundle().await).is_empty());

        set_runtime_session_compiled_artifacts(&session, updated_snapshot);
        assert_eq!(skill_names(&*bundle().await), vec!["deploy-note"]);
    })
    .await;
}

#[tokio::test]
async fn keeps_resolved_bundles_for_equivalent_compiled_artifact_snapshots() {
    let compiled = compile(vec![]);
    let session = RuntimeSession::new("workflow-steps");
    with_runtime_session(Arc::clone(&session), async {
        set_runtime_session_compiled_artifacts(
            &session,
            snapshot(
                &compiled,
                Some(create_test_compile_metadata(&compiled.manifest, "stable")),
            ),
        );
        let first = bundle().await;

        // Fresh copies of the same artifacts under equivalent metadata.
        set_runtime_session_compiled_artifacts(
            &session,
            snapshot(
                &compiled,
                Some(create_test_compile_metadata(&compiled.manifest, "stable")),
            ),
        );
        assert!(Arc::ptr_eq(&bundle().await, &first));
    })
    .await;
}

#[tokio::test]
async fn invalidates_metadata_less_compiled_artifact_replacements() {
    let compiled = compile(vec![]);
    let session = RuntimeSession::new("metadata-less");
    with_runtime_session(Arc::clone(&session), async {
        set_runtime_session_compiled_artifacts(&session, snapshot(&compiled, None));
        let first = bundle().await;

        set_runtime_session_compiled_artifacts(&session, snapshot(&compiled, None));
        assert!(!Arc::ptr_eq(&bundle().await, &first));
    })
    .await;
}
