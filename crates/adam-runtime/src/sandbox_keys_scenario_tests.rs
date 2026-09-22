//! Port of eve's `test/scenarios/runtime-sandbox-keys.scenario.test.ts`
//! (`createRuntimeSandboxTemplateKey`): the disk-backed fallback paths read
//! `compile-metadata.json` off a real app root and scope templates by `realpath(appRoot)`.
//! eve stubs `VERCEL_*` variables with `vi.stubEnv`; here the environment is injected.

use super::*;

const BOOTSTRAP_SOURCE_HASH: &str = "bootstrap-source-hash";

fn create_temporary_app_root() -> tempfile::TempDir {
    let app_root = tempfile::Builder::new()
        .prefix("eve-sbx-keys-")
        .tempdir()
        .unwrap();
    let compile = app_root.path().join(".eve").join("compile");
    std::fs::create_dir_all(&compile).unwrap();
    let metadata = serde_json::json!({
        "compile": {
            "moduleMap": { "path": ".eve/compile/module-map.mjs", "sha256": "deadbeef" },
        },
        "discovery": {
            "diagnostics": { "path": ".eve/discovery/diagnostics.json", "sha256": "deadbeef" },
            "manifest": { "path": ".eve/discovery/agent-discovery-manifest.json", "sha256": "deadbeef" },
            "sourceGraphHash": "test-source-graph-hash",
            "summary": { "errors": 0, "warnings": 0 },
        },
        "generator": { "name": "eve", "version": "0.0.0-test" },
        "kind": "eve-compile-metadata",
        "status": "ready",
        "version": 6,
    });
    std::fs::write(
        compile.join("compile-metadata.json"),
        format!("{metadata}\n"),
    )
    .unwrap();
    app_root
}

fn workspace_plan(content_hash: &str) -> RuntimeSandboxTemplatePlan {
    RuntimeSandboxTemplatePlan::WorkspaceContent {
        content_hash: Some(content_hash.to_string()),
    }
}

fn bootstrap_plan(
    content_hash: &str,
    revalidation_key: Option<&str>,
    source_hash: &str,
) -> RuntimeSandboxTemplatePlan {
    RuntimeSandboxTemplatePlan::Bootstrap {
        content_hash: Some(content_hash.to_string()),
        revalidation_key: revalidation_key.map(str::to_string),
        source_hash: source_hash.to_string(),
    }
}

/// `createRuntimeSandboxTemplateKey` under exactly `env` (unlisted variables are unset).
fn template_key(
    env: &[(&str, &str)],
    source: &RuntimeCompiledArtifactsSource,
    source_id: &str,
    plan: &RuntimeSandboxTemplatePlan,
) -> Option<String> {
    let session = RuntimeSession::new("sandbox-keys-scenario");
    let lookup = |name: &str| {
        env.iter()
            .find(|(key, value)| *key == name && !value.is_empty())
            .map(|(_, value)| value.to_string())
    };
    let parts = derive_key_parts_in_env(
        &session, &lookup, "vercel", source, "__root__", source_id, plan,
    );
    build_template_key("vercel", &parts)
}

/// eve's `stubEmptyVercelProjectSources`: no project id, but a deployment id that must never
/// participate in template scopes.
const EMPTY_VERCEL_PROJECT_SOURCES: &[(&str, &str)] = &[
    ("VERCEL_PROJECT_ID", ""),
    ("VERCEL_OIDC_TOKEN", ""),
    ("VERCEL_DEPLOYMENT_ID", "dpl_123"),
];

fn disk(app_root: &tempfile::TempDir) -> RuntimeCompiledArtifactsSource {
    RuntimeCompiledArtifactsSource::disk(app_root.path().to_string_lossy().into_owned())
}

#[test]
fn falls_back_to_the_realpath_of_the_disk_app_root_for_the_vercel_adapter_when_no_project_id_is_resolvable()
 {
    let app_root = create_temporary_app_root();
    let source = disk(&app_root);
    let plan = workspace_plan("workspace-hash");
    let first = template_key(
        EMPTY_VERCEL_PROJECT_SOURCES,
        &source,
        "sandbox/sandbox.ts",
        &plan,
    )
    .unwrap();
    let second = template_key(
        EMPTY_VERCEL_PROJECT_SOURCES,
        &source,
        "sandbox/sandbox.ts",
        &plan,
    )
    .unwrap();
    assert!(first.starts_with("eve-sbx-tpl-vercel-"), "{first}");
    assert_eq!(second, first);
    // The scope is the realpath: a symlinked spelling of the same root yields the same key.
    let canonical = std::fs::canonicalize(app_root.path()).unwrap();
    let scope = &stable_hash(&canonical.to_string_lossy())[..16];
    assert!(first.contains(scope), "{first}");
}

#[test]
fn isolates_vercel_template_keys_per_app_root_when_no_project_id_is_resolvable() {
    let first_root = create_temporary_app_root();
    let second_root = create_temporary_app_root();
    let plan = workspace_plan("workspace-hash");
    let first = template_key(
        EMPTY_VERCEL_PROJECT_SOURCES,
        &disk(&first_root),
        "sandbox/sandbox.ts",
        &plan,
    );
    let second = template_key(
        EMPTY_VERCEL_PROJECT_SOURCES,
        &disk(&second_root),
        "sandbox/sandbox.ts",
        &plan,
    );
    assert_ne!(first, second);
}

#[test]
fn falls_back_to_the_bundled_cache_key_for_the_vercel_adapter_when_no_app_root_and_no_project_id_are_available()
 {
    let key = template_key(
        EMPTY_VERCEL_PROJECT_SOURCES,
        &RuntimeCompiledArtifactsSource::Bundled,
        "sandbox/sandbox.ts",
        &workspace_plan("workspace-hash"),
    )
    .unwrap();
    assert!(key.starts_with("eve-sbx-tpl-vercel-"), "{key}");
    assert!(key.contains(&stable_hash("bundled")[..16]), "{key}");
}

#[test]
fn uses_stable_vercel_project_scope_for_workspace_content_templates() {
    let bundled = RuntimeCompiledArtifactsSource::Bundled;
    let plan = workspace_plan("workspace-hash");
    let first = template_key(
        &[
            ("VERCEL_PROJECT_ID", "prj_123"),
            ("VERCEL_DEPLOYMENT_ID", "dpl_one"),
        ],
        &bundled,
        "eve:default-sandbox",
        &plan,
    );
    let second = template_key(
        &[
            ("VERCEL_PROJECT_ID", "prj_123"),
            ("VERCEL_DEPLOYMENT_ID", "dpl_two"),
        ],
        &bundled,
        "eve:default-sandbox",
        &plan,
    );
    assert_eq!(second, first);
}

#[test]
fn uses_stable_vercel_project_scope_for_bootstrap_templates() {
    let bundled = RuntimeCompiledArtifactsSource::Bundled;
    let plan = bootstrap_plan(
        "workspace-hash",
        Some("bootstrap-day-1"),
        BOOTSTRAP_SOURCE_HASH,
    );
    let first = template_key(
        &[
            ("VERCEL_PROJECT_ID", "prj_bootstrap"),
            ("VERCEL_DEPLOYMENT_ID", "dpl_bootstrap_one"),
        ],
        &bundled,
        "sandbox/sandbox.ts",
        &plan,
    );
    let second = template_key(
        &[
            ("VERCEL_PROJECT_ID", "prj_bootstrap"),
            ("VERCEL_DEPLOYMENT_ID", "dpl_bootstrap_two"),
        ],
        &bundled,
        "sandbox/sandbox.ts",
        &plan,
    );
    assert_eq!(second, first);
}

#[test]
fn ignores_vercel_team_id_so_build_time_prewarm_and_deployed_runtime_agree() {
    let bundled = RuntimeCompiledArtifactsSource::Bundled;
    let plan = workspace_plan("workspace-hash");
    let build = template_key(
        &[
            ("VERCEL_PROJECT_ID", "prj_team_parity"),
            ("VERCEL_TEAM_ID", "team_build"),
        ],
        &bundled,
        "eve:default-sandbox",
        &plan,
    );
    let runtime = template_key(
        &[
            ("VERCEL_PROJECT_ID", "prj_team_parity"),
            ("VERCEL_TEAM_ID", ""),
        ],
        &bundled,
        "eve:default-sandbox",
        &plan,
    );
    assert_eq!(runtime, build);
}

const BOOTSTRAP_PROJECT: &[(&str, &str)] = &[("VERCEL_PROJECT_ID", "prj_bootstrap")];

fn bootstrap_key(plan: &RuntimeSandboxTemplatePlan) -> Option<String> {
    template_key(
        BOOTSTRAP_PROJECT,
        &RuntimeCompiledArtifactsSource::Bundled,
        "sandbox/sandbox.ts",
        plan,
    )
}

#[test]
fn uses_source_and_workspace_inputs_for_bootstrap_templates_without_a_revalidation_key() {
    let plan = bootstrap_plan("workspace-hash", None, BOOTSTRAP_SOURCE_HASH);
    let first = bootstrap_key(&plan);
    assert!(first.is_some());
    assert_eq!(bootstrap_key(&plan), first);
}

#[test]
fn changes_bootstrap_template_keys_when_the_revalidation_key_changes() {
    let first = bootstrap_key(&bootstrap_plan(
        "workspace-hash",
        Some("bootstrap-day-1"),
        BOOTSTRAP_SOURCE_HASH,
    ));
    let second = bootstrap_key(&bootstrap_plan(
        "workspace-hash",
        Some("bootstrap-day-2"),
        BOOTSTRAP_SOURCE_HASH,
    ));
    assert_ne!(second, first);
}

#[test]
fn changes_bootstrap_template_keys_when_authored_sandbox_source_changes() {
    let first = bootstrap_key(&bootstrap_plan(
        "workspace-hash",
        Some("bootstrap-day-1"),
        "bootstrap-source-hash-one",
    ));
    let second = bootstrap_key(&bootstrap_plan(
        "workspace-hash",
        Some("bootstrap-day-1"),
        "bootstrap-source-hash-two",
    ));
    assert_ne!(second, first);
}

#[test]
fn changes_bootstrap_template_keys_when_workspace_content_changes() {
    let first = bootstrap_key(&bootstrap_plan(
        "workspace-hash-one",
        Some("bootstrap-day-1"),
        BOOTSTRAP_SOURCE_HASH,
    ));
    let second = bootstrap_key(&bootstrap_plan(
        "workspace-hash-two",
        Some("bootstrap-day-1"),
        BOOTSTRAP_SOURCE_HASH,
    ));
    assert_ne!(second, first);
}

#[test]
fn changes_workspace_content_template_keys_when_the_content_hash_changes() {
    let env = &[("VERCEL_PROJECT_ID", "prj_123")];
    let bundled = RuntimeCompiledArtifactsSource::Bundled;
    let first = template_key(
        env,
        &bundled,
        "eve:default-sandbox",
        &workspace_plan("workspace-hash-one"),
    );
    let second = template_key(
        env,
        &bundled,
        "eve:default-sandbox",
        &workspace_plan("workspace-hash-two"),
    );
    assert_ne!(second, first);
}

#[test]
fn returns_null_for_sandboxes_that_do_not_need_a_template() {
    let key = template_key(
        &[],
        &RuntimeCompiledArtifactsSource::Bundled,
        "eve:default-sandbox",
        &RuntimeSandboxTemplatePlan::None,
    );
    assert_eq!(key, None);
}
