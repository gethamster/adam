//! Sandbox template and session key derivation (`runtime/sandbox/keys.ts`).

use adam_compiler::artifacts::{CompileMetadata, GENERATOR_VERSION};
use adam_compiler::manifest::CompiledWorkspaceResourceRoot;
use sha2::{Digest, Sha256};

use crate::BoxError;
use crate::artifacts_source::RuntimeCompiledArtifactsSource;
use crate::loaders::load_compile_metadata;
use crate::runtime_session::RuntimeSession;
use crate::types::ResolvedSandboxDefinition;
use crate::vercel_project::resolve_vercel_project_id_from;

/// Template keys include this version for sandbox runtime contract changes not captured by
/// source or resource hashes. Version 7 writes static skill seed files to `$HOME/.agents/skills`.
pub const RUNTIME_SANDBOX_CONTRACT_VERSION: u32 = 7;

/// How a sandbox template is prepared (`runtime/sandbox/template-plan.ts`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RuntimeSandboxTemplatePlan {
    /// No template: the sandbox starts from a fresh backend runtime.
    None,
    /// A bootstrap hook runs over the seeded workspace, then the result is snapshotted.
    Bootstrap {
        content_hash: Option<String>,
        revalidation_key: Option<String>,
        source_hash: String,
    },
    /// Only workspace content is seeded.
    WorkspaceContent { content_hash: Option<String> },
}

/// Chooses the template strategy for one resolved sandbox definition
/// (`runtime/sandbox/template-plan.ts` `createRuntimeSandboxTemplatePlan`).
pub fn create_runtime_sandbox_template_plan(
    definition: &ResolvedSandboxDefinition,
    workspace_resource_root: &CompiledWorkspaceResourceRoot,
) -> Result<RuntimeSandboxTemplatePlan, BoxError> {
    if definition.bootstrap.is_some() {
        let Some(source_hash) = definition.source_hash.clone() else {
            return Err(format!(
                "Sandbox \"{}\" defines bootstrap() but has no compiled sourceHash.",
                definition.source.logical_path
            )
            .into());
        };
        return Ok(RuntimeSandboxTemplatePlan::Bootstrap {
            content_hash: workspace_resource_root.content_hash.clone(),
            revalidation_key: definition.revalidation_key.clone(),
            source_hash,
        });
    }

    if workspace_resource_root.content_hash.is_none()
        && workspace_resource_root.root_entries.is_empty()
    {
        return Ok(RuntimeSandboxTemplatePlan::None);
    }

    Ok(RuntimeSandboxTemplatePlan::WorkspaceContent {
        content_hash: workspace_resource_root.content_hash.clone(),
    })
}

/// Input for deriving the stable runtime keys for one sandbox definition.
pub struct CreateRuntimeSandboxKeysInput<'a> {
    pub backend_name: &'a str,
    pub compiled_artifacts_source: &'a RuntimeCompiledArtifactsSource,
    pub node_id: &'a str,
    pub session_id: &'a str,
    pub source_id: &'a str,
    pub template_plan: &'a RuntimeSandboxTemplatePlan,
}

/// Templates follow prepared content; live session identity follows namespace and full owner ID.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RuntimeSandboxKeys {
    pub session_key: String,
    pub template_key: Option<String>,
}

struct KeyParts {
    metadata: Option<std::sync::Arc<CompileMetadata>>,
    /// eve's scope, used by template keys (content-addressed, so identical templates are shared).
    scope: String,
    /// The session-key scope: `scope`, or the bundled app identity when there is one.
    session_scope: String,
    version_hash: Option<String>,
}

/// Creates the stable template and session keys for one sandbox definition.
pub fn create_runtime_sandbox_keys(
    session: &RuntimeSession,
    input: CreateRuntimeSandboxKeysInput<'_>,
) -> RuntimeSandboxKeys {
    let parts = derive_key_parts(
        session,
        input.backend_name,
        input.compiled_artifacts_source,
        input.node_id,
        input.source_id,
        input.template_plan,
    );
    RuntimeSandboxKeys {
        session_key: build_session_key(input.backend_name, input.session_id, &parts),
        template_key: build_template_key(input.backend_name, &parts),
    }
}

/// The reusable template key, or `None` when the sandbox needs no template.
pub fn create_runtime_sandbox_template_key(
    session: &RuntimeSession,
    backend_name: &str,
    compiled_artifacts_source: &RuntimeCompiledArtifactsSource,
    node_id: &str,
    source_id: &str,
    template_plan: &RuntimeSandboxTemplatePlan,
) -> Option<String> {
    let parts = derive_key_parts(
        session,
        backend_name,
        compiled_artifacts_source,
        node_id,
        source_id,
        template_plan,
    );
    build_template_key(backend_name, &parts)
}

fn derive_key_parts(
    session: &RuntimeSession,
    backend_name: &str,
    source: &RuntimeCompiledArtifactsSource,
    node_id: &str,
    source_id: &str,
    template_plan: &RuntimeSandboxTemplatePlan,
) -> KeyParts {
    derive_key_parts_in_env(
        session,
        &|name| std::env::var(name).ok(),
        backend_name,
        source,
        node_id,
        source_id,
        template_plan,
    )
}

/// [`derive_key_parts`] with the compile metadata read off `source` and an injected environment.
fn derive_key_parts_in_env(
    session: &RuntimeSession,
    env: &dyn Fn(&str) -> Option<String>,
    backend_name: &str,
    source: &RuntimeCompiledArtifactsSource,
    node_id: &str,
    source_id: &str,
    template_plan: &RuntimeSandboxTemplatePlan,
) -> KeyParts {
    let metadata = load_compile_metadata(session, source).ok().flatten();
    let bundled_identity = resolve_bundled_sandbox_app_identity(session, source);
    derive_key_parts_with(
        metadata,
        bundled_identity.as_deref(),
        env,
        backend_name,
        source,
        node_id,
        source_id,
        template_plan,
    )
}

/// [`derive_key_parts`] over already-loaded compile metadata and an injected environment.
#[allow(clippy::too_many_arguments)] // mirrors eve's key-derivation inputs one-for-one
fn derive_key_parts_with(
    metadata: Option<std::sync::Arc<CompileMetadata>>,
    bundled_identity: Option<&str>,
    env: &dyn Fn(&str) -> Option<String>,
    backend_name: &str,
    source: &RuntimeCompiledArtifactsSource,
    node_id: &str,
    source_id: &str,
    template_plan: &RuntimeSandboxTemplatePlan,
) -> KeyParts {
    let scope = resolve_runtime_sandbox_scope(backend_name, source, env);
    // A Vercel project id already scopes per app, so the bundled identity applies elsewhere only.
    let vercel_scoped = backend_name == "vercel" && resolve_vercel_project_id_from(env).is_some();
    let session_scope = match bundled_identity {
        Some(identity) if !vercel_scoped => stable_hash(identity)[..16].to_string(),
        _ => scope.clone(),
    };
    let version_hash = match template_plan {
        RuntimeSandboxTemplatePlan::None => None,
        RuntimeSandboxTemplatePlan::Bootstrap {
            content_hash,
            revalidation_key,
            source_hash,
        } => Some(stable_hash(&format!(
            "bootstrap:{}:{source_hash}:{}:{node_id}:{source_id}",
            revalidation_key.clone().unwrap_or_default(),
            content_hash.clone().unwrap_or_default()
        ))),
        RuntimeSandboxTemplatePlan::WorkspaceContent { content_hash } => {
            Some(stable_hash(&format!(
                "workspace-content:{}:{node_id}:{source_id}",
                content_hash.clone().unwrap_or_default()
            )))
        }
    };
    KeyParts {
        metadata,
        scope,
        session_scope,
        version_hash,
    }
}

fn build_template_key(backend_name: &str, parts: &KeyParts) -> Option<String> {
    let version_hash = parts.version_hash.as_ref()?;
    let package_version = parts
        .metadata
        .as_ref()
        .map(|metadata| metadata.generator.version.clone())
        .unwrap_or_else(|| GENERATOR_VERSION.to_string());
    let template_hash = stable_hash(&format!(
        "{package_version}:{RUNTIME_SANDBOX_CONTRACT_VERSION}:{version_hash}"
    ))[..20]
        .to_string();
    Some(sanitize_key(&format!(
        "eve-sbx-tpl-{backend_name}-{}-{template_hash}",
        parts.scope
    )))
}

/// Live resource identity excludes template content, source/node and generator versions.
/// Hash framed, unsanitized inputs so long or punctuation-rich owner IDs remain distinct.
fn build_session_key(backend_name: &str, session_id: &str, parts: &KeyParts) -> String {
    let mut digest = Sha256::new();
    digest.update(b"adam-sandbox-owner-session-v1");
    for component in [backend_name, parts.session_scope.as_str(), session_id] {
        digest.update((component.len() as u64).to_be_bytes());
        digest.update(component.as_bytes());
    }
    let backend_label: String = sanitize_key(backend_name).chars().take(16).collect();
    format!(
        "eve-sbx-ses-{backend_label}-{}",
        hex::encode(digest.finalize())
    )
}

/// The stable per-application identity of a bundled source: the root agent's name plus a hash of
/// the compiled manifest's app root (`bundled:<name>:<sha256(appRoot)>`). `None` for a disk
/// source (its realpath already scopes it) or when the session holds no bundled manifest.
///
/// eve scopes every bundled source by `hash("bundled")`, which is harmless there (bundled builds
/// deploy to Vercel, scoped by project id), but every adam binary is a bundled build: without
/// this, two apps on one host whose session ids coincide (channel-derived ids, say) with the same
/// node would share one session container. Only session keys take this scope. Template keys keep
/// eve's: they are content-addressed, and eve's prewarm scenario requires identical content to
/// map to one template across deploy roots. Existing checkpointed resource keys are retained by the owning session provider;
/// new live identities do not change with template content.
pub fn resolve_bundled_sandbox_app_identity(
    session: &RuntimeSession,
    source: &RuntimeCompiledArtifactsSource,
) -> Option<String> {
    if !matches!(source, RuntimeCompiledArtifactsSource::Bundled) {
        return None;
    }
    let bundled = session.compiled_artifacts()?;
    Some(bundled_sandbox_app_identity(
        &bundled.manifest.config.name,
        &bundled.manifest.app_root,
    ))
}

/// `bundled:<name>:<sha256(appRoot)>` (see [`resolve_bundled_sandbox_app_identity`]).
pub fn bundled_sandbox_app_identity(name: &str, app_root: &str) -> String {
    format!("bundled:{name}:{}", stable_hash(app_root))
}

/// eve's partition scope for template and session keys (adam narrows session keys further; see
/// [`resolve_bundled_sandbox_app_identity`]).
///
/// On Vercel the scope is the project id (env var or OIDC token claim), never a
/// deployment-scoped identifier: a key that varies per deployment would orphan sandbox state on
/// every redeploy. Everywhere else the scope falls back to the realpath of the app root, then the
/// compiled-artifacts cache key.
fn resolve_runtime_sandbox_scope(
    backend_name: &str,
    source: &RuntimeCompiledArtifactsSource,
    env: &dyn Fn(&str) -> Option<String>,
) -> String {
    if backend_name == "vercel"
        && let Some(project_id) = resolve_vercel_project_id_from(env)
    {
        return stable_hash(&format!("vercel-project:{project_id}"))[..16].to_string();
    }
    if let Some(app_root) = source.sandbox_app_root() {
        let real = std::fs::canonicalize(app_root)
            .map(|path| path.to_string_lossy().into_owned())
            .unwrap_or_else(|_| app_root.to_string());
        return stable_hash(&real)[..16].to_string();
    }
    stable_hash(&source.cache_key())[..16].to_string()
}

fn stable_hash(value: &str) -> String {
    hex::encode(Sha256::digest(value.as_bytes()))
}

fn sanitize_key(value: &str) -> String {
    let mut out = String::new();
    let mut in_run = false;
    for c in value.chars() {
        if c.is_ascii_alphanumeric() || c == '.' || c == '_' || c == '-' {
            out.push(c);
            in_run = false;
        } else if !in_run {
            out.push('-');
            in_run = true;
        }
    }
    out.chars().take(120).collect()
}

#[cfg(test)]
#[path = "sandbox_keys_scenario_tests.rs"]
mod scenario_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_are_stable_and_sanitized() {
        let session = RuntimeSession::new("test");
        let source = RuntimeCompiledArtifactsSource::Bundled;
        let plan = RuntimeSandboxTemplatePlan::WorkspaceContent {
            content_hash: Some("abc".into()),
        };
        let keys = create_runtime_sandbox_keys(
            &session,
            CreateRuntimeSandboxKeysInput {
                backend_name: "docker",
                compiled_artifacts_source: &source,
                node_id: "__root__",
                session_id: "sess/1",
                source_id: "sandbox",
                template_plan: &plan,
            },
        );
        assert!(
            keys.template_key
                .as_ref()
                .unwrap()
                .starts_with("eve-sbx-tpl-docker-")
        );
        assert!(keys.session_key.starts_with("eve-sbx-ses-docker-"));
        assert!(!keys.session_key.contains('/'));
        let again = create_runtime_sandbox_keys(
            &session,
            CreateRuntimeSandboxKeysInput {
                backend_name: "docker",
                compiled_artifacts_source: &source,
                node_id: "__root__",
                session_id: "sess/1",
                source_id: "sandbox",
                template_plan: &plan,
            },
        );
        assert_eq!(keys, again);
        let none = create_runtime_sandbox_template_key(
            &session,
            "docker",
            &source,
            "__root__",
            "sandbox",
            &RuntimeSandboxTemplatePlan::None,
        );
        assert_eq!(none, None);
    }

    /// Template changes affect future creation, while the same owner keeps its live resource.
    #[test]
    fn rotates_only_the_template_key_when_the_seeded_content_changes() {
        let session = RuntimeSession::new("test");
        let source = RuntimeCompiledArtifactsSource::Bundled;
        let keys = |plan: RuntimeSandboxTemplatePlan| {
            create_runtime_sandbox_keys(
                &session,
                CreateRuntimeSandboxKeysInput {
                    backend_name: "docker",
                    compiled_artifacts_source: &source,
                    node_id: "__root__",
                    session_id: "sess-1",
                    source_id: "sandbox",
                    template_plan: &plan,
                },
            )
        };
        for (before, after) in [
            (
                RuntimeSandboxTemplatePlan::WorkspaceContent {
                    content_hash: Some("a".repeat(64)),
                },
                RuntimeSandboxTemplatePlan::WorkspaceContent {
                    content_hash: Some("b".repeat(64)),
                },
            ),
            (
                RuntimeSandboxTemplatePlan::Bootstrap {
                    content_hash: Some("a".repeat(64)),
                    revalidation_key: None,
                    source_hash: "src".into(),
                },
                RuntimeSandboxTemplatePlan::Bootstrap {
                    content_hash: Some("b".repeat(64)),
                    revalidation_key: None,
                    source_hash: "src".into(),
                },
            ),
        ] {
            let (before, after) = (keys(before), keys(after));
            assert_ne!(before.template_key, after.template_key);
            assert_eq!(before.session_key, after.session_key);
        }
    }

    fn sandbox_definition(bootstrap: bool, source_hash: Option<&str>) -> ResolvedSandboxDefinition {
        ResolvedSandboxDefinition {
            backend: None,
            bootstrap: if bootstrap {
                Some(std::sync::Arc::new(|_ctx| {
                    Box::pin(async { Ok(()) })
                        as adam_definitions::BoxFuture<'static, Result<(), BoxError>>
                }))
            } else {
                None
            },
            on_session: None,
            description: None,
            inherits_parent: false,
            revalidation_key: None,
            source_hash: source_hash.map(str::to_string),
            source: adam_definitions::source_ref::ModuleSourceRef::new("sandbox", "sandbox.rs"),
        }
    }

    fn workspace_root(
        content_hash: Option<&str>,
        root_entries: &[&str],
    ) -> CompiledWorkspaceResourceRoot {
        CompiledWorkspaceResourceRoot {
            content_hash: content_hash.map(str::to_string),
            logical_path: "workspace-resources/__root__".to_string(),
            root_entries: root_entries.iter().map(|entry| entry.to_string()).collect(),
        }
    }

    #[test]
    fn template_plan_is_none_without_bootstrap_or_workspace_content() {
        let plan = create_runtime_sandbox_template_plan(
            &sandbox_definition(false, None),
            &workspace_root(None, &[]),
        )
        .unwrap();
        assert_eq!(plan, RuntimeSandboxTemplatePlan::None);
    }

    #[test]
    fn template_plan_is_workspace_content_without_bootstrap() {
        let plan = create_runtime_sandbox_template_plan(
            &sandbox_definition(false, None),
            &workspace_root(Some("hash1"), &["README.md"]),
        )
        .unwrap();
        assert_eq!(
            plan,
            RuntimeSandboxTemplatePlan::WorkspaceContent {
                content_hash: Some("hash1".to_string())
            }
        );
    }

    #[test]
    fn template_plan_is_bootstrap_when_defined() {
        let plan = create_runtime_sandbox_template_plan(
            &sandbox_definition(true, Some("src-hash")),
            &workspace_root(Some("hash1"), &["README.md"]),
        )
        .unwrap();
        assert_eq!(
            plan,
            RuntimeSandboxTemplatePlan::Bootstrap {
                content_hash: Some("hash1".to_string()),
                revalidation_key: None,
                source_hash: "src-hash".to_string(),
            }
        );
    }

    #[test]
    fn template_plan_errors_when_bootstrap_has_no_source_hash() {
        let error = create_runtime_sandbox_template_plan(
            &sandbox_definition(true, None),
            &workspace_root(None, &[]),
        )
        .unwrap_err();
        assert!(error.to_string().contains("bootstrap()"));
    }

    // ---- eve `runtime/sandbox/keys.test.ts` ----

    const CONTENT_HASH: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

    fn metadata_fixture(generator_version: &str) -> CompileMetadata {
        use adam_compiler::artifacts::{
            COMPILE_METADATA_KIND, COMPILE_METADATA_VERSION, CompileArtifactDigest,
            CompileMetadataCompile, CompileMetadataDiscovery, CompileMetadataGenerator,
            CompileStatus,
        };
        let digest = |path: &str, c: char| CompileArtifactDigest {
            path: path.to_string(),
            sha256: c.to_string().repeat(64),
        };
        CompileMetadata {
            compile: CompileMetadataCompile {
                manifest: digest(".eve/compile/agent-manifest.json", 'a'),
                module_map: digest(".eve/compile/module-map.mjs", 'b'),
            },
            discovery: CompileMetadataDiscovery {
                diagnostics: digest(".eve/discovery/diagnostics.json", 'c'),
                manifest: digest(".eve/discovery/agent-discovery-manifest.json", 'd'),
                source_graph_hash: "e".repeat(64),
                summary: adam_discover::diagnostics::DiscoverDiagnosticsSummary {
                    errors: 0,
                    warnings: 0,
                },
            },
            generator: CompileMetadataGenerator {
                name: "eve".to_string(),
                version: generator_version.to_string(),
            },
            kind: COMPILE_METADATA_KIND.to_string(),
            status: CompileStatus::Ready,
            version: COMPILE_METADATA_VERSION,
        }
    }

    fn with_source_graph_hash(mut metadata: CompileMetadata, hash: &str) -> CompileMetadata {
        metadata.discovery.source_graph_hash = hash.to_string();
        metadata
    }

    /// Derives keys from the bundled source under exactly the given metadata and env (eve
    /// stubs unlisted project and deployment variables empty; here they are simply absent).
    fn derive_keys(
        metadata: Option<CompileMetadata>,
        env: &[(&str, &str)],
        backend_name: &str,
        source_id: &str,
        template_plan: &RuntimeSandboxTemplatePlan,
    ) -> RuntimeSandboxKeys {
        let lookup = |name: &str| {
            env.iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| value.to_string())
        };
        let parts = derive_key_parts_with(
            metadata.map(std::sync::Arc::new),
            None,
            &lookup,
            backend_name,
            &RuntimeCompiledArtifactsSource::Bundled,
            "__root__",
            source_id,
            template_plan,
        );
        RuntimeSandboxKeys {
            session_key: build_session_key(backend_name, "session_1", &parts),
            template_key: build_template_key(backend_name, &parts),
        }
    }

    fn workspace_plan(content_hash: &str) -> RuntimeSandboxTemplatePlan {
        RuntimeSandboxTemplatePlan::WorkspaceContent {
            content_hash: Some(content_hash.to_string()),
        }
    }

    fn derive_session_key(metadata: Option<CompileMetadata>, content_hash: &str) -> String {
        derive_keys(
            metadata,
            &[],
            "local",
            "eve:default-sandbox",
            &workspace_plan(content_hash),
        )
        .session_key
    }

    fn derive_vercel_session_key(env: &[(&str, &str)]) -> String {
        derive_keys(
            Some(metadata_fixture("1.0.0")),
            env,
            "vercel",
            "eve:default-sandbox",
            &workspace_plan(CONTENT_HASH),
        )
        .session_key
    }

    fn bootstrap_plan(
        source_hash: &str,
        revalidation_key: Option<&str>,
        content_hash: Option<&str>,
    ) -> RuntimeSandboxTemplatePlan {
        RuntimeSandboxTemplatePlan::Bootstrap {
            content_hash: content_hash.map(str::to_string),
            revalidation_key: revalidation_key.map(str::to_string),
            source_hash: source_hash.to_string(),
        }
    }

    fn derive_bootstrap_keys(
        metadata: Option<CompileMetadata>,
        plan: &RuntimeSandboxTemplatePlan,
    ) -> RuntimeSandboxKeys {
        derive_keys(
            metadata,
            &[("VERCEL_PROJECT_ID", "prj_123")],
            "vercel",
            "sandbox.ts",
            plan,
        )
    }

    fn derive_template_key(metadata: Option<CompileMetadata>) -> Option<String> {
        derive_keys(
            metadata,
            &[],
            "local",
            "eve:default-sandbox",
            &workspace_plan(CONTENT_HASH),
        )
        .template_key
    }

    fn expected_template_key(scope_source: &str, version: &str) -> String {
        let scope = &stable_hash(scope_source)[..16];
        let version_hash = stable_hash(&format!(
            "workspace-content:{CONTENT_HASH}:__root__:eve:default-sandbox"
        ));
        let template_hash = &stable_hash(&format!(
            "{version}:{RUNTIME_SANDBOX_CONTRACT_VERSION}:{version_hash}"
        ))[..20];
        format!("eve-sbx-tpl-local-{scope}-{template_hash}")
    }

    fn fake_oidc_token(project_id: &str) -> String {
        crate::vercel_project::create_fake_vercel_oidc_token(
            serde_json::json!({ "project_id": project_id }),
        )
    }

    #[test]
    fn pins_the_vercel_session_key_across_deployments_when_only_the_oidc_token_names_the_project() {
        let token = fake_oidc_token("prj_123");
        let first = derive_vercel_session_key(&[
            ("VERCEL_DEPLOYMENT_ID", "dpl_first"),
            ("VERCEL_OIDC_TOKEN", &token),
        ]);
        let second = derive_vercel_session_key(&[
            ("VERCEL_DEPLOYMENT_ID", "dpl_second"),
            ("VERCEL_OIDC_TOKEN", &token),
        ]);
        assert_eq!(first, second);
        // The OIDC claim scopes the key: it differs from the unscoped (bundled) fallback.
        assert_ne!(first, derive_vercel_session_key(&[]));
    }

    #[test]
    fn derives_the_same_session_key_from_the_project_id_env_var_and_the_oidc_token_claim() {
        let from_env = derive_vercel_session_key(&[("VERCEL_PROJECT_ID", "prj_123")]);
        let token = fake_oidc_token("prj_123");
        let from_token = derive_vercel_session_key(&[("VERCEL_OIDC_TOKEN", &token)]);
        assert_eq!(from_env, from_token);
    }

    #[test]
    fn never_scopes_the_session_key_by_deployment_id_even_without_a_resolvable_project_id() {
        let first = derive_vercel_session_key(&[("VERCEL_DEPLOYMENT_ID", "dpl_first")]);
        let second = derive_vercel_session_key(&[("VERCEL_DEPLOYMENT_ID", "dpl_second")]);
        assert_eq!(first, second);
    }

    #[test]
    fn keeps_the_session_key_stable_across_unrelated_source_and_eve_version_changes() {
        let first = derive_session_key(Some(metadata_fixture("1.0.0")), CONTENT_HASH);
        let changed = with_source_graph_hash(metadata_fixture("2.0.0"), &"f".repeat(64));
        let second = derive_session_key(Some(changed), CONTENT_HASH);
        assert_eq!(first, second);
    }

    #[test]
    fn retains_the_session_key_when_the_sandbox_content_changes() {
        let first = derive_session_key(Some(metadata_fixture("1.0.0")), CONTENT_HASH);
        let second = derive_session_key(Some(metadata_fixture("1.0.0")), &"b".repeat(64));
        assert_eq!(first, second);
    }

    #[test]
    fn keeps_unseeded_bootstrap_template_and_session_keys_stable_across_unrelated_source_changes() {
        let plan = bootstrap_plan("sandbox-source-v1", None, None);
        let metadata = metadata_fixture("1.0.0");
        let first = derive_bootstrap_keys(Some(metadata.clone()), &plan);
        let second = derive_bootstrap_keys(
            Some(with_source_graph_hash(metadata, &"f".repeat(64))),
            &plan,
        );
        assert!(first.template_key.is_some());
        assert_eq!(second, first);
    }

    #[test]
    fn does_not_use_missing_compile_metadata_as_unseeded_bootstrap_content() {
        let plan = bootstrap_plan("sandbox-source-v1", None, None);
        let with_metadata = derive_bootstrap_keys(Some(metadata_fixture(GENERATOR_VERSION)), &plan);
        let without_metadata = derive_bootstrap_keys(None, &plan);
        assert_eq!(without_metadata, with_metadata);
    }

    #[test]
    fn rotates_only_bootstrap_template_key_when_sandbox_inputs_change() {
        let first = derive_bootstrap_keys(
            Some(metadata_fixture("1.0.0")),
            &bootstrap_plan("sandbox-source-v1", None, None),
        );
        for change in [
            bootstrap_plan("sandbox-source-v2", None, None),
            bootstrap_plan("sandbox-source-v1", Some("bootstrap-v2"), None),
            bootstrap_plan("sandbox-source-v1", None, Some(CONTENT_HASH)),
        ] {
            let second = derive_bootstrap_keys(Some(metadata_fixture("1.0.0")), &change);
            assert_ne!(second.template_key, first.template_key, "{change:?}");
            assert_eq!(second.session_key, first.session_key, "{change:?}");
        }
    }

    #[test]
    fn derives_the_version_segment_from_compile_metadata_so_build_and_runtime_agree() {
        let template_key = derive_template_key(Some(metadata_fixture("9.9.9-test")));
        assert_eq!(
            template_key.as_deref(),
            Some(expected_template_key("bundled", "9.9.9-test").as_str())
        );
        // The installed package version must not leak into the key: a deployed bundle cannot
        // resolve it and would otherwise diverge from the prewarm.
        assert_ne!(
            template_key.as_deref(),
            Some(expected_template_key("bundled", GENERATOR_VERSION).as_str())
        );
    }

    #[test]
    fn changes_the_template_key_when_the_compiled_generator_version_changes() {
        let first = derive_template_key(Some(metadata_fixture("1.0.0")));
        let second = derive_template_key(Some(metadata_fixture("2.0.0")));
        assert_ne!(first, second);
    }

    #[test]
    fn falls_back_to_the_installed_package_version_without_compile_metadata() {
        assert_eq!(
            derive_template_key(None).as_deref(),
            Some(expected_template_key("bundled", GENERATOR_VERSION).as_str())
        );
    }
    #[test]
    fn live_identity_uses_full_owner_and_provider_namespace_only() {
        let derive = |backend: &str,
                      namespace: &str,
                      owner: &str,
                      node: &str,
                      source: &str,
                      plan: &RuntimeSandboxTemplatePlan| {
            let parts = derive_key_parts_with(
                None,
                Some(namespace),
                &|_| None,
                backend,
                &RuntimeCompiledArtifactsSource::Bundled,
                node,
                source,
                plan,
            );
            build_session_key(backend, owner, &parts)
        };
        let none = RuntimeSandboxTemplatePlan::None;
        let content = workspace_plan("changed-content");
        let original = derive("docker", "app-a", "owner", "node-a", "source-a", &none);
        assert_eq!(
            original,
            derive("docker", "app-a", "owner", "node-b", "source-b", &content)
        );
        assert_ne!(
            original,
            derive("docker", "app-b", "owner", "node-a", "source-a", &none)
        );
        assert_ne!(
            original,
            derive("process", "app-a", "owner", "node-a", "source-a", &none)
        );
        for (left, right) in [
            ("owner/a".into(), "owner?a".into()),
            (
                format!("{}-one", "x".repeat(200)),
                format!("{}-two", "x".repeat(200)),
            ),
            ("é".into(), "ø".into()),
        ] {
            let first = derive("docker", "app-a", &left, "node-a", "source-a", &none);
            let second = derive("docker", "app-a", &right, "node-a", "source-a", &none);
            assert_ne!(first, second);
            assert!(first.len() <= 120 && second.len() <= 120);
        }
        assert_ne!(
            derive(
                "same-prefix-backend-one",
                "app-a",
                "owner",
                "node-a",
                "source-a",
                &none
            ),
            derive(
                "same-prefix-backend-two",
                "app-a",
                "owner",
                "node-a",
                "source-a",
                &none
            )
        );
    }
}
