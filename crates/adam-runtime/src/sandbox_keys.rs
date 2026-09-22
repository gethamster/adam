//! Sandbox template and session key derivation (`runtime/sandbox/keys.ts`).

use adam_compiler::artifacts::{CompileMetadata, GENERATOR_VERSION};
use adam_compiler::manifest::CompiledWorkspaceResourceRoot;
use sha2::{Digest, Sha256};

use crate::BoxError;
use crate::artifacts_source::RuntimeCompiledArtifactsSource;
use crate::loaders::load_compile_metadata;
use crate::runtime_session::RuntimeSession;
use crate::types::ResolvedSandboxDefinition;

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

/// Derived keys: the session key rotates exactly when the template content rotates.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RuntimeSandboxKeys {
    pub session_key: String,
    pub template_key: Option<String>,
}

struct KeyParts {
    metadata: Option<std::sync::Arc<CompileMetadata>>,
    scope: String,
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
        session_key: build_session_key(input.backend_name, input.node_id, input.session_id, &parts),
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
    let metadata = load_compile_metadata(session, source).ok().flatten();
    let scope = resolve_runtime_sandbox_scope(backend_name, source);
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

/// Session keys are pinned per durable session and fold in the sandbox definition's version
/// hash, never the adam version.
fn build_session_key(
    backend_name: &str,
    node_id: &str,
    session_id: &str,
    parts: &KeyParts,
) -> String {
    let version = stable_hash(&format!(
        "{RUNTIME_SANDBOX_CONTRACT_VERSION}:{}",
        parts
            .version_hash
            .clone()
            .unwrap_or_else(|| "none".to_string())
    ))[..12]
        .to_string();
    let node_scope = sanitize_key(node_id);
    sanitize_key(&format!(
        "eve-sbx-ses-{backend_name}-{}-{version}-{session_id}-{node_scope}",
        parts.scope
    ))
}

/// The partition scope shared by template and session keys: the realpath of the app root, then
/// the compiled-artifacts cache key.
fn resolve_runtime_sandbox_scope(
    backend_name: &str,
    source: &RuntimeCompiledArtifactsSource,
) -> String {
    if backend_name == "vercel"
        && let Some(project_id) = std::env::var("VERCEL_PROJECT_ID")
            .ok()
            .filter(|v| !v.trim().is_empty())
    {
        return stable_hash(&format!("vercel-project:{}", project_id.trim()))[..16].to_string();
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

    /// eve `keys.test.ts`: "rotates the session key when the sandbox content changes". The
    /// template key rotates with it: the content hash is the hash of the compiled workspace and
    /// skills tree the prewarm seed files are materialized from.
    #[test]
    fn rotates_the_template_and_session_keys_when_the_seeded_content_changes() {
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
            assert_ne!(before.session_key, after.session_key);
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
}
