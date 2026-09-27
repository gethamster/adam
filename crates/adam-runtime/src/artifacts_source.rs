//! Compiled-artifact sources (`runtime/compiled-artifacts-source.ts`,
//! `runtime/durable-compiled-artifacts-source.ts`).

use std::sync::{Arc, RwLock};

use serde::{Deserialize, Serialize};

/// How a disk source is recorded in durable payloads.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum DurableReference {
    /// Stores a logical selector resolved from the delivery's generation context (dev host).
    DevelopmentGeneration,
}

/// Runtime-owned compiled-artifact source for one resolved agent graph.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum RuntimeCompiledArtifactsSource {
    /// Compiled artifacts installed in-process beside the linked constructors.
    Bundled,
    /// Disk-backed compiled artifacts rooted at one authored application.
    Disk {
        #[serde(rename = "appRoot")]
        app_root: String,
        /// Native filesystem path to the package-owned authored-source module map loader. When
        /// set, the runtime loads modules directly from authored source instead of the
        /// bundled-compiled module map (the dev host's authored-source loader). Omitted in
        /// deployed runtimes.
        #[serde(
            default,
            rename = "moduleMapLoaderPath",
            skip_serializing_if = "Option::is_none"
        )]
        module_map_loader_path: Option<String>,
        /// Stable application root used for local sandbox template/session caches.
        #[serde(
            default,
            rename = "sandboxAppRoot",
            skip_serializing_if = "Option::is_none"
        )]
        sandbox_app_root: Option<String>,
        #[serde(
            default,
            rename = "durableReference",
            skip_serializing_if = "Option::is_none"
        )]
        durable_reference: Option<DurableReference>,
    },
}

impl RuntimeCompiledArtifactsSource {
    pub fn bundled() -> Self {
        Self::Bundled
    }

    pub fn disk(app_root: impl Into<String>) -> Self {
        Self::Disk {
            app_root: app_root.into(),
            module_map_loader_path: None,
            sandbox_app_root: None,
            durable_reference: None,
        }
    }

    /// The disk-backed app root when one exists.
    pub fn app_root(&self) -> Option<&str> {
        match self {
            Self::Bundled => None,
            Self::Disk { app_root, .. } => Some(app_root),
        }
    }

    /// The stable application root to use for local sandbox cache scope.
    pub fn sandbox_app_root(&self) -> Option<&str> {
        match self {
            Self::Bundled => None,
            Self::Disk {
                app_root,
                sandbox_app_root,
                ..
            } => Some(sandbox_app_root.as_deref().unwrap_or(app_root)),
        }
    }

    /// The stable cache key for one runtime artifact source.
    pub fn cache_key(&self) -> String {
        match self {
            Self::Bundled => "bundled".to_string(),
            Self::Disk {
                app_root,
                module_map_loader_path: Some(path),
                ..
            } => format!("disk:{app_root}:authored-source:{path}"),
            Self::Disk { app_root, .. } => format!("disk:{app_root}"),
        }
    }
}

/// A durable source record: the exact source, or a logical selector for the dev host's current
/// generation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum DurableCompiledArtifactsSource {
    Development(DevelopmentSelector),
    Source(RuntimeCompiledArtifactsSource),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DevelopmentSelector {
    pub kind: DevelopmentKind,
}

adam_protocol::literal_marker!(DevelopmentKind = "development");

/// Resolves the current development generation's source when a durable selector is resumed.
pub trait DevelopmentGenerationResolver: Send + Sync {
    fn current_source(&self) -> Option<RuntimeCompiledArtifactsSource>;
}

static DEVELOPMENT_GENERATION_RESOLVER: RwLock<Option<Arc<dyn DevelopmentGenerationResolver>>> =
    RwLock::new(None);

/// Installs the dev host's generation resolver.
pub fn install_development_generation_resolver(resolver: Arc<dyn DevelopmentGenerationResolver>) {
    *DEVELOPMENT_GENERATION_RESOLVER
        .write()
        .unwrap_or_else(|e| e.into_inner()) = Some(resolver);
}

/// Serializes a source for durable payloads.
pub fn serialize_durable_compiled_artifacts_source(
    source: &RuntimeCompiledArtifactsSource,
) -> DurableCompiledArtifactsSource {
    match source {
        RuntimeCompiledArtifactsSource::Disk {
            durable_reference: Some(DurableReference::DevelopmentGeneration),
            ..
        } => DurableCompiledArtifactsSource::Development(DevelopmentSelector {
            kind: DevelopmentKind,
        }),
        other => DurableCompiledArtifactsSource::Source(other.clone()),
    }
}

/// Resolves a durable source record back into a live source.
pub fn resolve_durable_compiled_artifacts_source(
    source: &DurableCompiledArtifactsSource,
) -> Result<RuntimeCompiledArtifactsSource, crate::BoxError> {
    match source {
        DurableCompiledArtifactsSource::Source(source) => Ok(source.clone()),
        DurableCompiledArtifactsSource::Development(_) => DEVELOPMENT_GENERATION_RESOLVER
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .and_then(|resolver| resolver.current_source())
            .ok_or_else(|| {
                "A development Workflow generation selector was resumed outside a generation-bound delivery.".into()
            }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Serializes access to the process-global [`DEVELOPMENT_GENERATION_RESOLVER`] across the
    /// tests below: they run on separate threads by default, and without this guard one test's
    /// `install`/`clear` window can be observed by another test's assertion.
    static RESOLVER_TEST_GUARD: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[test]
    fn cache_keys_and_durable_serialization() {
        let _guard = RESOLVER_TEST_GUARD
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        clear_development_generation_resolver();
        assert_eq!(
            RuntimeCompiledArtifactsSource::Bundled.cache_key(),
            "bundled"
        );
        let disk = RuntimeCompiledArtifactsSource::disk("/app");
        assert_eq!(disk.cache_key(), "disk:/app");
        assert_eq!(disk.sandbox_app_root(), Some("/app"));
        let json = serde_json::to_value(&disk).unwrap();
        assert_eq!(
            json,
            serde_json::json!({ "kind": "disk", "appRoot": "/app" })
        );
        let dev = RuntimeCompiledArtifactsSource::Disk {
            app_root: "/snap".into(),
            module_map_loader_path: Some("/pkg/loader.ts".into()),
            sandbox_app_root: Some("/app".into()),
            durable_reference: Some(DurableReference::DevelopmentGeneration),
        };
        assert_eq!(dev.cache_key(), "disk:/snap:authored-source:/pkg/loader.ts");
        let durable = serialize_durable_compiled_artifacts_source(&dev);
        assert_eq!(
            serde_json::to_value(&durable).unwrap(),
            serde_json::json!({ "kind": "development" })
        );
        assert!(resolve_durable_compiled_artifacts_source(&durable).is_err());
        let round: DurableCompiledArtifactsSource =
            serde_json::from_value(serde_json::json!({ "kind": "bundled" })).unwrap();
        assert_eq!(
            resolve_durable_compiled_artifacts_source(&round).unwrap(),
            RuntimeCompiledArtifactsSource::Bundled
        );
    }

    fn install_resolver_returning(source: RuntimeCompiledArtifactsSource) {
        struct Fixed(RuntimeCompiledArtifactsSource);
        impl DevelopmentGenerationResolver for Fixed {
            fn current_source(&self) -> Option<RuntimeCompiledArtifactsSource> {
                Some(self.0.clone())
            }
        }
        install_development_generation_resolver(Arc::new(Fixed(source)));
    }

    fn clear_development_generation_resolver() {
        *DEVELOPMENT_GENERATION_RESOLVER
            .write()
            .unwrap_or_else(|e| e.into_inner()) = None;
    }

    /// eve `runtime/durable-compiled-artifacts-source.test.ts`: "preserves deployed artifact
    /// sources"
    #[test]
    fn preserves_deployed_artifact_sources() {
        let source = RuntimeCompiledArtifactsSource::disk("/var/task/.eve/compile");
        assert_eq!(
            serialize_durable_compiled_artifacts_source(&source),
            DurableCompiledArtifactsSource::Source(source)
        );
    }

    /// eve `runtime/durable-compiled-artifacts-source.test.ts`: "persists a logical selector and
    /// resolves it from the admitted child generation"
    ///
    /// The development-generation resolver is process-global static state; `RESOLVER_TEST_GUARD`
    /// serializes this test against the others below that install or clear it.
    #[test]
    fn persists_a_logical_selector_and_resolves_it_from_the_admitted_child_generation() {
        let _guard = RESOLVER_TEST_GUARD
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let original = RuntimeCompiledArtifactsSource::Disk {
            app_root: "/app/.eve/dev-runtime/snapshots/generation-a/source/app".into(),
            module_map_loader_path: None,
            sandbox_app_root: None,
            durable_reference: Some(DurableReference::DevelopmentGeneration),
        };
        let admitted = RuntimeCompiledArtifactsSource::disk(
            "/app/.eve/dev-runtime/snapshots/generation-b/source/app",
        );
        let durable = serialize_durable_compiled_artifacts_source(&original);
        assert_eq!(
            serde_json::to_value(&durable).unwrap(),
            serde_json::json!({ "kind": "development" })
        );
        assert!(
            !serde_json::to_string(&durable)
                .unwrap()
                .contains("generation-a")
        );

        install_resolver_returning(admitted.clone());
        let resolved = resolve_durable_compiled_artifacts_source(&durable);
        clear_development_generation_resolver();
        assert_eq!(resolved.unwrap(), admitted);
    }

    /// eve `runtime/durable-compiled-artifacts-source.test.ts`: "stores untagged development
    /// sources verbatim and resolves them without delivery context"
    #[test]
    fn stores_untagged_development_sources_verbatim_and_resolves_them_without_delivery_context() {
        let source = RuntimeCompiledArtifactsSource::Disk {
            app_root: "/app/.eve/dev-runtime/snapshots/generation-a/source/app".into(),
            module_map_loader_path: Some("/pkg/loader.ts".into()),
            sandbox_app_root: Some("/app".into()),
            durable_reference: None,
        };
        let durable = serialize_durable_compiled_artifacts_source(&source);
        assert_eq!(
            durable,
            DurableCompiledArtifactsSource::Source(source.clone())
        );
        assert_eq!(
            resolve_durable_compiled_artifacts_source(&durable).unwrap(),
            source
        );
    }

    /// eve `runtime/durable-compiled-artifacts-source.test.ts`: "rejects resolving a logical
    /// selector outside a generation-bound delivery"
    #[test]
    fn rejects_resolving_a_logical_selector_outside_a_generation_bound_delivery() {
        let _guard = RESOLVER_TEST_GUARD
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let durable =
            serialize_durable_compiled_artifacts_source(&RuntimeCompiledArtifactsSource::Disk {
                app_root: "/app/.eve/dev-runtime/snapshots/g/source/app".into(),
                module_map_loader_path: None,
                sandbox_app_root: None,
                durable_reference: Some(DurableReference::DevelopmentGeneration),
            });
        clear_development_generation_resolver();
        let error = resolve_durable_compiled_artifacts_source(&durable).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("outside a generation-bound delivery"),
            "{error}"
        );
    }
}
