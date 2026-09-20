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
        /// Loads modules straight from authored source instead of the compiled module map
        /// (the dev host's authored-source loader).
        #[serde(
            default,
            rename = "authoredSource",
            skip_serializing_if = "std::ops::Not::not"
        )]
        authored_source: bool,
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
            authored_source: false,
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
                authored_source: true,
                ..
            } => format!("disk:{app_root}:authored-source"),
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

    #[test]
    fn cache_keys_and_durable_serialization() {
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
            authored_source: true,
            sandbox_app_root: Some("/app".into()),
            durable_reference: Some(DurableReference::DevelopmentGeneration),
        };
        assert_eq!(dev.cache_key(), "disk:/snap:authored-source");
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
}
