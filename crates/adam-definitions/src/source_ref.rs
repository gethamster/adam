//! Source references shared by manifests, compiler artifacts and runtime loaders (`shared/source-ref.ts`).

use serde::{Deserialize, Serialize};

adam_protocol::literal_marker!(MarkdownSourceKind = "markdown");
adam_protocol::literal_marker!(ModuleSourceKind = "module");
adam_protocol::literal_marker!(SkillPackageSourceKind = "skill-package");

/// Shared source ref base.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SourceRef {
    /// Stable source id used across manifests, compiler artifacts, and runtime loaders.
    pub source_id: String,
    /// Agent-root-relative logical path for the authored source.
    pub logical_path: String,
}

/// Source ref of kind `markdown`, carrying the lowered definition.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MarkdownSourceRef<T> {
    pub source_id: String,
    pub logical_path: String,
    pub source_kind: MarkdownSourceKind,
    pub definition: T,
}

/// Source ref of kind `module`.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModuleSourceRef {
    pub source_id: String,
    pub logical_path: String,
    pub source_kind: ModuleSourceKind,
    /// Optional module export name. Omitted values default to the module's default export.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub export_name: Option<String>,
}

impl ModuleSourceRef {
    pub fn new(source_id: impl Into<String>, logical_path: impl Into<String>) -> Self {
        Self {
            source_id: source_id.into(),
            logical_path: logical_path.into(),
            source_kind: ModuleSourceKind,
            export_name: None,
        }
    }
}

/// Source ref of kind `skill-package`.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SkillPackageSourceRef {
    pub source_id: String,
    pub logical_path: String,
    pub source_kind: SkillPackageSourceKind,
    pub skill_id: String,
    pub skill_file_path: String,
    pub root_path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assets_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub references_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scripts_path: Option<String>,
}
