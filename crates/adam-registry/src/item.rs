//! The registry item manifest schema.
//!
//! No direct eve file: eve imports this shape from the external `shadcn-registry` npm package
//! (`#compiled/shadcn-registry/index.js`), not from `packages/eve/src`. This is based on the
//! documented shadcn `registry-item.json` schema plus the concrete fields eve's own code touches:
//! `registry-install-transaction.ts` reads `item.files[].target`; `registry-metadata.ts`'s
//! `RegistryPresentationManifestSchema` reads `title`, `description`, `dependencies`,
//! `files[].target`.

use serde::{Deserialize, Serialize};

/// One file a registry item installs.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RegistryItemFile {
    /// Path of the file as shipped by the registry (informational; `target` is where it lands).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    /// Inline file content, when the registry embeds it directly in the manifest.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content: Option<String>,
    /// App-root-relative path the file is written to.
    pub target: String,
    /// shadcn-style file kind (`registry:tool`, `registry:file`, ...).
    #[serde(rename = "type", default, skip_serializing_if = "Option::is_none")]
    pub file_type: Option<String>,
}

/// A registry item manifest, as returned by `GET <registry>/<item>.json`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RegistryItem {
    pub name: String,
    /// shadcn's item kind (`registry:item`, `registry:tool`, `registry:channel`, ...). Kept as a
    /// plain string since eve's set of kinds is open-ended.
    #[serde(rename = "type")]
    pub item_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Crate dependencies, adam's analog of npm `dependencies`: cargo-style `"crate"` or
    /// `"crate@version"` strings, parsed by [`crate::dependency_edit::DependencySpec`].
    #[serde(default)]
    pub dependencies: Vec<String>,
    /// Other registry item addresses this item depends on, resolved transitively by
    /// [`crate::add::add_item`].
    #[serde(default)]
    pub registry_dependencies: Vec<String>,
    #[serde(default)]
    pub files: Vec<RegistryItemFile>,
    /// Environment variables the installed files read (shadcn `envVars`: name to example value;
    /// eve's items leave every value empty). Surfaced as [`crate::add::AddOutcome::env_vars`] and
    /// by the self-modification agent's registry search.
    #[serde(default, skip_serializing_if = "indexmap::IndexMap::is_empty")]
    pub env_vars: indexmap::IndexMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub docs: Option<String>,
    /// Raw passthrough of the `meta` object. `meta.adam` is adam-owned metadata parsed by
    /// [`crate::metadata`]; any other vendor `meta.*` keys are preserved losslessly on round-trip.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<serde_json::Value>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_unknown_meta_keys() {
        let raw = serde_json::json!({
            "name": "billing-refund",
            "type": "registry:tool",
            "files": [{"target": "tools/billing_refund.rs"}],
            "meta": {"adam": {"docs": "/docs/x"}, "vendor": {"whatever": true}}
        });
        let item: RegistryItem = serde_json::from_value(raw.clone()).unwrap();
        let round_tripped = serde_json::to_value(&item).unwrap();
        assert_eq!(round_tripped["meta"], raw["meta"]);
        assert_eq!(item.files[0].target, "tools/billing_refund.rs");
    }
}
