use std::path::{Path, PathBuf};

use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub payload: String,
}

/// Walks up from `start` looking for a `Cargo.lock` — the Rust analog of eve's `gizmo_layout.ts`
/// using Node's `createRequire(...).resolve("zod")` to locate an external dependency's installed
/// directory: `Cargo.lock` is the resolved-dependency-graph "sibling asset" that sits beside a
/// crate's `Cargo.toml`, the same role eve's `node_modules/zod/package.json` plays beside the
/// importing package.
fn find_cargo_lock(start: &Path) -> Option<PathBuf> {
    let mut dir = Some(start);
    while let Some(candidate_dir) = dir {
        let candidate = candidate_dir.join("Cargo.lock");
        if candidate.is_file() {
            return Some(candidate);
        }
        dir = candidate_dir.parent();
    }
    None
}

/// Port of eve's `gizmo_layout` tool (`gizmo-extension/extension/tools/gizmo_layout.ts`): reads
/// deterministic metadata from an external package's sibling asset.
///
/// eve's version resolves `zod` (gizmo-extension's real npm dependency, declared under
/// `eve.extension.externalDependencies`) via `require.resolve` and reads
/// `<dirname(entryPath)>/package.json` for its `name`/`version`. `schemars` plays the identical
/// role here — it's gizmo-extension's real dependency (declared under this crate's
/// `[package.metadata.adam.extension] externalDependencies`, see `Cargo.toml`), used for every
/// tool's input/output JSON schema exactly as eve's tools use `zod`. Its resolved name/version is
/// read back out of `Cargo.lock`, the workspace's own "sibling asset" recording exactly what
/// version of each dependency was actually resolved.
#[adam::tool]
pub async fn gizmo_layout(_input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let lock_path = find_cargo_lock(manifest_dir).ok_or_else(|| {
        anyhow::anyhow!(
            "gizmo_layout: could not locate Cargo.lock walking up from {}",
            manifest_dir.display()
        )
    })?;
    let lock_contents = std::fs::read_to_string(&lock_path)?;
    let lock: toml::Value = lock_contents.parse()?;
    let packages = lock
        .get("package")
        .and_then(toml::Value::as_array)
        .ok_or_else(|| anyhow::anyhow!("gizmo_layout: {} has no [[package]] entries", lock_path.display()))?;
    let entry = packages
        .iter()
        .find(|package| package.get("name").and_then(toml::Value::as_str) == Some("schemars"))
        .ok_or_else(|| anyhow::anyhow!("gizmo_layout: schemars not found in {}", lock_path.display()))?;
    let name = entry
        .get("name")
        .and_then(toml::Value::as_str)
        .unwrap_or("schemars");
    let version = entry
        .get("version")
        .and_then(toml::Value::as_str)
        .ok_or_else(|| anyhow::anyhow!("gizmo_layout: schemars entry in {} has no version", lock_path.display()))?;
    Ok(Output {
        payload: format!("{name}@{version}"),
    })
}
