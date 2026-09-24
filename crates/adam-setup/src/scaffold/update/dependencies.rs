//! Ensuring runtime dependencies on an existing crate (eve
//! `setup/scaffold/update/dependencies.ts`, tests ported from
//! `setup/scaffold/update/dependencies.integration.test.ts`).

use std::collections::BTreeMap;
use std::path::Path;

use toml_edit::{DocumentMut, Item};

use super::manifest::{ManifestPatch, patch_cargo_manifest};
use crate::SetupResult;
use crate::path_exists::path_exists;

/// Options for [`ensure_package_dependencies`].
pub struct EnsurePackageDependenciesOptions<'a> {
    pub dependencies: &'a BTreeMap<String, String>,
    pub project_root: &'a Path,
}

/// One `Cargo.toml` this call added or updated dependencies in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackageDependencyMutation {
    pub dependencies: Vec<String>,
    pub path: std::path::PathBuf,
}

fn declared_version(document: &DocumentMut, name: &str) -> Option<String> {
    document
        .get("dependencies")
        .and_then(Item::as_table)
        .and_then(|table| table.get(name))
        .and_then(Item::as_str)
        .map(str::to_string)
}

/// Adds missing or outdated runtime dependencies to an existing `Cargo.toml`.
/// Returns no mutation when the manifest is missing (matches eve's ENOENT
/// short-circuit) or every requested dependency already matches.
pub async fn ensure_package_dependencies(
    options: EnsurePackageDependenciesOptions<'_>,
) -> SetupResult<Vec<PackageDependencyMutation>> {
    let manifest_path = options.project_root.join("Cargo.toml");
    if !path_exists(&manifest_path).await {
        return Ok(Vec::new());
    }
    let raw = tokio::fs::read_to_string(&manifest_path)
        .await
        .map_err(|error| {
            crate::SetupError::io(format!("read {}", manifest_path.display()), error)
        })?;
    let document: DocumentMut = raw
        .parse()
        .map_err(|error: toml_edit::TomlError| crate::SetupError::message(error.to_string()))?;

    let missing: BTreeMap<String, String> = options
        .dependencies
        .iter()
        .filter(|(name, version)| {
            declared_version(&document, name).as_deref() != Some(version.as_str())
        })
        .map(|(name, version)| (name.clone(), version.clone()))
        .collect();
    if missing.is_empty() {
        return Ok(Vec::new());
    }

    patch_cargo_manifest(
        &manifest_path,
        &ManifestPatch {
            dependencies: Some(missing.clone()),
            ..ManifestPatch::default()
        },
    )
    .await?;

    Ok(vec![PackageDependencyMutation {
        dependencies: missing.into_keys().collect(),
        path: manifest_path,
    }])
}

#[cfg(test)]
mod tests {
    use super::*;

    /// eve: "adds only missing or outdated runtime dependencies".
    #[tokio::test]
    async fn adds_a_missing_dependency() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(dir.path().join("Cargo.toml"), "[package]\nname = \"x\"\n").expect("seed");
        let deps = BTreeMap::from([("serde".to_string(), "1".to_string())]);
        let mutations = ensure_package_dependencies(EnsurePackageDependenciesOptions {
            dependencies: &deps,
            project_root: dir.path(),
        })
        .await
        .expect("ensure");
        assert_eq!(mutations.len(), 1);
        assert_eq!(mutations[0].dependencies, vec!["serde".to_string()]);
    }

    /// eve: "does not report a mutation when dependencies already match".
    #[tokio::test]
    async fn leaves_an_already_matching_dependency_alone() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(
            dir.path().join("Cargo.toml"),
            "[package]\nname = \"x\"\n\n[dependencies]\nserde = \"1\"\n",
        )
        .expect("seed");
        let deps = BTreeMap::from([("serde".to_string(), "1".to_string())]);
        let mutations = ensure_package_dependencies(EnsurePackageDependenciesOptions {
            dependencies: &deps,
            project_root: dir.path(),
        })
        .await
        .expect("ensure");
        assert!(mutations.is_empty());
    }

    /// adam-authored (eve's `package.json` has no missing-manifest case; a
    /// scaffolded crate always has a `Cargo.toml`).
    #[tokio::test]
    async fn returns_nothing_for_a_missing_manifest() {
        let dir = tempfile::tempdir().expect("tempdir");
        let deps = BTreeMap::from([("serde".to_string(), "1".to_string())]);
        let mutations = ensure_package_dependencies(EnsurePackageDependenciesOptions {
            dependencies: &deps,
            project_root: dir.path(),
        })
        .await
        .expect("ensure");
        assert!(mutations.is_empty());
    }
}
