//! `Cargo.toml` dependency and `rust-version` patching (eve
//! `setup/scaffold/update/package-json.ts`, renamed: a scaffolded adam agent
//! is a cargo crate, so `package.json` becomes `Cargo.toml`, edited with
//! `toml_edit` so existing formatting and comments survive — the same
//! motivation `adam_registry::dependency_edit` documents for its own,
//! narrower `[dependencies]`-only merge. This module additionally patches
//! `[dev-dependencies]` and reconciles `rust-version`, so it does not reuse
//! that helper directly.
//!
//! eve's `scripts` patch field has no port: a scaffolded adam crate has no
//! package-manager-run script table to reconcile (`cargo run`/`cargo test`
//! need no per-project script entries the way `package.json`'s `scripts` do).

use std::collections::BTreeMap;
use std::path::Path;

use toml_edit::{DocumentMut, Item, Table};

use crate::toolchain::{
    RustToolchainOverride, RustToolchainReconciliation, reconcile_rust_version,
};
use crate::{SetupError, SetupResult};

/// A patch to apply to one `Cargo.toml`.
#[derive(Debug, Clone, Default)]
pub struct ManifestPatch {
    pub dependencies: Option<BTreeMap<String, String>>,
    pub dev_dependencies: Option<BTreeMap<String, String>>,
    /// `[dependencies]` entries whose values are TOML value source rather
    /// than a bare version (e.g. `{ version = "1", features = ["derive"] }`
    /// or `{ path = "..." }`), for dependencies a plain version string cannot
    /// express.
    pub dependency_values: Option<BTreeMap<String, String>>,
    /// `[build-dependencies]` entries, as TOML value source like
    /// [`Self::dependency_values`] (`build.rs` cannot see dev-dependencies,
    /// so `adam-build` must land here).
    pub build_dependency_values: Option<BTreeMap<String, String>>,
    /// adam's required Rust version (e.g. `"1.98"`). When the target's
    /// `rust-version` is absent or not confined to the scaffolded release, it
    /// is set to the pinned value. Existing values within range are left
    /// untouched.
    pub rust_version_requirement: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ManifestPatchResult {
    pub changed: bool,
    pub rust_version_override: Option<RustToolchainOverride>,
}

fn set_table_entries(
    document: &mut DocumentMut,
    table_name: &str,
    entries: &BTreeMap<String, String>,
) -> SetupResult<()> {
    let item = document
        .as_table_mut()
        .entry(table_name)
        .or_insert(Item::Table(Table::new()));
    let table = item
        .as_table_mut()
        .ok_or_else(|| SetupError::message(format!("[{table_name}] is not a table")))?;
    for (name, version) in entries {
        table[name.as_str()] = toml_edit::value(version.as_str());
    }
    Ok(())
}

/// Like [`set_table_entries`], but each value is TOML value source (a quoted
/// version, or an inline table).
fn set_table_value_entries(
    document: &mut DocumentMut,
    table_name: &str,
    entries: &BTreeMap<String, String>,
) -> SetupResult<()> {
    let item = document
        .as_table_mut()
        .entry(table_name)
        .or_insert(Item::Table(Table::new()));
    let table = item
        .as_table_mut()
        .ok_or_else(|| SetupError::message(format!("[{table_name}] is not a table")))?;
    for (name, source) in entries {
        let value: toml_edit::Value = source.parse().map_err(|error| {
            SetupError::message(format!(
                "invalid TOML value for {table_name}.{name}: {error}"
            ))
        })?;
        table[name.as_str()] = Item::Value(value);
    }
    Ok(())
}

/// The table holding `rust-version` and its existing value: a member crate's
/// own `[package]`, or — when there is no `[package]` at all (a workspace-only
/// root manifest) — `[workspace.package]`.
fn existing_rust_version(document: &DocumentMut) -> Option<(&'static str, Option<String>)> {
    if let Some(package) = document.get("package").and_then(Item::as_table) {
        return Some((
            "package",
            package
                .get("rust-version")
                .and_then(Item::as_str)
                .map(str::to_string),
        ));
    }
    if let Some(workspace) = document.get("workspace").and_then(Item::as_table) {
        let existing = workspace
            .get("package")
            .and_then(Item::as_table)
            .and_then(|package| package.get("rust-version"))
            .and_then(Item::as_str)
            .map(str::to_string);
        return Some(("workspace.package", existing));
    }
    None
}

fn set_rust_version(document: &mut DocumentMut, table_name: &str, next: &str) {
    match table_name {
        "package" => {
            let package = document
                .as_table_mut()
                .entry("package")
                .or_insert(Item::Table(Table::new()));
            if let Some(table) = package.as_table_mut() {
                table["rust-version"] = toml_edit::value(next);
            }
        }
        _ => {
            let workspace = document
                .as_table_mut()
                .entry("workspace")
                .or_insert(Item::Table(Table::new()));
            let Some(workspace) = workspace.as_table_mut() else {
                return;
            };
            let package = workspace
                .entry("package")
                .or_insert(Item::Table(Table::new()));
            if let Some(table) = package.as_table_mut() {
                table["rust-version"] = toml_edit::value(next);
            }
        }
    }
}

/// Patches `path` in place, preserving comments and formatting.
pub async fn patch_cargo_manifest(
    path: &Path,
    patch: &ManifestPatch,
) -> SetupResult<ManifestPatchResult> {
    let raw = tokio::fs::read_to_string(path)
        .await
        .map_err(|error| SetupError::io(format!("read {}", path.display()), error))?;
    let mut document: DocumentMut = raw.parse().map_err(|error: toml_edit::TomlError| {
        SetupError::message(format!("{}: {error}", path.display()))
    })?;
    let mut changed = false;
    let mut rust_version_override = None;

    if let Some(dependencies) = &patch.dependencies {
        set_table_entries(&mut document, "dependencies", dependencies)?;
        changed = true;
    }
    if let Some(dev_dependencies) = &patch.dev_dependencies {
        set_table_entries(&mut document, "dev-dependencies", dev_dependencies)?;
        changed = true;
    }
    if let Some(dependencies) = &patch.dependency_values {
        set_table_value_entries(&mut document, "dependencies", dependencies)?;
        changed = true;
    }
    if let Some(build_dependencies) = &patch.build_dependency_values {
        set_table_value_entries(&mut document, "build-dependencies", build_dependencies)?;
        changed = true;
    }
    if let Some(required) = &patch.rust_version_requirement
        && let Some((table_name, existing)) = existing_rust_version(&document)
    {
        let reconciliation = reconcile_rust_version(existing.as_deref(), required)?;
        match reconciliation {
            RustToolchainReconciliation::Unchanged => {}
            RustToolchainReconciliation::Added { next } => {
                set_rust_version(&mut document, table_name, &next);
                changed = true;
            }
            RustToolchainReconciliation::Overridden(override_value) => {
                set_rust_version(&mut document, table_name, &override_value.next);
                changed = true;
                rust_version_override = Some(override_value);
            }
        }
    }

    if changed {
        tokio::fs::write(path, document.to_string())
            .await
            .map_err(|error| SetupError::io(format!("write {}", path.display()), error))?;
    }
    Ok(ManifestPatchResult {
        changed,
        rust_version_override,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn write(dir: &tempfile::TempDir, content: &str) -> std::path::PathBuf {
        let path = dir.path().join("Cargo.toml");
        tokio::fs::write(&path, content).await.expect("seed");
        path
    }

    #[tokio::test]
    async fn adds_dependencies_and_preserves_formatting() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = write(
            &dir,
            "[package]\nname = \"x\"\n\n[dependencies]\n# keep me\nserde = \"1\"\n",
        )
        .await;
        let result = patch_cargo_manifest(
            &path,
            &ManifestPatch {
                dependencies: Some(BTreeMap::from([("tokio".to_string(), "1".to_string())])),
                ..ManifestPatch::default()
            },
        )
        .await
        .expect("patch");
        assert!(result.changed);
        let text = tokio::fs::read_to_string(&path).await.expect("read");
        assert!(text.contains("# keep me"));
        assert!(text.contains("tokio = \"1\""));
    }

    #[tokio::test]
    async fn adds_toml_valued_dependencies_and_build_dependencies() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = write(&dir, "[package]\nname = \"x\"\n").await;
        patch_cargo_manifest(
            &path,
            &ManifestPatch {
                dependency_values: Some(BTreeMap::from([(
                    "serde".to_string(),
                    "{ version = \"1\", features = [\"derive\"] }".to_string(),
                )])),
                build_dependency_values: Some(BTreeMap::from([(
                    "adam-build".to_string(),
                    "{ path = \"/adam/crates/adam-build\" }".to_string(),
                )])),
                ..ManifestPatch::default()
            },
        )
        .await
        .expect("patch");
        let text = tokio::fs::read_to_string(&path).await.expect("read");
        let parsed: toml::Value = toml::from_str(&text).expect("valid toml");
        assert_eq!(
            parsed["dependencies"]["serde"]["features"][0].as_str(),
            Some("derive")
        );
        assert_eq!(
            parsed["build-dependencies"]["adam-build"]["path"].as_str(),
            Some("/adam/crates/adam-build")
        );
    }

    #[tokio::test]
    async fn adds_a_dependencies_table_when_missing() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = write(&dir, "[package]\nname = \"x\"\n").await;
        patch_cargo_manifest(
            &path,
            &ManifestPatch {
                dev_dependencies: Some(BTreeMap::from([("tempfile".to_string(), "3".to_string())])),
                ..ManifestPatch::default()
            },
        )
        .await
        .expect("patch");
        let text = tokio::fs::read_to_string(&path).await.expect("read");
        assert!(text.contains("[dev-dependencies]"));
        assert!(text.contains("tempfile = \"3\""));
    }

    #[tokio::test]
    async fn adds_a_missing_rust_version_to_package() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = write(&dir, "[package]\nname = \"x\"\n").await;
        let result = patch_cargo_manifest(
            &path,
            &ManifestPatch {
                rust_version_requirement: Some("1.98".to_string()),
                ..ManifestPatch::default()
            },
        )
        .await
        .expect("patch");
        assert!(result.changed);
        assert!(result.rust_version_override.is_none());
        let text = tokio::fs::read_to_string(&path).await.expect("read");
        assert!(text.contains("rust-version = \"1.98\""));
    }

    #[tokio::test]
    async fn leaves_a_confined_rust_version_untouched() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = write(&dir, "[package]\nname = \"x\"\nrust-version = \"1.99\"\n").await;
        let result = patch_cargo_manifest(
            &path,
            &ManifestPatch {
                rust_version_requirement: Some("1.98".to_string()),
                ..ManifestPatch::default()
            },
        )
        .await
        .expect("patch");
        assert!(!result.changed);
        let text = tokio::fs::read_to_string(&path).await.expect("read");
        assert!(text.contains("rust-version = \"1.99\""));
    }

    #[tokio::test]
    async fn overrides_an_out_of_range_rust_version() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = write(&dir, "[package]\nname = \"x\"\nrust-version = \"1.70\"\n").await;
        let result = patch_cargo_manifest(
            &path,
            &ManifestPatch {
                rust_version_requirement: Some("1.98".to_string()),
                ..ManifestPatch::default()
            },
        )
        .await
        .expect("patch");
        let overridden = result.rust_version_override.expect("override");
        assert_eq!(overridden.previous, "1.70");
        assert_eq!(overridden.next, "1.98");
    }

    #[tokio::test]
    async fn patches_the_workspace_package_table_for_a_workspace_only_manifest() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = write(&dir, "[workspace]\nmembers = [\"crates/*\"]\n").await;
        patch_cargo_manifest(
            &path,
            &ManifestPatch {
                rust_version_requirement: Some("1.98".to_string()),
                ..ManifestPatch::default()
            },
        )
        .await
        .expect("patch");
        let text = tokio::fs::read_to_string(&path).await.expect("read");
        assert!(text.contains("[workspace.package]"));
        assert!(text.contains("rust-version = \"1.98\""));
    }
}
