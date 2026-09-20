//! Thin layer over `adam_definitions::extension::{ExtensionPackageRoots, parse_extension_package_roots}`
//! for reading/writing an extension crate's `[package.metadata.adam.extension]` producer contract
//! (eve's `internal/nitro/host/extension-build-config.ts`'s `tryReadExtensionBuildConfig` read
//! half, plus a write half eve has no equivalent of — eve's setup wizard codegens `package.json`
//! directly rather than through a shared writer).

pub use adam_definitions::extension::ExtensionPackageRoots;
use adam_discover::module_grammar::ModuleGrammar;
use adam_discover::package_manifest::PackageManifest;

use crate::error::ContractError;

/// Gets or inserts a subtable, returning a mutable reference to it.
fn ensure_subtable<'a>(
    table: &'a mut toml_edit::Table,
    key: &str,
) -> Result<&'a mut toml_edit::Table, ContractError> {
    if !table.contains_key(key) {
        table.insert(key, toml_edit::Item::Table(toml_edit::Table::new()));
    }
    table[key]
        .as_table_mut()
        .ok_or_else(|| ContractError::message(format!("`{key}` is not a table")))
}

/// Reads `[package.metadata.adam.extension]` from a `Cargo.toml` source string.
///
/// Reuses `adam_discover::package_manifest::PackageManifest`, which already parses TOML *or* JSON
/// manifests and exposes `extension_roots()` — `PackageManifest::parse` takes a manifest string
/// directly with no project-source/filesystem dependency, so this crate re-parses nothing itself.
pub fn read_extension_roots(
    cargo_toml_source: &str,
) -> Result<Option<ExtensionPackageRoots>, ContractError> {
    let manifest = PackageManifest::parse(&ModuleGrammar::rust(), cargo_toml_source)
        .map_err(ContractError::message)?;
    Ok(manifest.extension_roots())
}

/// Writes `[package.metadata.adam.extension]` `dist`/`source`/`externalDependencies` into a
/// `Cargo.toml` source string via `toml_edit`, preserving the rest of the document's formatting.
///
/// Key spelling note: `dist`/`source` match the fixture at
/// `crates/adam-discover/src/package_manifest.rs`'s doctest (around its `extension_roots` test),
/// which spells them lower-case, unprefixed. `externalDependencies` is spelled camelCase, NOT
/// kebab-case as Cargo.toml convention would suggest — `adam_definitions::extension::
/// parse_extension_package_roots` (which `PackageManifest::extension_roots()` calls) reads the
/// JSON pointer key `externalDependencies` literally, and `PackageManifest`'s TOML→JSON conversion
/// (`toml_to_json` in `package_manifest.rs`) does not case-convert table keys. Writing
/// `external-dependencies` here would silently fail to round-trip through `read_extension_roots`.
pub fn write_extension_roots(
    cargo_toml_source: &str,
    roots: &ExtensionPackageRoots,
) -> Result<String, ContractError> {
    let mut document: toml_edit::DocumentMut = cargo_toml_source.parse()?;
    // Chained `document["a"]["b"]["c"]` indexing does not auto-vivify missing intermediate
    // tables in toml_edit (each missing level reads back a non-inserted phantom `Item::None`), so
    // each level is created explicitly instead.
    let package = ensure_subtable(document.as_table_mut(), "package")?;
    let metadata = ensure_subtable(package, "metadata")?;
    let adam = ensure_subtable(metadata, "adam")?;
    let table = ensure_subtable(adam, "extension")?;
    table["dist"] = toml_edit::value(roots.dist.clone());
    match &roots.source {
        Some(source) => table["source"] = toml_edit::value(source.clone()),
        None => {
            table.remove("source");
        }
    }
    match &roots.external_dependencies {
        Some(dependencies) if !dependencies.is_empty() => {
            let mut array = toml_edit::Array::new();
            for dependency in dependencies {
                array.push(dependency.as_str());
            }
            table["externalDependencies"] = toml_edit::value(array);
        }
        _ => {
            table.remove("externalDependencies");
        }
    }
    Ok(document.to_string())
}

/// Validates that an extension package's roots are complete enough to run `extension build`:
/// `dist` non-empty, and `source` present and non-empty (`ExtensionPackageRoots.source`'s doc
/// comment in `adam-definitions`: "adam extension build requires `source`").
pub fn validate_extension_roots(roots: &ExtensionPackageRoots) -> Result<(), ContractError> {
    if roots.dist.is_empty() {
        return Err(ContractError::message(
            "[package.metadata.adam.extension] `dist` must not be empty.",
        ));
    }
    match &roots.source {
        Some(source) if !source.is_empty() => Ok(()),
        _ => Err(ContractError::message(
            "`[package.metadata.adam.extension]` is declared without `source`. Building an extension requires the authoring root; add `source` to Cargo.toml.",
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_roots_through_write_and_read() {
        let source = "[package]\nname = \"acme-crm\"\n\n[dependencies]\nadam = \"0.1\"\n";
        let roots = ExtensionPackageRoots {
            source: Some("extension".to_string()),
            dist: "dist/extension".to_string(),
            external_dependencies: Some(vec!["sharp".to_string()]),
        };
        let updated = write_extension_roots(source, &roots).unwrap();
        let read_back = read_extension_roots(&updated).unwrap().unwrap();
        assert_eq!(read_back, roots);
    }

    #[test]
    fn matches_the_package_manifest_fixture_key_spelling() {
        let source = "[package]\nname = \"acme-crm\"\n";
        let roots = ExtensionPackageRoots {
            source: Some("extension".to_string()),
            dist: "dist/extension".to_string(),
            external_dependencies: None,
        };
        let updated = write_extension_roots(source, &roots).unwrap();
        assert!(updated.contains("[package.metadata.adam.extension]"));
        assert!(updated.contains("dist = \"dist/extension\""));
        assert!(updated.contains("source = \"extension\""));
    }

    #[test]
    fn validates_completeness() {
        assert!(
            validate_extension_roots(&ExtensionPackageRoots {
                source: None,
                dist: "dist".to_string(),
                external_dependencies: None,
            })
            .is_err()
        );
        assert!(
            validate_extension_roots(&ExtensionPackageRoots {
                source: Some("extension".to_string()),
                dist: String::new(),
                external_dependencies: None,
            })
            .is_err()
        );
        assert!(
            validate_extension_roots(&ExtensionPackageRoots {
                source: Some("extension".to_string()),
                dist: "dist".to_string(),
                external_dependencies: None,
            })
            .is_ok()
        );
    }
}
