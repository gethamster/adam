//! Port of `internal/nitro/host/build-extension.ts`'s `buildExtensionPackage`/
//! `runExtensionBuildCommand`: the producer that writes an extension distribution's
//! `_manifest.json` compatibility manifest.
//!
//! Unlike eve, no source transformation/transpilation step runs here: Rust compiles directly from
//! `source` through the normal cargo dependency graph and the `mount!`/`extension!` macros +
//! `adam-build`'s build script (already implemented — see the crate's ground truth). `dist` exists
//! only to carry `_manifest.json` for fast pre-compile compatibility checks, exactly what
//! `adam_discover::extensions::locate_extension_mount` already reads.
//!
//! File name note: this module is `build_extension.rs`, not `build.rs` — the latter has special
//! Cargo meaning (a build script) that would collide with this crate's own consumers.

use std::path::{Path, PathBuf};

use adam_discover::diagnostics::DiscoverDiagnosticSeverity;
use adam_discover::discover_agent::{DiscoverAgentInput, DiscoverRole, discover_agent};
use adam_discover::extension_compatibility::{
    EXTENSION_COMPATIBILITY_MANIFEST_FILENAME, EXTENSION_COMPATIBILITY_MANIFEST_FORMAT_VERSION,
    EXTENSION_COMPATIBILITY_MANIFEST_KIND, EXTENSION_DISTRIBUTION_CONTRACT_MAJOR,
    ExtensionCompatibilityBuild, ExtensionCompatibilityManifest,
    parse_extension_compatibility_manifest, serialize_extension_compatibility_manifest,
};
use adam_discover::module_grammar::ModuleGrammar;
use adam_discover::named_source_directory::read_sorted_directory_entries;
use adam_discover::package_manifest::PackageManifest;
use adam_discover::project_source::DiskProjectSource;

use crate::contract::{read_extension_roots, validate_extension_roots};
use crate::error::BuildExtensionError;

/// A discovery-manifest file name reserved at the extension source root: mirrors eve's
/// `discover/grammar.ts` `"extension"` flat-module slot name.
const EXTENSION_DECLARATION_SLOT: &str = "extension";
/// Human-inspection copy of the discovery manifest, written alongside `_manifest.json`
/// (eve has no equivalent — its dist tree is agent-shaped runnable source, which already serves
/// as human-inspectable output; adam's dist tree carries only compatibility metadata, so this
/// crate emits one more file to satisfy the "compiled contribution manifest" deliverable).
const DISCOVERY_MANIFEST_FILENAME: &str = "discovery-manifest.json";

/// Result of [`build_extension`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BuildExtensionOutcome {
    pub dist_root: PathBuf,
    pub built_with_adam: String,
    pub contract_major: u64,
    pub package_name: String,
}

/// Builds `crate_root` as an adam extension, tagging the compatibility manifest with this crate's
/// own `CARGO_PKG_VERSION` as a sane default `built_with_eve`/`builtWithEve` value. Use
/// [`build_extension_with`] to stamp the actual host adam application version instead.
pub fn build_extension(crate_root: &Path) -> Result<BuildExtensionOutcome, BuildExtensionError> {
    build_extension_with(crate_root, env!("CARGO_PKG_VERSION"))
}

/// [`build_extension`] with an explicit host adam version to stamp into the compatibility
/// manifest's `builtWithEve` field (eve: `resolveInstalledPackageInfo().version`).
pub fn build_extension_with(
    crate_root: &Path,
    built_with_adam_version: &str,
) -> Result<BuildExtensionOutcome, BuildExtensionError> {
    let cargo_toml_path = crate_root.join("Cargo.toml");
    let cargo_toml_source = std::fs::read_to_string(&cargo_toml_path)?;
    let grammar = ModuleGrammar::rust();
    let package = PackageManifest::parse(&grammar, &cargo_toml_source)
        .map_err(BuildExtensionError::message)?;
    let package_name = package
        .name()
        .filter(|name| !name.is_empty())
        .unwrap_or("extension")
        .to_string();

    let roots = read_extension_roots(&cargo_toml_source)?.ok_or_else(|| {
        BuildExtensionError::message(
            "This package is not an adam extension. Add `[package.metadata.adam.extension]` with `source` and `dist` to Cargo.toml, or run `adam build` for an agent app.",
        )
    })?;
    validate_extension_roots(&roots)?;
    // `validate_extension_roots` guarantees `source` is `Some` and non-empty.
    let source_root = crate_root.join(roots.source.as_deref().expect("validated"));
    let dist_root = crate_root.join(&roots.dist);

    let source = DiskProjectSource;
    let source_root_text = source_root.to_string_lossy().into_owned();
    let crate_root_text = crate_root.to_string_lossy().into_owned();
    let result = discover_agent(
        DiscoverAgentInput::new(&source_root_text, &crate_root_text)
            .source(&source)
            .grammar(&grammar)
            .role(DiscoverRole::Extension),
    )
    .map_err(|error| BuildExtensionError::message(error.to_string()))?;

    let errors: Vec<&str> = result
        .diagnostics
        .iter()
        .filter(|diagnostic| diagnostic.severity == DiscoverDiagnosticSeverity::Error)
        .map(|diagnostic| diagnostic.message.as_str())
        .collect();
    if !errors.is_empty() {
        let formatted = errors
            .iter()
            .map(|message| format!("  - {message}"))
            .collect::<Vec<_>>()
            .join("\n");
        return Err(BuildExtensionError::message(format!(
            "Cannot build extension \"{package_name}\":\n{formatted}"
        )));
    }

    let root_entries = read_sorted_directory_entries(&source, &source_root_text)
        .map_err(|error| BuildExtensionError::message(error.to_string()))?;
    let declaration = adam_discover::grammar::discover_flat_module_source(
        &grammar,
        &root_entries,
        &source_root_text,
        EXTENSION_DECLARATION_SLOT,
        None,
    );
    if declaration.module.is_none() {
        return Err(BuildExtensionError::message(format!(
            "Cannot build extension \"{package_name}\": its source root \"{source_root_text}\" is missing an \"extension.rs\" declaration."
        )));
    }

    let manifest = ExtensionCompatibilityManifest {
        kind: EXTENSION_COMPATIBILITY_MANIFEST_KIND.to_string(),
        format_version: EXTENSION_COMPATIBILITY_MANIFEST_FORMAT_VERSION,
        built_with_eve: built_with_adam_version.to_string(),
        contract_major: EXTENSION_DISTRIBUTION_CONTRACT_MAJOR,
        build: roots
            .external_dependencies
            .filter(|dependencies| !dependencies.is_empty())
            .map(|external_dependencies| ExtensionCompatibilityBuild {
                external_dependencies,
            }),
    };

    let serialized = serialize_extension_compatibility_manifest(&manifest);
    parse_extension_compatibility_manifest(&serialized, "generated _manifest.json")
        .map_err(|error| BuildExtensionError::message(error.to_string()))?;

    // Mirror the discoverable module tree (`extension.rs`, `instructions.md`, `tools/*.rs`, ...)
    // from `source` into `dist`: unlike eve, there is no transpile/bundle step to produce a
    // distinct built artifact, so "building" a Rust extension distribution means relocating its
    // already-final source next to the compatibility manifest. This is required, not cosmetic —
    // `adam_discover::extensions::locate_extension_mount` walks `dist` with the same
    // `discover_agent_with` used here, expecting to find real module files there when a consuming
    // agent resolves its own `extensions/<ns>.rs` mount; a `dist` holding only the two manifest
    // files below cannot satisfy that walk.
    copy_source_tree(&source_root, &dist_root)?;

    atomic_write(
        &dist_root.join(EXTENSION_COMPATIBILITY_MANIFEST_FILENAME),
        serialized.as_bytes(),
    )?;
    let discovery_json = serde_json::to_string_pretty(&result.manifest)?;
    atomic_write(
        &dist_root.join(DISCOVERY_MANIFEST_FILENAME),
        format!("{discovery_json}\n").as_bytes(),
    )?;

    Ok(BuildExtensionOutcome {
        dist_root,
        built_with_adam: built_with_adam_version.into(),
        contract_major: EXTENSION_DISTRIBUTION_CONTRACT_MAJOR,
        package_name,
    })
}

/// Recursively mirrors `source_root` into `dist_root` (files only; empty directories are not
/// created since discovery never needs one). Overwrites any file already at the destination path,
/// so re-running `build_extension` refreshes a stale `dist` in place.
fn copy_source_tree(source_root: &Path, dist_root: &Path) -> std::io::Result<()> {
    if !source_root.is_dir() {
        return Ok(());
    }
    // `source` and `dist` may be configured to the same directory (a package with no separate
    // authored source root — see e.g. `e2e/fixtures/js-only-extension`'s Cargo.toml). Detect that
    // case up front: `std::fs::copy` truncates its destination before reading the source, so
    // copying a file onto itself silently zeroes it.
    let source_canonical = source_root.canonicalize();
    let dist_canonical = dist_root.canonicalize();
    if let (Ok(source_canonical), Ok(dist_canonical)) = (&source_canonical, &dist_canonical)
        && source_canonical == dist_canonical
    {
        return Ok(());
    }

    for entry in std::fs::read_dir(source_root)? {
        let entry = entry?;
        let file_type = entry.file_type()?;
        let dest = dist_root.join(entry.file_name());
        if file_type.is_dir() {
            std::fs::create_dir_all(&dest)?;
            copy_source_tree(&entry.path(), &dest)?;
        } else if file_type.is_file() {
            if let Some(parent) = dest.parent() {
                std::fs::create_dir_all(parent)?;
            }
            std::fs::copy(entry.path(), &dest)?;
        }
    }
    Ok(())
}

/// Write-new-then-rename-into-place: simple atomicity (a partial write never corrupts prior good
/// output), not eve's full temp-transaction-root dance (`mkdtemp` + rename-swap of the whole
/// staged output tree). Acceptable for adam-extension's much smaller "write one or two small JSON
/// files" case; noted as a deliberate simplification.
///
/// Leaves an identical file untouched. `build_extension` runs from build scripts that watch the
/// directory it writes into, so rewriting unchanged bytes made every `cargo build` rerun the
/// script and recompile the crate and its dependents.
fn atomic_write(path: &Path, contents: &[u8]) -> std::io::Result<()> {
    if std::fs::read(path).is_ok_and(|existing| existing == contents) {
        return Ok(());
    }
    let tmp_path = path.with_extension("tmp");
    std::fs::write(&tmp_path, contents)?;
    std::fs::rename(&tmp_path, path)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write(path: &Path, contents: &str) {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(path, contents).unwrap();
    }

    #[test]
    fn builds_a_minimal_extension_and_writes_the_compatibility_manifest() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write(
            &root.join("Cargo.toml"),
            "[package]\nname = \"acme-crm\"\nversion = \"0.1.0\"\nedition = \"2024\"\nlinks = \"acme_crm\"\n\n[package.metadata.adam.extension]\nsource = \"extension\"\ndist = \"dist/extension\"\n",
        );
        write(
            &root.join("extension/extension.rs"),
            "adam::extension!();\n",
        );
        write(
            &root.join("extension/tools/search.rs"),
            "adam::tool!(fn search() {})\n",
        );

        let outcome = build_extension(root).unwrap();
        assert_eq!(outcome.dist_root, root.join("dist/extension"));
        assert_eq!(outcome.built_with_adam, env!("CARGO_PKG_VERSION"));
        assert_eq!(
            outcome.contract_major,
            EXTENSION_DISTRIBUTION_CONTRACT_MAJOR
        );

        let manifest_path = outcome.dist_root.join("_manifest.json");
        let manifest_text = std::fs::read_to_string(&manifest_path).unwrap();
        assert!(manifest_text.contains("\"kind\": \"eve-extension\""));
        let produced =
            parse_extension_compatibility_manifest(&manifest_text, "_manifest.json").unwrap();
        assert_eq!(produced.built_with_eve, env!("CARGO_PKG_VERSION"));
        assert_eq!(
            produced.contract_major,
            EXTENSION_DISTRIBUTION_CONTRACT_MAJOR
        );
        let older = build_extension_with(root, "0.1.0").unwrap();
        let older_text = std::fs::read_to_string(older.dist_root.join("_manifest.json")).unwrap();
        let distribution =
            parse_extension_compatibility_manifest(&older_text, "_manifest.json").unwrap();
        assert_eq!(
            adam_discover::extension_compatibility::check_extension_version_compatibility(
                &distribution,
                env!("CARGO_PKG_VERSION"),
                &[EXTENSION_DISTRIBUTION_CONTRACT_MAJOR]
            ),
            None
        );
        assert!(build_extension_with(root, "not-a-version").is_err());
        assert_eq!(
            std::fs::read_to_string(&manifest_path).unwrap(),
            older_text,
            "invalid producer must not clobber a valid distribution"
        );
        assert!(outcome.dist_root.join("discovery-manifest.json").exists());
    }

    #[test]
    fn mirrors_the_discoverable_source_tree_into_dist() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write(
            &root.join("Cargo.toml"),
            "[package]\nname = \"acme-crm\"\nversion = \"0.1.0\"\nedition = \"2024\"\nlinks = \"acme_crm\"\n\n[package.metadata.adam.extension]\nsource = \"extension\"\ndist = \"dist/extension\"\n",
        );
        write(
            &root.join("extension/extension.rs"),
            "adam::extension!();\n",
        );
        write(
            &root.join("extension/instructions.md"),
            "Instructions token.\n",
        );
        write(
            &root.join("extension/tools/search.rs"),
            "adam::tool!(fn search() {})\n",
        );

        let outcome = build_extension(root).unwrap();

        // A consumer's own discovery walk (`locate_extension_mount`) reads real module files from
        // `dist`, not just the two manifest files, so `build_extension` must have copied them.
        assert_eq!(
            std::fs::read_to_string(outcome.dist_root.join("extension.rs")).unwrap(),
            "adam::extension!();\n"
        );
        assert_eq!(
            std::fs::read_to_string(outcome.dist_root.join("instructions.md")).unwrap(),
            "Instructions token.\n"
        );
        assert_eq!(
            std::fs::read_to_string(outcome.dist_root.join("tools/search.rs")).unwrap(),
            "adam::tool!(fn search() {})\n"
        );
        // The manifests still land alongside the mirrored source.
        assert!(outcome.dist_root.join("_manifest.json").exists());
        assert!(outcome.dist_root.join("discovery-manifest.json").exists());
    }

    /// A package with no separate authored source root points `source` and `dist` at the same
    /// directory (e.g. `e2e/fixtures/js-only-extension`'s Cargo.toml). `std::fs::copy` truncates
    /// its destination before reading the source, so a naive mirror step copying a file onto
    /// itself would silently zero it out; `copy_source_tree` must detect and skip that case.
    #[test]
    fn tolerates_source_and_dist_being_the_same_directory() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write(
            &root.join("Cargo.toml"),
            "[package]\nname = \"acme-crm\"\nversion = \"0.1.0\"\nedition = \"2024\"\nlinks = \"acme_crm\"\n\n[package.metadata.adam.extension]\nsource = \"dist/extension\"\ndist = \"dist/extension\"\n",
        );
        write(
            &root.join("dist/extension/extension.rs"),
            "adam::extension!();\n",
        );
        write(
            &root.join("dist/extension/tools/search.rs"),
            "adam::tool!(fn search() {})\n",
        );

        let outcome = build_extension(root).unwrap();

        assert_eq!(
            std::fs::read_to_string(outcome.dist_root.join("extension.rs")).unwrap(),
            "adam::extension!();\n"
        );
        assert_eq!(
            std::fs::read_to_string(outcome.dist_root.join("tools/search.rs")).unwrap(),
            "adam::tool!(fn search() {})\n"
        );
        assert!(outcome.dist_root.join("_manifest.json").exists());
    }

    #[test]
    fn fails_when_the_package_declares_no_extension_contract() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write(&root.join("Cargo.toml"), "[package]\nname = \"acme-crm\"\n");
        let error = build_extension(root).unwrap_err();
        assert!(error.to_string().contains("is not an adam extension"));
    }

    #[test]
    fn fails_when_the_declaration_file_is_missing() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write(
            &root.join("Cargo.toml"),
            "[package]\nname = \"acme-crm\"\n[package.metadata.adam.extension]\nsource = \"extension\"\ndist = \"dist/extension\"\n",
        );
        std::fs::create_dir_all(root.join("extension")).unwrap();
        let error = build_extension(root).unwrap_err();
        assert!(error.to_string().contains("extension.rs"));
    }

    #[test]
    fn atomic_write_leaves_identical_contents_untouched() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("_manifest.json");
        atomic_write(&path, b"{}\n").unwrap();
        let before = std::fs::metadata(&path).unwrap().modified().unwrap();
        std::thread::sleep(std::time::Duration::from_millis(20));
        atomic_write(&path, b"{}\n").unwrap();
        assert_eq!(
            std::fs::metadata(&path).unwrap().modified().unwrap(),
            before
        );
        atomic_write(&path, b"[]\n").unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"[]\n");
    }
}
