//! Locating mounted extension packages (`discover/extensions.ts`).

use std::sync::LazyLock;

use regex::Regex;

use crate::context::DiscoverContext;
use crate::diagnostics::{DiscoverDiagnostic, create_discover_error_diagnostic};
use crate::error::DiscoverResult;
use crate::extension_compatibility::{
    EXTENSION_COMPATIBILITY_MANIFEST_FILENAME, ExtensionManifestError,
    ExtensionVersionIncompatibility, SUPPORTED_EXTENSION_DISTRIBUTION_CONTRACT_MAJORS,
    check_extension_version_compatibility, parse_extension_compatibility_manifest,
};
use crate::extension_specifier::parse_extension_mount_specifier;
use crate::manifest::ExtensionSourceRef;
use crate::module_grammar::{ModuleGrammar, PackageLayout};
use crate::package_manifest::PackageManifest;
use crate::path;
use crate::project_source::ProjectSourceEntryKind;

/// Emitted when a mount file cannot be resolved to an extension package.
pub const DISCOVER_EXTENSION_MOUNT_UNRESOLVED: &str = "discover/extension-mount-unresolved";
/// Emitted when one namespace is claimed by both a file mount and a directory mount.
pub const DISCOVER_EXTENSION_MOUNT_AMBIGUOUS: &str = "discover/extension-mount-ambiguous";
/// Emitted when a directory mount is missing its required `extension.<ext>` declaration.
pub const DISCOVER_EXTENSION_MOUNT_MISSING_DECLARATION: &str =
    "discover/extension-mount-missing-declaration";
/// Emitted when nested mount ancestry is cyclic or exceeds the supported depth.
pub const DISCOVER_EXTENSION_MOUNT_CYCLE: &str = "discover/extension-mount-cycle";
/// Legacy diagnostic identifier retained for source compatibility; nested mounts are supported.
pub const DISCOVER_EXTENSION_NESTED_MOUNT_UNSUPPORTED: &str =
    "discover/extension-nested-mount-unsupported";
/// Emitted when a resolved package is not a valid extension.
pub const DISCOVER_EXTENSION_PACKAGE_INVALID: &str = "discover/extension-package-invalid";
/// Emitted when an extension distribution's compatibility manifest is missing or malformed.
pub const DISCOVER_EXTENSION_COMPATIBILITY_INVALID: &str =
    "discover/extension-compatibility-invalid";
/// Emitted when this framework cannot consume one of the capabilities the distribution requires.
pub const DISCOVER_EXTENSION_VERSION_INCOMPATIBLE: &str = "discover/extension-version-incompatible";
/// Emitted when an extension source tree declares agent-level config.
pub const DISCOVER_EXTENSION_AGENT_CONFIG_UNSUPPORTED: &str =
    "discover/extension-agent-config-unsupported";
/// Emitted when an extension source tree declares a sandbox.
pub const DISCOVER_EXTENSION_SANDBOX_UNSUPPORTED: &str = "discover/extension-sandbox-unsupported";
pub const DISCOVER_EXTENSION_MEMORY_UNSUPPORTED: &str = "discover/extension-memory-unsupported";
/// Emitted when an extension declares agent-level instrumentation.
pub const DISCOVER_EXTENSION_INSTRUMENTATION_UNSUPPORTED: &str =
    "discover/extension-instrumentation-unsupported";

/// Resolved on-disk location of one mounted extension package.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExtensionMountLocation {
    pub namespace: String,
    pub specifier: String,
    pub package_name: String,
    pub package_root: String,
    pub source_root: String,
    pub external_dependencies: Vec<String>,
}

/// Package roots resolved from one extension mount before its distribution is inspected.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExtensionMountPackageLocation {
    pub namespace: String,
    pub specifier: String,
    pub package_name: String,
    pub package_root: String,
    /// Absolute authoring root when the package publishes a source-backed contract.
    pub authored_source_root: Option<String>,
    /// Absolute path to the agent-shaped distribution root.
    pub dist_root: String,
    /// The distribution is shipped by the resolved framework package itself.
    pub built_in: bool,
}

/// Derives the mount namespace from an `extensions/<name>.<ext>` logical path.
pub fn mount_namespace(grammar: &ModuleGrammar, logical_path: &str) -> String {
    let base = match logical_path.rfind('/') {
        Some(index) => &logical_path[index + 1..],
        None => logical_path,
    };
    let lower = base.to_lowercase();
    for extension in grammar.module_extensions {
        if lower.ends_with(extension) {
            return base[..base.len() - extension.len()].to_string();
        }
    }
    base.to_string()
}

/// Derives the mount namespace from a mount ref's `extensions/…` logical path for either mount form.
pub fn mount_ref_namespace(grammar: &ModuleGrammar, logical_path: &str) -> String {
    let remainder = logical_path
        .strip_prefix("extensions/")
        .unwrap_or(logical_path);
    match remainder.find('/') {
        Some(index) => remainder[..index].to_string(),
        None => mount_namespace(grammar, logical_path),
    }
}

/// Derives the namespace that scopes an extension's durable state keys and config binding from its
/// package name (`@acme/crm` → `acme-crm`).
pub fn package_state_namespace(package_name: &str) -> String {
    static UNSAFE: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"[^a-zA-Z0-9._-]+").expect("valid regex"));
    let without_scope = package_name.strip_prefix('@').unwrap_or(package_name);
    let replaced = UNSAFE.replace_all(without_scope, "-");
    let trimmed = replaced.trim_matches('-');
    if trimmed.is_empty() {
        "extension".to_string()
    } else {
        trimmed.to_string()
    }
}

/// Result of [`locate_extension_mount`].
pub struct LocateExtensionMountResult {
    pub location: Option<ExtensionMountLocation>,
    pub diagnostics: Vec<DiscoverDiagnostic>,
}

/// Resolves one extension mount to its package and agent-shaped source root without importing the
/// mount module.
pub fn locate_extension_mount(
    cx: DiscoverContext<'_>,
    agent_root: &str,
    app_root: &str,
    mount: &ExtensionSourceRef,
    namespace: &str,
) -> DiscoverResult<LocateExtensionMountResult> {
    let located_package =
        locate_extension_mount_package(cx, agent_root, app_root, mount, namespace)?;
    let Some(location) = located_package.location else {
        return Ok(LocateExtensionMountResult {
            location: None,
            diagnostics: located_package.diagnostics,
        });
    };

    if location.built_in {
        return Ok(LocateExtensionMountResult {
            location: Some(ExtensionMountLocation {
                namespace: location.namespace,
                specifier: location.specifier,
                package_name: location.package_name,
                package_root: location.package_root,
                source_root: location.dist_root,
                external_dependencies: vec![],
            }),
            diagnostics: vec![],
        });
    }

    let compatibility_path = path::join2(
        &location.dist_root,
        EXTENSION_COMPATIBILITY_MANIFEST_FILENAME,
    );
    let text = cx
        .source
        .read_text_file(&compatibility_path)
        .map_err(|error| error.message());
    let compatibility = match text {
        Ok(text) => parse_extension_compatibility_manifest(&text, &compatibility_path),
        Err(detail) => Err(ExtensionManifestError::Invalid {
            manifest_path: compatibility_path.clone(),
            detail,
        }),
    };
    let compatibility = match compatibility {
        Ok(compatibility) => compatibility,
        Err(error) => {
            return Ok(LocateExtensionMountResult {
                location: None,
                diagnostics: vec![create_discover_error_diagnostic(
                    if matches!(error, ExtensionManifestError::UnsupportedFormat { .. }) {
                        DISCOVER_EXTENSION_VERSION_INCOMPATIBLE
                    } else {
                        DISCOVER_EXTENSION_COMPATIBILITY_INVALID
                    },
                    format!(
                        "Extension \"{}\" has no compatible distribution at \"{compatibility_path}\". Rebuild with this Adam release or install a compatible extension. {error}",
                        location.package_name
                    ),
                    compatibility_path,
                )],
            });
        }
    };
    if let Some(incompatible) = check_extension_version_compatibility(
        &compatibility,
        env!("CARGO_PKG_VERSION"),
        SUPPORTED_EXTENSION_DISTRIBUTION_CONTRACT_MAJORS,
    ) {
        let detail = match incompatible {
            ExtensionVersionIncompatibility::NewerProducer { minimum_version } => format!(
                "was built with Adam {minimum_version}. Upgrade Adam to {minimum_version} or later, or install an extension built with your Adam version."
            ),
            ExtensionVersionIncompatibility::UnsupportedContract { contract_major } => format!(
                "requires distribution contract {contract_major}, which this Adam does not support. Rebuild with this Adam release or install a compatible extension."
            ),
        };
        return Ok(LocateExtensionMountResult {
            location: None,
            diagnostics: vec![create_discover_error_diagnostic(
                DISCOVER_EXTENSION_VERSION_INCOMPATIBLE,
                format!("Extension \"{}\" {detail}", location.package_name),
                compatibility_path,
            )],
        });
    }

    Ok(LocateExtensionMountResult {
        location: Some(ExtensionMountLocation {
            namespace: location.namespace,
            specifier: location.specifier,
            package_name: location.package_name,
            package_root: location.package_root,
            source_root: location.dist_root,
            external_dependencies: compatibility
                .build
                .map(|build| build.external_dependencies)
                .unwrap_or_default(),
        }),
        diagnostics: vec![],
    })
}

/// Result of [`locate_extension_mount_package`].
pub struct LocateExtensionMountPackageResult {
    pub location: Option<ExtensionMountPackageLocation>,
    pub diagnostics: Vec<DiscoverDiagnostic>,
}

/// Resolves one extension mount through its package manifest without requiring a built distribution
/// or compatibility manifest.
pub fn locate_extension_mount_package(
    cx: DiscoverContext<'_>,
    agent_root: &str,
    app_root: &str,
    mount: &ExtensionSourceRef,
    namespace: &str,
) -> DiscoverResult<LocateExtensionMountPackageResult> {
    let mount_path = path::join2(agent_root, &mount.logical_path);
    let manifest_file_name = cx.grammar.package_manifest_file_name;

    let Ok(text) = cx.source.read_text_file(&mount_path) else {
        return Ok(LocateExtensionMountPackageResult {
            location: None,
            diagnostics: vec![create_discover_error_diagnostic(
                DISCOVER_EXTENSION_MOUNT_UNRESOLVED,
                format!("Could not read extension mount \"{}\".", mount.logical_path),
                mount_path,
            )],
        });
    };

    let Some(specifier) = parse_extension_mount_specifier(cx.grammar, &text) else {
        let example = match cx.grammar.layout {
            PackageLayout::Node => {
                "e.g. `export default crm({ ... })` or `export { default } from \"@acme/crm\"`".to_string()
            }
            PackageLayout::Cargo { .. } => "e.g. `adam::mount!(acme_crm, { ... })` or `pub use acme_crm::extension as __adam_default;`".to_string(),
        };
        return Ok(LocateExtensionMountPackageResult {
            location: None,
            diagnostics: vec![create_discover_error_diagnostic(
                DISCOVER_EXTENSION_MOUNT_UNRESOLVED,
                format!(
                    "Extension mount \"{}\" must default-export a mounted extension, {example}.",
                    mount.logical_path
                ),
                mount_path,
            )],
        });
    };

    let Some(package_root) =
        resolve_package_root(cx, app_root, &path::dirname(&mount_path), &specifier)
    else {
        return Ok(LocateExtensionMountPackageResult {
            location: None,
            diagnostics: vec![create_discover_error_diagnostic(
                DISCOVER_EXTENSION_MOUNT_UNRESOLVED,
                format!(
                    "Could not resolve extension package \"{specifier}\" mounted by \"{}\".",
                    mount.logical_path
                ),
                mount_path,
            )],
        });
    };

    let manifest_path = path::join2(&package_root, manifest_file_name);
    let Ok(pkg) = cx
        .source
        .read_text_file(&manifest_path)
        .map_err(|error| error.message())
        .and_then(|text| PackageManifest::parse(cx.grammar, &text))
    else {
        return Ok(LocateExtensionMountPackageResult {
            location: None,
            diagnostics: vec![create_discover_error_diagnostic(
                DISCOVER_EXTENSION_PACKAGE_INVALID,
                format!(
                    "Extension package \"{specifier}\" has no readable {manifest_file_name} at \"{manifest_path}\"."
                ),
                manifest_path,
            )],
        });
    };

    let built_in_extension =
        pkg.built_in_extension_roots(&package_specifier_subpath(cx.grammar, &specifier));
    let built_in = built_in_extension.is_some();
    let Some(extension) = built_in_extension.or_else(|| pkg.extension_roots()) else {
        let contract = match cx.grammar.layout {
            PackageLayout::Node => "its package.json must declare `eve.extension.dist`",
            PackageLayout::Cargo { .. } => {
                "its Cargo.toml must declare `package.metadata.adam.extension.dist`"
            }
        };
        return Ok(LocateExtensionMountPackageResult {
            location: None,
            diagnostics: vec![create_discover_error_diagnostic(
                DISCOVER_EXTENSION_PACKAGE_INVALID,
                format!("Package \"{specifier}\" is not an eve extension: {contract}."),
                manifest_path,
            )],
        });
    };

    let package_name = pkg
        .name()
        .filter(|name| !name.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| specifier.clone());

    Ok(LocateExtensionMountPackageResult {
        location: Some(ExtensionMountPackageLocation {
            namespace: namespace.to_string(),
            specifier,
            package_name,
            authored_source_root: extension
                .source
                .as_deref()
                .map(|source| path::resolve_from(&package_root, source)),
            dist_root: path::resolve_from(&package_root, &extension.dist),
            package_root,
            built_in,
        }),
        diagnostics: vec![],
    })
}

fn resolve_package_root(
    cx: DiscoverContext<'_>,
    app_root: &str,
    mount_directory: &str,
    specifier: &str,
) -> Option<String> {
    let manifest_file_name = cx.grammar.package_manifest_file_name;
    let has_manifest = |package_root: &str| {
        cx.source
            .stat(&path::join2(package_root, manifest_file_name))
            == ProjectSourceEntryKind::File
    };

    if specifier.starts_with('.') {
        let target = path::resolve_from(mount_directory, specifier);
        return has_manifest(&target).then_some(target);
    }

    if path::is_absolute(specifier) {
        return has_manifest(specifier).then(|| specifier.to_string());
    }

    // Package self-reference precedes dependency lookup, including when no external Cargo
    // package map was supplied. Read the authored manifest rather than guessing from a path.
    let package_name = cx
        .source
        .read_text_file(&path::join2(app_root, manifest_file_name))
        .ok()
        .and_then(|text| PackageManifest::parse(cx.grammar, &text).ok())
        .and_then(|manifest| manifest.name().map(str::to_owned));
    let package_subpath = bare_specifier_package_path(cx.grammar, specifier);
    let matches_self = package_name.is_some_and(|name| match cx.grammar.layout {
        PackageLayout::Node => name == package_subpath,
        PackageLayout::Cargo { .. } => name.replace('-', "_") == package_subpath.replace('-', "_"),
    });
    if matches_self {
        return Some(path::resolve(app_root));
    }

    match &cx.grammar.layout {
        PackageLayout::Node => {
            let package_subpath = bare_specifier_package_path(cx.grammar, specifier);
            let mut current = path::resolve(app_root);
            loop {
                let candidate = path::join(&[&current, "node_modules", &package_subpath]);
                if has_manifest(&candidate) {
                    return Some(candidate);
                }
                let parent = path::dirname(&current);
                if parent == current {
                    return None;
                }
                current = parent;
            }
        }
        PackageLayout::Cargo { packages } => {
            let crate_name = bare_specifier_package_path(cx.grammar, specifier).replace('-', "_");
            packages
                .get(&crate_name)
                .filter(|root| has_manifest(root))
                .cloned()
        }
    }
}

/// Returns the export subpath of a bare package specifier (`.` for the package root).
pub fn package_specifier_subpath(grammar: &ModuleGrammar, specifier: &str) -> String {
    let package_path = bare_specifier_package_path(grammar, specifier);
    let subpath = &specifier[package_path.len()..];
    if subpath.is_empty() {
        ".".to_string()
    } else {
        match grammar.layout {
            PackageLayout::Node => format!(".{subpath}"),
            PackageLayout::Cargo { .. } => format!(".{}", subpath.replace("::", "/")),
        }
    }
}

/// Returns the package portion of a bare specifier, dropping any deep subpath.
pub fn bare_specifier_package_path(grammar: &ModuleGrammar, specifier: &str) -> String {
    match grammar.layout {
        PackageLayout::Node => {
            let segments: Vec<&str> = specifier.split('/').collect();
            if specifier.starts_with('@') {
                segments
                    .iter()
                    .take(2)
                    .copied()
                    .collect::<Vec<_>>()
                    .join("/")
            } else {
                segments.first().copied().unwrap_or(specifier).to_string()
            }
        }
        PackageLayout::Cargo { .. } => specifier
            .split("::")
            .next()
            .unwrap_or(specifier)
            .to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::manifest::create_module_source_ref;
    use crate::project_source::MemoryProjectSource;

    #[test]
    fn package_self_reference_uses_the_authored_package_not_a_shadow_dependency() {
        for grammar in [
            ModuleGrammar::eve(),
            ModuleGrammar::rust_with_packages(std::collections::BTreeMap::from([(
                "acme_framework".to_string(),
                "/shadow".to_string(),
            )])),
        ] {
            let root = "/repo/framework";
            let manifest = match grammar.layout {
                PackageLayout::Node => r#"{"name":"@acme/framework"}"#,
                PackageLayout::Cargo { .. } => "[package]\nname=\"acme-framework\"\n",
            };
            let specifier = match grammar.layout {
                PackageLayout::Node => "@acme/framework/extensions/code",
                PackageLayout::Cargo { .. } => "acme_framework::extensions::code",
            };
            let source = MemoryProjectSource::from_files([
                (
                    path::join2(root, grammar.package_manifest_file_name),
                    manifest.to_string(),
                ),
                (
                    path::join2("/shadow", grammar.package_manifest_file_name),
                    manifest.to_string(),
                ),
                (
                    path::join2(
                        "/repo/framework/node_modules/@acme/framework",
                        grammar.package_manifest_file_name,
                    ),
                    manifest.to_string(),
                ),
            ]);
            let cx = DiscoverContext::new(&source, &grammar);
            assert_eq!(
                resolve_package_root(cx, root, "/repo/framework/agent/extensions", specifier)
                    .as_deref(),
                Some(root)
            );
            assert_eq!(
                resolve_package_root(
                    cx,
                    root,
                    "/repo/framework/agent/extensions",
                    "different_package"
                ),
                None
            );
        }
    }

    #[test]
    fn self_referenced_builtin_mount_keeps_its_compiled_source_root() {
        for grammar in [ModuleGrammar::eve(), ModuleGrammar::rust()] {
            let root = "/repo/framework";
            let agent_root = "/repo/framework/src/example/subagents/coder";
            let (manifest, mount) = match grammar.layout {
                PackageLayout::Node => (
                    r#"{"name":"@acme/framework","eve":{"builtInExtensions":{"./extensions/code":{"dist":"dist/src/extensions/code/extension"}}}}"#,
                    "import code from \"@acme/framework/extensions/code\";const code_default=code({});export{code_default as default};",
                ),
                PackageLayout::Cargo { .. } => (
                    "[package]\nname=\"acme-framework\"\n[package.metadata.adam.builtInExtensions.\"./extensions/code\"]\ndist=\"dist/src/extensions/code/extension\"\n",
                    "pub use acme_framework::extensions::code as __adam_default;",
                ),
            };
            let mount_path = format!("extensions/code{}", grammar.primary_extension);
            let source = MemoryProjectSource::from_files([
                (
                    path::join2(root, grammar.package_manifest_file_name),
                    manifest.to_string(),
                ),
                (path::join2(agent_root, &mount_path), mount.to_string()),
            ]);
            let result = locate_extension_mount(
                DiscoverContext::new(&source, &grammar),
                agent_root,
                root,
                &create_module_source_ref(&mount_path),
                "code",
            )
            .unwrap();
            assert!(result.diagnostics.is_empty(), "{:?}", result.diagnostics);
            let location = result.location.unwrap();
            assert_eq!(location.package_root, root);
            assert_eq!(
                location.source_root,
                "/repo/framework/dist/src/extensions/code/extension"
            );
        }
    }

    #[test]
    fn malformed_or_nameless_self_manifest_preserves_dependency_resolution() {
        let root = "/repo/framework";
        for text in ["not json", "{}", r#"{"name":""}"#, r#"{"name":42}"#] {
            let grammar = ModuleGrammar::eve();
            let source = MemoryProjectSource::from_files([
                (format!("{root}/package.json"), text.to_string()),
                (
                    format!("{root}/node_modules/acme/package.json"),
                    r#"{"name":"acme"}"#.to_string(),
                ),
            ]);
            let resolved = resolve_package_root(
                DiscoverContext::new(&source, &grammar),
                root,
                root,
                "acme/code",
            );
            assert_eq!(
                resolved.as_deref(),
                Some("/repo/framework/node_modules/acme")
            );
        }
    }

    #[test]
    fn derives_the_namespace_from_the_mount_filename() {
        let grammar = ModuleGrammar::eve();
        assert_eq!(mount_namespace(&grammar, "extensions/crm.ts"), "crm");
        assert_eq!(
            mount_namespace(&grammar, "extensions/toolkit.mts"),
            "toolkit"
        );
        assert_eq!(
            mount_ref_namespace(&grammar, "extensions/crm/extension.ts"),
            "crm"
        );
    }

    #[test]
    fn package_state_namespaces() {
        assert_eq!(
            package_state_namespace("toolkit-extension"),
            "toolkit-extension"
        );
        assert_eq!(package_state_namespace("@acme/crm"), "acme-crm");
        assert_eq!(package_state_namespace("@acme/crm.tools"), "acme-crm.tools");
        assert_eq!(package_state_namespace("@"), "extension");
    }

    #[test]
    fn resolves_a_package_local_built_in_extension_without_a_compatibility_manifest() {
        let app_root = "/repo/apps/agent";
        let agent_root = format!("{app_root}/agent");
        let package_root = format!("{app_root}/node_modules/eve");
        let source = MemoryProjectSource::from_files([
            (
                format!("{agent_root}/extensions/selfmod.ts"),
                "export { default } from \"eve/self-modification\";\n".to_string(),
            ),
            (
                format!("{package_root}/package.json"),
                r#"{"name":"eve","eve":{"builtInExtensions":{"./self-modification":{"dist":"dist/src/self-modification/extension"}}}}"#.to_string(),
            ),
        ]);
        let grammar = ModuleGrammar::eve();
        let cx = DiscoverContext::new(&source, &grammar);
        let result = locate_extension_mount(
            cx,
            &agent_root,
            app_root,
            &create_module_source_ref("extensions/selfmod.ts"),
            "selfmod",
        )
        .unwrap();
        assert_eq!(result.diagnostics, vec![]);
        let location = result.location.unwrap();
        assert_eq!(location.package_name, "eve");
        assert_eq!(location.package_root, package_root);
        assert_eq!(
            location.source_root,
            format!("{package_root}/dist/src/self-modification/extension")
        );
        assert_eq!(location.specifier, "eve/self-modification");
    }

    #[test]
    fn resolves_source_and_dist_roots_before_the_distribution_exists() {
        let app_root = "/repo/apps/agent";
        let agent_root = format!("{app_root}/agent");
        let package_root = format!("{app_root}/node_modules/@acme/crm");
        let source = MemoryProjectSource::from_files([
            (
                format!("{agent_root}/extensions/crm.ts"),
                "export { default } from \"@acme/crm\";\n".to_string(),
            ),
            (
                format!("{package_root}/package.json"),
                r#"{"name":"@acme/crm","eve":{"extension":{"source":"extension","dist":"dist/extension"}}}"#.to_string(),
            ),
        ]);
        let grammar = ModuleGrammar::eve();
        let cx = DiscoverContext::new(&source, &grammar);
        let result = locate_extension_mount_package(
            cx,
            &agent_root,
            app_root,
            &create_module_source_ref("extensions/crm.ts"),
            "crm",
        )
        .unwrap();
        assert_eq!(result.diagnostics, vec![]);
        let location = result.location.unwrap();
        assert_eq!(
            location.authored_source_root.as_deref(),
            Some(format!("{package_root}/extension").as_str())
        );
        assert_eq!(location.dist_root, format!("{package_root}/dist/extension"));
        assert_eq!(location.package_name, "@acme/crm");
        assert_eq!(location.package_root, package_root);
        assert_eq!(location.specifier, "@acme/crm");
    }

    #[test]
    fn resolves_cargo_layout_mounts() {
        let app_root = "/repo/agent";
        let agent_root = format!("{app_root}/agent");
        let package_root = "/repo/crates/acme-crm";
        let source = MemoryProjectSource::from_files([
            (format!("{agent_root}/extensions/crm.rs"), "adam::mount!(acme_crm, {});\n".to_string()),
            (
                format!("{package_root}/Cargo.toml"),
                "[package]\nname = \"acme-crm\"\n[package.metadata.adam.extension]\ndist = \"dist/extension\"\n".to_string(),
            ),
        ]);
        let grammar = ModuleGrammar::rust_with_packages(
            [("acme_crm".to_string(), package_root.to_string())].into(),
        );
        let cx = DiscoverContext::new(&source, &grammar);
        let result = locate_extension_mount_package(
            cx,
            &agent_root,
            app_root,
            &create_module_source_ref("extensions/crm.rs"),
            "crm",
        )
        .unwrap();
        assert_eq!(result.diagnostics, vec![]);
        let location = result.location.unwrap();
        assert_eq!(location.package_name, "acme-crm");
        assert_eq!(location.dist_root, format!("{package_root}/dist/extension"));
    }
}
