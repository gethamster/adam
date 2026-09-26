//! Extension packages and mounts (`public/definitions/extension.ts`, `shared/extension-package-contract.ts`).

use std::any::Any;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::link::LinkedNode;

/// Format of the extension package contract (`adam-extension.json` / eve `eve-extension.json`).
pub const EXTENSION_FORMAT_VERSION: u32 = 1;

/// Capability requirements an extension declares against the consuming framework.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExtensionCapabilityRequirements {
    pub extension: u32,
    pub tool: u32,
}

impl Default for ExtensionCapabilityRequirements {
    fn default() -> Self {
        Self {
            extension: 1,
            tool: 1,
        }
    }
}

/// Compatibility contract written next to an extension crate's `Cargo.toml`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExtensionCompat {
    pub kind: ExtensionContractKind,
    pub format_version: u32,
    /// The framework version that built the extension.
    pub built_with_eve: String,
    pub requires: ExtensionCapabilityRequirements,
}

adam_protocol::literal_marker!(ExtensionContractKind = "eve-extension");

/// A linked extension package: its discovered source tree plus behavior constructors.
pub struct ExtensionPackage {
    pub package_name: &'static str,
    /// Discovery manifest (role `extension`) of the extension's own source root.
    pub discovery_json: &'static str,
    pub format_version: u32,
    pub requires: ExtensionCapabilityRequirements,
    /// The extension's contribution root as one linked node (`tools/`, `skills/`, ...).
    pub nodes: &'static [LinkedNode],
    /// JSON Schema of the mount configuration, when the extension declares one.
    pub config_schema: Option<&'static str>,
}

/// Value a consumer's `extensions/<ns>.rs` exports: the package plus its bound, validated config.
pub struct MountedExtension {
    pub package: &'static ExtensionPackage,
    /// Bound configuration as JSON (defaults applied); `{}` for no-config extensions.
    pub config_json: serde_json::Value,
    /// The typed configuration, read back by the extension's own code via
    /// [`ExtensionPackage::config`] once the runtime has bound it.
    pub config: Arc<dyn Any + Send + Sync>,
}

impl MountedExtension {
    pub fn config<C: Any + Send + Sync + 'static>(&self) -> Option<&C> {
        self.config.downcast_ref::<C>()
    }
}

// ---------------------------------------------------------------------------------------------
// Bound mount configuration (`public/definitions/extension.ts` `configRegistry`).
//
// eve keeps a process-global map of extension package namespace to its bound, validated config:
// the consumer's mount module calls the extension handle (`toolkit({ apiKey })`), which validates
// the values against the declared schema and stores them under the package namespace; the
// extension's own tools, hooks and connections read them back through `extension.config`, whose
// namespace the bundler shim bakes in. adam's mount module (`adam::mount!(pkg, Config { .. })`)
// produces a [`MountedExtension`]; the runtime materializes every mount when it loads a compiled
// agent (eve's `hydrateCompiledNodeScope` evaluating the mount module), validates `config_json`
// against [`ExtensionPackage::config_schema`], and binds it here with [`bind_extension_config`].
// The extension crate's code reads it back with [`ExtensionPackage::config`] on its own generated
// `PACKAGE` static — the Rust analogue of the namespace baked into eve's handle.
// ---------------------------------------------------------------------------------------------

/// One mounted extension's bound configuration, as stored in the process-global registry.
#[derive(Clone)]
pub struct BoundExtensionConfig {
    /// Package name of the extension the config was bound for.
    pub package_name: String,
    /// Validated config as JSON, with schema defaults applied.
    pub config_json: serde_json::Value,
    /// The typed configuration value the mount site constructed.
    pub config: Arc<dyn Any + Send + Sync>,
}

impl std::fmt::Debug for BoundExtensionConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BoundExtensionConfig")
            .field("package_name", &self.package_name)
            .field("config_json", &self.config_json)
            .finish_non_exhaustive()
    }
}

/// Error reading or binding an extension's configuration (eve `Invalid extension config: ...`).
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct ExtensionConfigError(pub String);

type ConfigRegistry = std::sync::RwLock<std::collections::HashMap<String, BoundExtensionConfig>>;

/// Process-global map of extension package namespace to its bound config (eve `configRegistry`).
fn config_registry() -> &'static ConfigRegistry {
    static REGISTRY: std::sync::OnceLock<ConfigRegistry> = std::sync::OnceLock::new();
    REGISTRY.get_or_init(Default::default)
}

/// Binds a mounted extension's validated configuration under its package namespace. A later
/// binding for the same namespace replaces the earlier one, as eve's `Map#set` does.
pub fn bind_extension_config(
    package_namespace: &str,
    package_name: &str,
    config_json: serde_json::Value,
    config: Arc<dyn Any + Send + Sync>,
) {
    let mut registry = config_registry()
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    registry.insert(
        package_namespace.to_string(),
        BoundExtensionConfig {
            package_name: package_name.to_string(),
            config_json,
            config,
        },
    );
}

/// The configuration bound for a package namespace, if a mount bound one.
pub fn bound_extension_config(package_namespace: &str) -> Option<BoundExtensionConfig> {
    config_registry()
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(package_namespace)
        .cloned()
}

/// The configuration bound for an extension package, looked up by its package name.
pub fn bound_extension_config_for_package(package_name: &str) -> Option<BoundExtensionConfig> {
    config_registry()
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .values()
        .find(|bound| bound.package_name == package_name)
        .cloned()
}

/// Resolves a typed config from a bound entry: the mount's own typed value when its type
/// matches, else a deserialization of the bound JSON (so an extension may read its config as a
/// different, compatible Rust type).
pub fn typed_extension_config<C>(
    bound: &BoundExtensionConfig,
) -> Result<Arc<C>, ExtensionConfigError>
where
    C: serde::de::DeserializeOwned + Send + Sync + 'static,
{
    if let Ok(typed) = Arc::clone(&bound.config).downcast::<C>() {
        return Ok(typed);
    }
    deserialize_extension_config(bound.config_json.clone())
}

fn deserialize_extension_config<C: serde::de::DeserializeOwned>(
    value: serde_json::Value,
) -> Result<Arc<C>, ExtensionConfigError> {
    serde_json::from_value::<C>(value)
        .map(Arc::new)
        .map_err(|error| ExtensionConfigError(format!("Invalid extension config: {error}")))
}

impl ExtensionPackage {
    /// The bound configuration of this extension (eve's `extension.config`): the value the
    /// consuming agent's mount bound, or — when no mount has bound one yet — the config type's
    /// defaults (eve's `validateConfig(schema, {})`), which errors when a field is required.
    pub fn config<C>(&self) -> Result<Arc<C>, ExtensionConfigError>
    where
        C: serde::de::DeserializeOwned + Send + Sync + 'static,
    {
        match bound_extension_config_for_package(self.package_name) {
            Some(bound) => typed_extension_config(&bound),
            None => deserialize_extension_config(serde_json::json!({})),
        }
    }
}

/// Authoring and distribution roots declared by an extension package (`package.json#eve.extension`
/// in eve; `[package.metadata.adam.extension]` in adam).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExtensionPackageRoots {
    /// Authoring root. Optional so published packages can ship `dist` only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    pub dist: String,
    /// Runtime packages the consuming application must preserve outside generated bundles.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_dependencies: Option<Vec<String>>,
}

/// Parses the strict `eve.extension` object contract; `None` for any malformed shape.
pub fn parse_extension_package_roots(value: &serde_json::Value) -> Option<ExtensionPackageRoots> {
    let record = value.as_object()?;
    let dist = record
        .get("dist")?
        .as_str()
        .filter(|s| !s.is_empty())?
        .to_string();
    let external_dependencies = match record.get("externalDependencies") {
        None => None,
        Some(list) => {
            let items = list.as_array()?;
            let mut out: Vec<String> = Vec::new();
            for item in items {
                let s = item.as_str().filter(|s| !s.is_empty())?;
                if !out.iter().any(|existing| existing == s) {
                    out.push(s.to_string());
                }
            }
            Some(out)
        }
    };
    let source = match record.get("source") {
        None => None,
        Some(source) => Some(source.as_str().filter(|s| !s.is_empty())?.to_string()),
    };
    Some(ExtensionPackageRoots {
        source,
        dist,
        external_dependencies,
    })
}

/// Parses package-local extension distributions keyed by their export subpath.
pub fn parse_built_in_extension_package_roots(
    value: &serde_json::Value,
    subpath: &str,
) -> Option<ExtensionPackageRoots> {
    parse_extension_package_roots(value.as_object()?.get(subpath)?)
}

#[cfg(test)]
mod tests {
    //! Ports of `public/definitions/extension.test.ts` (`describe("defineExtension")`), together
    //! with `adam-runtime/src/extension_config.rs`'s tests.
    //!
    //! Three eve cases are eve-only, with no adam counterpart:
    //!
    //! - "exposes the declared schema" and "has an empty config and undefined schema with no
    //!   config declared": eve's `ext.schema` reads the zod/Standard Schema object a runtime
    //!   `defineExtension({ config: schema }, ns)` builder call was given. adam has no such
    //!   builder — [`ExtensionPackage::config_schema`] is `Option<&'static str>`, a plain JSON
    //!   Schema string baked into the package at compile time by codegen, so there is nothing to
    //!   construct-and-read-back the way eve's handle does.
    //! - "rejects a config schema that validates asynchronously": eve's `config` accepts any
    //!   Standard Schema, including a custom validator whose `validate()` returns a `Promise`;
    //!   adam's schemas are plain JSON Schema strings validated synchronously by
    //!   `validate_extension_config` (`adam-runtime/src/extension_config.rs`), with no pluggable
    //!   custom-validator interface that could be asynchronous.

    use super::*;
    use serde_json::json;

    fn test_package(package_name: &'static str) -> ExtensionPackage {
        ExtensionPackage {
            package_name,
            discovery_json: "{}",
            format_version: EXTENSION_FORMAT_VERSION,
            requires: ExtensionCapabilityRequirements::default(),
            nodes: &[],
            config_schema: None,
        }
    }

    #[derive(Debug, PartialEq, Deserialize, Serialize)]
    #[serde(rename_all = "camelCase")]
    struct TestConfig {
        api_key: String,
        #[serde(default = "default_tier")]
        tier: String,
    }

    fn default_tier() -> String {
        "free".into()
    }

    #[derive(Debug, PartialEq, Deserialize)]
    struct OptionalConfig {
        #[serde(default)]
        verbose: bool,
    }

    // Each test uses a distinct namespace because the config registry is process-global.

    /// Also covers the runtime half of eve's "types the config reader from the schema"
    /// (`public/definitions/extension.test.ts`): binding `{ apiKey, tier }` and reading both
    /// fields back. The test's other half is a `tsc`-only assertion that `ext.config.apiKey` is
    /// a `string`, enforced here by [`ExtensionPackage::config`]'s `C: DeserializeOwned` generic
    /// signature rather than by a runtime check.
    #[test]
    fn binds_and_reads_the_typed_mount_value() {
        bind_extension_config(
            "test-config-reader",
            "@test/config-reader",
            json!({"apiKey": "sk-456", "tier": "pro"}),
            Arc::new(TestConfig {
                api_key: "sk-456".into(),
                tier: "pro".into(),
            }),
        );
        let config = test_package("@test/config-reader")
            .config::<TestConfig>()
            .unwrap();
        assert_eq!(config.api_key, "sk-456");
        assert_eq!(config.tier, "pro");
        let bound = bound_extension_config("test-config-reader").unwrap();
        assert_eq!(bound.package_name, "@test/config-reader");
        assert_eq!(
            bound.config_json,
            json!({"apiKey": "sk-456", "tier": "pro"})
        );
    }

    #[test]
    fn reads_a_compatible_type_from_the_bound_json() {
        bind_extension_config(
            "read-json",
            "read-json-pkg",
            json!({"apiKey": "k"}),
            Arc::new(()),
        );
        let bound = bound_extension_config("read-json").unwrap();
        let config = typed_extension_config::<TestConfig>(&bound).unwrap();
        assert_eq!(
            *config,
            TestConfig {
                api_key: "k".into(),
                tier: "free".into()
            }
        );
    }

    #[test]
    fn later_bindings_replace_earlier_ones() {
        bind_extension_config("rebind", "rebind-pkg", json!({"apiKey": "a"}), Arc::new(()));
        bind_extension_config("rebind", "rebind-pkg", json!({"apiKey": "b"}), Arc::new(()));
        assert_eq!(
            bound_extension_config("rebind").unwrap().config_json,
            json!({"apiKey": "b"})
        );
    }

    #[test]
    fn applies_defaults_when_read_before_an_all_optional_mount_binds() {
        let unbound = test_package("@test/never-bound");
        assert_eq!(
            *unbound.config::<OptionalConfig>().unwrap(),
            OptionalConfig { verbose: false }
        );
        let error = unbound.config::<TestConfig>().unwrap_err();
        assert!(error.0.starts_with("Invalid extension config: "), "{error}");
        assert!(error.0.contains("apiKey"), "{error}");
    }

    #[test]
    fn parses_roots_strictly() {
        assert_eq!(
            parse_extension_package_roots(
                &json!({"dist": "dist", "source": "extension", "externalDependencies": ["a", "a", "b"]})
            ),
            Some(ExtensionPackageRoots {
                source: Some("extension".into()),
                dist: "dist".into(),
                external_dependencies: Some(vec!["a".into(), "b".into()])
            })
        );
        assert_eq!(parse_extension_package_roots(&json!({"dist": ""})), None);
        assert_eq!(
            parse_extension_package_roots(&json!({"dist": "d", "source": ""})),
            None
        );
        assert_eq!(
            parse_extension_package_roots(&json!({"dist": "d", "externalDependencies": [""]})),
            None
        );
        assert_eq!(
            parse_built_in_extension_package_roots(
                &json!({"./self-modification": {"dist": "d"}}),
                "./self-modification"
            )
            .map(|r| r.dist),
            Some("d".into())
        );
    }
}

#[cfg(test)]
mod eve_port_tests {
    //! Port of `shared/extension-package-contract.test.ts`.

    use super::*;
    use serde_json::{Value, json};

    fn parse(value: Value) -> Option<Value> {
        parse_extension_package_roots(&value).map(|roots| serde_json::to_value(roots).unwrap())
    }

    #[test]
    fn parses_source_and_dist_roots() {
        assert_eq!(
            parse(json!({
                "source": "extension",
                "dist": "dist/extension",
                "externalDependencies": ["sharp", "sharp", "@acme/runtime"],
            })),
            Some(json!({
                "source": "extension",
                "dist": "dist/extension",
                "externalDependencies": ["sharp", "@acme/runtime"],
            }))
        );
    }

    #[test]
    fn accepts_a_dist_only_published_package() {
        assert_eq!(
            parse(json!({ "dist": "dist/extension" })),
            Some(json!({ "dist": "dist/extension" }))
        );
    }

    #[test]
    fn rejects_missing_or_empty_dist() {
        assert_eq!(parse(json!({ "source": "extension" })), None);
        assert_eq!(parse(json!({ "source": "extension", "dist": "" })), None);
    }

    #[test]
    fn rejects_a_present_but_invalid_source() {
        assert_eq!(
            parse(json!({ "source": "", "dist": "dist/extension" })),
            None
        );
        assert_eq!(
            parse(json!({ "source": 7, "dist": "dist/extension" })),
            None
        );
    }

    #[test]
    fn rejects_invalid_external_dependency_declarations() {
        for external in [json!("sharp"), json!([""]), json!([7])] {
            assert_eq!(
                parse(json!({ "dist": "dist/extension", "externalDependencies": external })),
                None
            );
        }
    }

    /// eve's `undefined` input is the absent-value case, which in adam is `Value::Null`.
    #[test]
    fn rejects_non_object_contracts() {
        for contract in [json!("extension"), json!(["extension"]), Value::Null] {
            assert_eq!(parse(contract), None);
        }
    }
}
