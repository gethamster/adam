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
    /// The typed configuration, downcast by the extension's own code via `extension_config::<C>()`.
    pub config: Arc<dyn Any + Send + Sync>,
}

impl MountedExtension {
    pub fn config<C: Any + Send + Sync + 'static>(&self) -> Option<&C> {
        self.config.downcast_ref::<C>()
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
    use super::*;
    use serde_json::json;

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
