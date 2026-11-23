//! Extension distribution generation and minimum producer-version admission.

use semver::Version;
use serde::{Deserialize, Serialize};

pub const EXTENSION_COMPATIBILITY_MANIFEST_KIND: &str = "eve-extension";
pub const EXTENSION_COMPATIBILITY_MANIFEST_FORMAT_VERSION: u32 = 3;
pub const EXTENSION_COMPATIBILITY_MANIFEST_FILENAME: &str = "_manifest.json";
pub const EXTENSION_DISTRIBUTION_CONTRACT_MAJOR: u64 = 0;
pub const SUPPORTED_EXTENSION_DISTRIBUTION_CONTRACT_MAJORS: &[u64] = &[0];

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExtensionCompatibilityBuild {
    pub external_dependencies: Vec<String>,
}

/// `builtWithEve` retains the published field name; native producers stamp their Adam version.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExtensionCompatibilityManifest {
    pub kind: String,
    pub format_version: u32,
    pub built_with_eve: String,
    pub contract_major: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub build: Option<ExtensionCompatibilityBuild>,
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ExtensionManifestError {
    #[error(
        "Extension compatibility manifest \"{manifest_path}\" uses unsupported format {format_version}. Rebuild with this Adam release or install a compatible extension distribution."
    )]
    UnsupportedFormat {
        manifest_path: String,
        format_version: u64,
    },
    #[error("Extension compatibility manifest \"{manifest_path}\" is invalid. {detail}")]
    Invalid {
        manifest_path: String,
        detail: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExtensionVersionIncompatibility {
    NewerProducer { minimum_version: String },
    UnsupportedContract { contract_major: u64 },
}

pub fn serialize_extension_compatibility_manifest(
    manifest: &ExtensionCompatibilityManifest,
) -> String {
    format!(
        "{}\n",
        serde_json::to_string_pretty(manifest).expect("compatibility manifest serializes")
    )
}

pub fn parse_extension_compatibility_manifest(
    raw: &str,
    manifest_path: &str,
) -> Result<ExtensionCompatibilityManifest, ExtensionManifestError> {
    let invalid = |detail: String| ExtensionManifestError::Invalid {
        manifest_path: manifest_path.into(),
        detail,
    };
    let value: serde_json::Value =
        serde_json::from_str(raw).map_err(|error| invalid(format!("Invalid JSON: {error}")))?;
    if value.get("kind").and_then(serde_json::Value::as_str)
        == Some(EXTENSION_COMPATIBILITY_MANIFEST_KIND)
        && let Some(format_version) = value
            .get("formatVersion")
            .and_then(serde_json::Value::as_u64)
        && format_version != u64::from(EXTENSION_COMPATIBILITY_MANIFEST_FORMAT_VERSION)
    {
        return Err(ExtensionManifestError::UnsupportedFormat {
            manifest_path: manifest_path.into(),
            format_version,
        });
    }
    let manifest: ExtensionCompatibilityManifest =
        serde_json::from_value(value).map_err(|error| invalid(error.to_string()))?;
    if manifest.kind != EXTENSION_COMPATIBILITY_MANIFEST_KIND
        || manifest.format_version != EXTENSION_COMPATIBILITY_MANIFEST_FORMAT_VERSION
    {
        return Err(invalid("Unrecognized distribution kind or format.".into()));
    }
    Version::parse(&manifest.built_with_eve)
        .map_err(|_| invalid("builtWithEve must be an exact semantic producer version.".into()))?;
    if manifest
        .build
        .as_ref()
        .is_some_and(|build| build.external_dependencies.iter().any(String::is_empty))
    {
        return Err(invalid(
            "build.externalDependencies entries must be nonempty strings.".into(),
        ));
    }
    Ok(manifest)
}

/// Called before scanning or loading authored distribution contents. Package peer ranges do not
/// override the distribution's actual producer version or generation.
pub fn check_extension_version_compatibility(
    manifest: &ExtensionCompatibilityManifest,
    consumer_version: &str,
    supported_majors: &[u64],
) -> Option<ExtensionVersionIncompatibility> {
    if !supported_majors.contains(&manifest.contract_major) {
        return Some(ExtensionVersionIncompatibility::UnsupportedContract {
            contract_major: manifest.contract_major,
        });
    }
    let compatible = Version::parse(consumer_version)
        .ok()
        .zip(Version::parse(&manifest.built_with_eve).ok())
        .is_some_and(|(consumer, producer)| !consumer.cmp_precedence(&producer).is_lt());
    (!compatible).then(|| ExtensionVersionIncompatibility::NewerProducer {
        minimum_version: manifest.built_with_eve.clone(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn manifest(version: &str) -> ExtensionCompatibilityManifest {
        parse_extension_compatibility_manifest(&json!({"kind":"eve-extension","formatVersion":3,"builtWithEve":version,"contractMajor":0,"build":{"externalDependencies":["acme-client"]}}).to_string(), "dist/_manifest.json").unwrap()
    }

    #[test]
    fn round_trips_exact_producer_generation_and_external_dependencies() {
        let value = manifest("0.1.30-rc.1+native.7");
        assert_eq!(
            parse_extension_compatibility_manifest(
                &serialize_extension_compatibility_manifest(&value),
                "dist/_manifest.json"
            )
            .unwrap(),
            value
        );
        assert_eq!(value.build.unwrap().external_dependencies, ["acme-client"]);
    }

    #[test]
    fn producer_version_uses_semantic_precedence_including_prereleases() {
        let value = manifest("0.1.30-rc.2+producer");
        for consumer in ["0.1.30-rc.2+other", "0.1.30-rc.10", "0.1.30", "0.2.0"] {
            assert_eq!(
                check_extension_version_compatibility(&value, consumer, &[0]),
                None,
                "{consumer}"
            );
        }
        for consumer in ["0.1.29", "0.1.30-rc.1", "invalid", ""] {
            assert!(
                matches!(
                    check_extension_version_compatibility(&value, consumer, &[0]),
                    Some(ExtensionVersionIncompatibility::NewerProducer { .. })
                ),
                "{consumer}"
            );
        }
    }

    #[test]
    fn generation_requires_explicit_consumer_support_before_version_comparison() {
        let mut value = manifest("999.0.0");
        value.contract_major = 1;
        assert_eq!(
            check_extension_version_compatibility(&value, "invalid", &[0]),
            Some(ExtensionVersionIncompatibility::UnsupportedContract { contract_major: 1 })
        );
        assert_eq!(
            check_extension_version_compatibility(&value, "999.0.0", &[0, 1]),
            None
        );
    }

    #[test]
    fn obsolete_and_unknown_manifest_formats_require_rebuild() {
        for version in [1, 2, 4] {
            let error = parse_extension_compatibility_manifest(&json!({"kind":"eve-extension","formatVersion":version,"builtWithEve":"0.1.0","requires":{"tool":1}}).to_string(), "dist/_manifest.json").unwrap_err();
            assert!(matches!(
                error,
                ExtensionManifestError::UnsupportedFormat { .. }
            ));
            assert!(error.to_string().contains("Rebuild"));
        }
    }

    #[test]
    fn rejects_invalid_versions_generations_unknown_fields_and_dependencies() {
        for patch in [
            json!({"builtWithEve":"*"}),
            json!({"builtWithEve":"0.1"}),
            json!({"contractMajor":-1}),
            json!({"contractMajor":0.5}),
            json!({"requires":{}}),
            json!({"build":{"externalDependencies":[""]}}),
            json!({"build":{"externalDependencies":[],"unknown":true}}),
        ] {
            let mut value = serde_json::to_value(manifest("0.1.30")).unwrap();
            for (key, value_patch) in patch.as_object().unwrap() {
                value[key] = value_patch.clone();
            }
            assert!(
                parse_extension_compatibility_manifest(&value.to_string(), "dist/_manifest.json")
                    .is_err(),
                "{patch}"
            );
        }
    }
}
