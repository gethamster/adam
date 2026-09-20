//! Extension distribution compatibility manifests (`compiler/extension-compatibility.ts`).

use std::collections::BTreeMap;

use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::collate::locale_compare;

/// Stable kind for an extension distribution compatibility manifest.
pub const EXTENSION_COMPATIBILITY_MANIFEST_KIND: &str = "eve-extension";
/// Current compatibility-manifest JSON format.
pub const EXTENSION_COMPATIBILITY_MANIFEST_FORMAT_VERSION: u32 = 2;
/// Filename emitted at the root of an extension's agent-shaped dist tree.
pub const EXTENSION_COMPATIBILITY_MANIFEST_FILENAME: &str = "_manifest.json";

/// One independently versioned extension-facing contract.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExtensionCapabilityContract {
    pub current: u32,
    pub supported: &'static [u32],
    pub dropped: &'static [(u32, &'static str)],
}

const TASK_EXEC_DELEGATED_REMOVED: &str =
    "TaskExec.delegated was removed; migrate to workflow-backed background tools";
const BACKGROUND_DEFINE_TOOL_REMOVED: &str = "Background defineTool and TaskExec were removed; use defineWorkflowTool for durable background work.";
const BACKGROUND_DYNAMIC_REMOVED: &str = "Background dynamic tools were removed; use a static defineWorkflowTool for durable background work.";
const DELTAS: &str =
    "Message and reasoning append events now expose deltas instead of cumulative snapshots.";
const EXPERIMENTAL_WORKFLOW_REMOVED: &str = "experimental_workflow and eve/tools/workflow were removed; migrate to the workflow factory from eve/tools/workflow";
const LEGACY_HISTORY_REMOVED: &str = "Legacy session history migration was removed; user-role messages require current provenance kinds.";
const EVALUATE_REMOVED: &str = "eve/experimental/evaluate was removed; import evaluate from eve/ai";
const AUTO_MODEL_REMOVED: &str =
    "autoModel and eve/experimental/evaluate were removed; import auto from eve/models";
const WORKFLOW_MAX_SUBAGENTS_REMOVED: &str = "workflowMaxSubagents was removed with experimental_workflow; configure generated-program limits with the workflow factory";
const CONTINUATION_REKEY_REMOVED: &str = "Continuation rekey was removed; channel extensions must use additive continuation.alias instead.";
const TASK_VIEWS_EXECUTOR: &str =
    "Task views no longer expose executor bindings; background work is owned by workflow runs.";
const PERSISTENT_SUBAGENT_DEFAULT: &str =
    "Persistent subagent sessions are now the default and the experimental opt-in was removed";
const INSTRUMENTATION_PROVIDERS_REMOVED: &str = "Removed experimental.instrumentationProviders; instrumentation is now always enabled for root agents.";
const MODEL_IDENTITY_MOVED: &str =
    "Model identity moved from session.started runtime metadata to step.started call attribution.";

/// Every extension-facing capability contract, in eve's declaration order.
pub const EXTENSION_CAPABILITY_CONTRACTS: &[(&str, ExtensionCapabilityContract)] = &[
    (
        "extension",
        ExtensionCapabilityContract {
            current: 1,
            supported: &[1],
            dropped: &[],
        },
    ),
    (
        "tool",
        ExtensionCapabilityContract {
            current: 53,
            supported: &[
                1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 29, 30, 31, 32, 34, 35, 53,
            ],
            dropped: &[
                (14, TASK_EXEC_DELEGATED_REMOVED),
                (15, "TaskExec replaces stageEffect with send"),
                (16, TASK_EXEC_DELEGATED_REMOVED),
                (17, TASK_EXEC_DELEGATED_REMOVED),
                (18, TASK_EXEC_DELEGATED_REMOVED),
                (19, TASK_EXEC_DELEGATED_REMOVED),
                (20, TASK_EXEC_DELEGATED_REMOVED),
                (21, TASK_EXEC_DELEGATED_REMOVED),
                (22, TASK_EXEC_DELEGATED_REMOVED),
                (23, TASK_EXEC_DELEGATED_REMOVED),
                (24, TASK_EXEC_DELEGATED_REMOVED),
                (25, TASK_EXEC_DELEGATED_REMOVED),
                (26, "Background tools now use task yield descriptors"),
                (27, TASK_EXEC_DELEGATED_REMOVED),
                (28, BACKGROUND_DEFINE_TOOL_REMOVED),
                (
                    33,
                    "ctx.agent now accepts the subagent name as its first argument, derives invocation identity internally, and infers structured output types",
                ),
                (36, EXPERIMENTAL_WORKFLOW_REMOVED),
                (37, EXPERIMENTAL_WORKFLOW_REMOVED),
                (38, EXPERIMENTAL_WORKFLOW_REMOVED),
                (39, EXPERIMENTAL_WORKFLOW_REMOVED),
                (
                    40,
                    "runWorkflowProgram was made internal; use the workflow factory from eve/tools/workflow",
                ),
                (
                    41,
                    "workflow no longer accepts agents and its options argument is optional; use workflow() or workflow({ maxSubagents })",
                ),
                (42, LEGACY_HISTORY_REMOVED),
                (43, LEGACY_HISTORY_REMOVED),
                (44, BACKGROUND_DEFINE_TOOL_REMOVED),
                (45, BACKGROUND_DEFINE_TOOL_REMOVED),
                (46, BACKGROUND_DEFINE_TOOL_REMOVED),
                (47, EVALUATE_REMOVED),
                (48, EVALUATE_REMOVED),
                (49, BACKGROUND_DEFINE_TOOL_REMOVED),
                (50, BACKGROUND_DEFINE_TOOL_REMOVED),
                (51, BACKGROUND_DEFINE_TOOL_REMOVED),
                (52, BACKGROUND_DEFINE_TOOL_REMOVED),
            ],
        },
    ),
    (
        "dynamicTool",
        ExtensionCapabilityContract {
            current: 51,
            supported: &[
                1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 22, 31, 32,
                33, 51,
            ],
            dropped: &[
                (21, DELTAS),
                (23, TASK_EXEC_DELEGATED_REMOVED),
                (24, TASK_EXEC_DELEGATED_REMOVED),
                (25, TASK_EXEC_DELEGATED_REMOVED),
                (26, "Background tools now use task yield descriptors"),
                (27, TASK_EXEC_DELEGATED_REMOVED),
                (28, BACKGROUND_DYNAMIC_REMOVED),
                (29, BACKGROUND_DYNAMIC_REMOVED),
                (30, BACKGROUND_DYNAMIC_REMOVED),
                (34, LEGACY_HISTORY_REMOVED),
                (35, WORKFLOW_MAX_SUBAGENTS_REMOVED),
                (36, WORKFLOW_MAX_SUBAGENTS_REMOVED),
                (37, WORKFLOW_MAX_SUBAGENTS_REMOVED),
                (38, WORKFLOW_MAX_SUBAGENTS_REMOVED),
                (39, LEGACY_HISTORY_REMOVED),
                (40, LEGACY_HISTORY_REMOVED),
                (41, BACKGROUND_DYNAMIC_REMOVED),
                (42, AUTO_MODEL_REMOVED),
                (43, AUTO_MODEL_REMOVED),
                (44, AUTO_MODEL_REMOVED),
                (45, AUTO_MODEL_REMOVED),
                (46, AUTO_MODEL_REMOVED),
                (47, AUTO_MODEL_REMOVED),
                (48, BACKGROUND_DYNAMIC_REMOVED),
                (49, BACKGROUND_DYNAMIC_REMOVED),
                (50, BACKGROUND_DYNAMIC_REMOVED),
            ],
        },
    ),
    (
        "channel",
        ExtensionCapabilityContract {
            current: 27,
            supported: &[
                1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 13, 14, 15, 16, 17, 18, 27,
            ],
            dropped: &[
                (12, DELTAS),
                (19, CONTINUATION_REKEY_REMOVED),
                (20, CONTINUATION_REKEY_REMOVED),
                (21, CONTINUATION_REKEY_REMOVED),
                (22, CONTINUATION_REKEY_REMOVED),
                (23, TASK_VIEWS_EXECUTOR),
                (24, TASK_VIEWS_EXECUTOR),
                (25, TASK_VIEWS_EXECUTOR),
                (26, TASK_VIEWS_EXECUTOR),
            ],
        },
    ),
    (
        "schedule",
        ExtensionCapabilityContract {
            current: 14,
            supported: &[1, 2, 3, 4, 6, 7, 8, 9, 10, 11, 12, 13, 14],
            dropped: &[(5, DELTAS)],
        },
    ),
    (
        "subagent",
        ExtensionCapabilityContract {
            current: 19,
            supported: &[3, 4, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 19],
            dropped: &[
                (1, PERSISTENT_SUBAGENT_DEFAULT),
                (2, PERSISTENT_SUBAGENT_DEFAULT),
                (5, DELTAS),
                (17, INSTRUMENTATION_PROVIDERS_REMOVED),
                (18, INSTRUMENTATION_PROVIDERS_REMOVED),
            ],
        },
    ),
    (
        "connection",
        ExtensionCapabilityContract {
            current: 23,
            supported: &[
                1, 2, 3, 4, 5, 6, 7, 8, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23,
            ],
            dropped: &[
                (
                    9,
                    "Dynamic connection resolvers no longer receive conversation or channel continuation data",
                ),
                (10, DELTAS),
            ],
        },
    ),
    (
        "hook",
        ExtensionCapabilityContract {
            current: 24,
            supported: &[10, 11, 12, 13, 14, 15, 17, 18, 19, 20, 21, 22, 23, 24],
            dropped: &[
                (1, MODEL_IDENTITY_MOVED),
                (2, MODEL_IDENTITY_MOVED),
                (3, MODEL_IDENTITY_MOVED),
                (4, MODEL_IDENTITY_MOVED),
                (5, MODEL_IDENTITY_MOVED),
                (6, MODEL_IDENTITY_MOVED),
                (7, MODEL_IDENTITY_MOVED),
                (8, MODEL_IDENTITY_MOVED),
                (9, MODEL_IDENTITY_MOVED),
                (16, DELTAS),
            ],
        },
    ),
    (
        "skill",
        ExtensionCapabilityContract {
            current: 1,
            supported: &[1],
            dropped: &[],
        },
    ),
    (
        "dynamicSkill",
        ExtensionCapabilityContract {
            current: 21,
            supported: &[
                1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 14, 15, 16, 17, 18, 19, 20, 21,
            ],
            dropped: &[(13, DELTAS)],
        },
    ),
    (
        "instructions",
        ExtensionCapabilityContract {
            current: 2,
            supported: &[1, 2],
            dropped: &[],
        },
    ),
    (
        "dynamicInstructions",
        ExtensionCapabilityContract {
            current: 22,
            supported: &[
                1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 15, 16, 17, 18, 19, 20, 21, 22,
            ],
            dropped: &[(14, DELTAS)],
        },
    ),
    (
        "config",
        ExtensionCapabilityContract {
            current: 1,
            supported: &[1],
            dropped: &[],
        },
    ),
    (
        "state",
        ExtensionCapabilityContract {
            current: 6,
            supported: &[1, 2, 3, 4, 5, 6],
            dropped: &[],
        },
    ),
];

/// Looks up one capability contract by name.
pub fn extension_capability_contract(
    capability: &str,
) -> Option<&'static ExtensionCapabilityContract> {
    EXTENSION_CAPABILITY_CONTRACTS
        .iter()
        .find(|(name, _)| *name == capability)
        .map(|(_, contract)| contract)
}

/// Current producer contract version for each extension-facing capability.
pub fn extension_capability_versions() -> IndexMap<&'static str, u32> {
    EXTENSION_CAPABILITY_CONTRACTS
        .iter()
        .map(|(name, contract)| (*name, contract.current))
        .collect()
}

/// Capability contract versions this release can consume.
pub fn extension_capability_support() -> BTreeMap<String, Vec<u32>> {
    EXTENSION_CAPABILITY_CONTRACTS
        .iter()
        .map(|(name, contract)| (name.to_string(), contract.supported.to_vec()))
        .collect()
}

/// Build metadata carried by format-version-2 compatibility manifests.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExtensionCompatibilityBuild {
    pub external_dependencies: Vec<String>,
}

/// Compatibility-only metadata emitted by `extension build`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExtensionCompatibilityManifest {
    pub kind: String,
    pub format_version: u32,
    /// Diagnostic producer version; capability requirements decide compatibility.
    pub built_with_eve: String,
    pub requires: IndexMap<String, u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub build: Option<ExtensionCompatibilityBuild>,
}

/// One requirement the consuming framework cannot satisfy.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnsupportedExtensionCapability {
    pub capability: String,
    pub required_version: u64,
    pub supported_versions: Vec<u32>,
}

/// Serializes a compatibility manifest deterministically.
pub fn serialize_extension_compatibility_manifest(
    manifest: &ExtensionCompatibilityManifest,
) -> String {
    format!(
        "{}\n",
        serde_json::to_string_pretty(manifest).expect("compatibility manifest serializes")
    )
}

/// Parses and validates compatibility-manifest JSON with the strictness of eve's zod schema.
pub fn parse_extension_compatibility_manifest(
    raw: &str,
    manifest_path: &str,
) -> Result<ExtensionCompatibilityManifest, String> {
    let value: Value = serde_json::from_str(raw).map_err(|error| {
        format!("Extension compatibility manifest \"{manifest_path}\" is not valid JSON: {error}")
    })?;
    validate(&value).map_err(|detail| {
        format!("Extension compatibility manifest \"{manifest_path}\" is invalid. {detail}")
    })
}

fn validate(value: &Value) -> Result<ExtensionCompatibilityManifest, String> {
    let object = value
        .as_object()
        .ok_or_else(|| "Expected object".to_string())?;
    let kind = object
        .get("kind")
        .and_then(Value::as_str)
        .filter(|kind| *kind == EXTENSION_COMPATIBILITY_MANIFEST_KIND)
        .ok_or_else(|| format!("Invalid literal value, expected \"{EXTENSION_COMPATIBILITY_MANIFEST_KIND}\" at \"kind\""))?;
    let format_version = object
        .get("formatVersion")
        .and_then(Value::as_u64)
        .filter(|version| {
            *version == 1 || *version == u64::from(EXTENSION_COMPATIBILITY_MANIFEST_FORMAT_VERSION)
        })
        .ok_or_else(|| "Invalid literal value at \"formatVersion\"".to_string())?;
    let built_with_eve = object
        .get("builtWithEve")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            "String must contain at least 1 character(s) at \"builtWithEve\"".to_string()
        })?;
    let requires_value = object
        .get("requires")
        .and_then(Value::as_object)
        .ok_or_else(|| "Expected object at \"requires\"".to_string())?;
    let mut requires = IndexMap::new();
    for (capability, version) in requires_value {
        let version = version
            .as_u64()
            .filter(|v| *v > 0 && version.as_f64().is_some_and(|f| f.fract() == 0.0))
            .ok_or_else(|| format!("Expected positive integer at \"requires.{capability}\""))?;
        requires.insert(capability.clone(), version);
    }
    let mut allowed_keys = vec!["kind", "formatVersion", "builtWithEve", "requires"];
    let mut build = None;
    if format_version == 2 {
        allowed_keys.push("build");
        if let Some(build_value) = object.get("build") {
            let build_object = build_value
                .as_object()
                .ok_or_else(|| "Expected object at \"build\"".to_string())?;
            for key in build_object.keys() {
                if key != "externalDependencies" {
                    return Err(format!(
                        "Unrecognized key(s) in object: '{key}' at \"build\""
                    ));
                }
            }
            let dependencies = build_object
                .get("externalDependencies")
                .and_then(Value::as_array)
                .ok_or_else(|| "Expected array at \"build.externalDependencies\"".to_string())?;
            let mut external_dependencies = Vec::new();
            for dependency in dependencies {
                let dependency = dependency
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| "String must contain at least 1 character(s) at \"build.externalDependencies\"".to_string())?;
                external_dependencies.push(dependency.to_string());
            }
            build = Some(ExtensionCompatibilityBuild {
                external_dependencies,
            });
        }
    }
    for key in object.keys() {
        if !allowed_keys.contains(&key.as_str()) {
            return Err(format!("Unrecognized key(s) in object: '{key}'"));
        }
    }
    Ok(ExtensionCompatibilityManifest {
        kind: kind.to_string(),
        format_version: format_version as u32,
        built_with_eve: built_with_eve.to_string(),
        requires,
        build,
    })
}

/// Finds unknown or unsupported capability requirements without executing extension code.
pub fn find_unsupported_extension_capabilities(
    manifest: &ExtensionCompatibilityManifest,
    support: &BTreeMap<String, Vec<u32>>,
) -> Vec<UnsupportedExtensionCapability> {
    let mut unsupported: Vec<UnsupportedExtensionCapability> = manifest
        .requires
        .iter()
        .filter_map(|(capability, required_version)| {
            let supported_versions = support.get(capability).cloned().unwrap_or_default();
            let is_supported = u32::try_from(*required_version)
                .map(|version| supported_versions.contains(&version))
                .unwrap_or(false);
            if is_supported {
                None
            } else {
                Some(UnsupportedExtensionCapability {
                    capability: capability.clone(),
                    required_version: *required_version,
                    supported_versions,
                })
            }
        })
        .collect();
    unsupported.sort_by(|left, right| locale_compare(&left.capability, &right.capability));
    unsupported
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_v1_and_v2_manifests() {
        let v1 = parse_extension_compatibility_manifest(
            r#"{"kind":"eve-extension","formatVersion":1,"builtWithEve":"1.0.0","requires":{"tool":53}}"#,
            "/x/_manifest.json",
        )
        .unwrap();
        assert_eq!(v1.format_version, 1);
        assert!(v1.build.is_none());
        let v2 = parse_extension_compatibility_manifest(
            r#"{"kind":"eve-extension","formatVersion":2,"builtWithEve":"1.0.0","requires":{"tool":53},"build":{"externalDependencies":["sharp"]}}"#,
            "/x/_manifest.json",
        )
        .unwrap();
        assert_eq!(v2.build.unwrap().external_dependencies, ["sharp"]);
        assert!(
            parse_extension_compatibility_manifest("not json", "/x/_manifest.json")
                .unwrap_err()
                .starts_with(
                    "Extension compatibility manifest \"/x/_manifest.json\" is not valid JSON:"
                )
        );
        assert!(
            parse_extension_compatibility_manifest(r#"{"kind":"other"}"#, "/x/_manifest.json")
                .unwrap_err()
                .starts_with("Extension compatibility manifest \"/x/_manifest.json\" is invalid.")
        );
    }

    #[test]
    fn finds_unsupported_capabilities_sorted() {
        let manifest = parse_extension_compatibility_manifest(
            r#"{"kind":"eve-extension","formatVersion":1,"builtWithEve":"1.0.0","requires":{"tool":14,"channel":27,"alpha":1}}"#,
            "/x/_manifest.json",
        )
        .unwrap();
        let unsupported =
            find_unsupported_extension_capabilities(&manifest, &extension_capability_support());
        assert_eq!(unsupported.len(), 2);
        assert_eq!(unsupported[0].capability, "alpha");
        assert!(unsupported[0].supported_versions.is_empty());
        assert_eq!(unsupported[1].capability, "tool");
        assert_eq!(unsupported[1].required_version, 14);
    }
}
