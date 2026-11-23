//! Validates and binds configuration to each node's extension-owned runtime namespaces.
//!
//! Each hydrated module retains its logical mount ancestry. Namespace factories are memoized
//! independently from compiler evaluation, and callbacks restore their source scope on every
//! asynchronous poll. Typed configuration remains live only; durable descriptors keep source IDs.

use adam_compiler::manifest::{
    CompiledAgentManifest, CompiledExtensionMount, ROOT_COMPILED_AGENT_NODE_ID,
};
use adam_compiler::module_map::CompiledModuleMap;
use adam_compiler::source_graph::{AgentSourceBacking, AgentSourceOwner, CompiledModuleBinding};
use adam_definitions::Export;
use adam_definitions::extension::{BoundExtensionConfig, ExtensionConfigError};
use adam_definitions::extension_scope::ExtensionConfigScope;
use adam_protocol::JsonValue;
use std::collections::HashMap;

use crate::error::ResolveAgentError;

/// Creates independently scoped runtime namespaces for every node and logical mount.
/// Configuration values belong to this returned bundle, never a process-global package map.
pub fn bind_extension_mount_configs(
    manifest: &CompiledAgentManifest,
    module_map: &CompiledModuleMap,
) -> Result<CompiledModuleMap, ResolveAgentError> {
    let mut result = module_map.clone();
    let mut scopes: HashMap<String, NodeConfigs> = HashMap::new();
    let mut pending: Vec<_> =
        std::iter::once((ROOT_COMPILED_AGENT_NODE_ID, &manifest.node.resources, None))
            .chain(
                manifest
                    .subagents
                    .iter()
                    .map(|node| (node.node_id.as_str(), node.resources(), Some(node))),
            )
            .collect();
    while !pending.is_empty() {
        let Some(index) = pending.iter().position(|(_, _, child)| {
            child.is_none_or(|child| scopes.contains_key(&child.parent_node_id))
        }) else {
            return Err(ResolveAgentError::new(
                "Extension configuration requires an acyclic agent ancestry.",
            ));
        };
        let (node_id, resources, child) = pending.remove(index);
        let inherited = child
            .and_then(|child| {
                let parent = scopes.get(&child.parent_node_id)?;
                let namespace = parent
                    .bindings
                    .get(&child.source_id)
                    .and_then(binding_namespace)
                    .or(match &child.owner {
                        AgentSourceOwner::Extension { namespace, .. } => Some(namespace.as_str()),
                        _ => None,
                    });
                namespace.map(|namespace| {
                    scope_for_namespace(parent.inherited.clone(), &parent.mounts, namespace)
                })
            })
            .unwrap_or_default();
        let node = module_map.nodes.get(node_id).ok_or_else(|| {
            ResolveAgentError::new("Missing extension configuration node.").with_node(node_id)
        })?;
        let mut mounts: Vec<_> = resources.extension_mounts.iter().collect();
        mounts.sort_by_key(|mount| mount.namespace.len());
        let mut configs = Vec::new();
        for mount in mounts {
            let parent_namespace = resources
                .bindings
                .get(&mount.mount_source_id)
                .and_then(binding_namespace)
                .map(str::to_string);
            let enclosing = parent_namespace
                .as_deref()
                .map(|namespace| scope_for_namespace(inherited.clone(), &configs, namespace))
                .unwrap_or_else(|| inherited.clone());
            let Some(value) = node
                .modules
                .get(&mount.mount_source_id)
                .and_then(|namespace| namespace.get("default"))
            else {
                return Err(ResolveAgentError::at(
                    "Missing extension mount module.",
                    &mount.mount_logical_path,
                    &mount.mount_source_id,
                ));
            };
            let at = |message: String| {
                ResolveAgentError::at(message, &mount.mount_logical_path, &mount.mount_source_id)
            };
            let export = value
                .scoped(enclosing)
                .materialize()
                .map_err(|error| at(format!("Failed to load the extension mount: {error}")))?;
            let Export::Extension(mounted) = export else {
                return Err(at("Expected an extension mount definition.".into()));
            };
            if mounted.package.package_name != mount.package_name {
                return Err(at(
                    "Extension mount package identity differs from the compiled manifest.".into(),
                ));
            }
            let config_json =
                validate_extension_config(mounted.package.config_schema, &mounted.config_json)
                    .map_err(|error| at(error.to_string()))?;
            configs.push(MountConfig {
                state_mount_id: adam_context::state::state_mount_id(
                    node_id,
                    &mount.mount_logical_path,
                ),
                mount: mount.clone(),
                parent_namespace,
                config: BoundExtensionConfig {
                    package_name: mount.package_name.clone(),
                    config_json,
                    config: mounted.config.clone(),
                },
            });
        }
        let target = result.nodes.get_mut(node_id).expect("cloned node exists");
        for (source_id, namespace) in &mut target.modules {
            let scope = resources
                .bindings
                .get(source_id)
                .and_then(binding_namespace)
                .map(|namespace| scope_for_namespace(inherited.clone(), &configs, namespace))
                .unwrap_or_else(|| inherited.clone());
            *namespace = namespace.scoped(scope);
        }
        scopes.insert(
            node_id.to_string(),
            NodeConfigs {
                inherited,
                mounts: configs,
                bindings: resources.bindings.clone(),
            },
        );
    }
    Ok(result)
}

struct NodeConfigs {
    inherited: ExtensionConfigScope,
    mounts: Vec<MountConfig>,
    bindings: indexmap::IndexMap<String, CompiledModuleBinding>,
}

fn binding_namespace(binding: &CompiledModuleBinding) -> Option<&str> {
    if let AgentSourceBacking::Filesystem {
        extension_scope: Some(scope),
        ..
    } = &binding.backing
    {
        return Some(&scope.namespace);
    }
    match &binding.owner {
        AgentSourceOwner::Extension { namespace, .. } => Some(namespace),
        _ => None,
    }
}

struct MountConfig {
    state_mount_id: String,
    mount: CompiledExtensionMount,
    parent_namespace: Option<String>,
    config: BoundExtensionConfig,
}

fn scope_for_namespace(
    inherited: ExtensionConfigScope,
    configs: &[MountConfig],
    namespace: &str,
) -> ExtensionConfigScope {
    // Namespace strings are public names, not ancestry: a root alias may itself contain `__`.
    // Follow the declaring source's explicit scope instead of interpreting a name prefix.
    let mut lineage = Vec::new();
    let mut current = Some(namespace);
    while let Some(namespace) = current {
        let Some(config) = configs
            .iter()
            .find(|config| config.mount.namespace == namespace)
        else {
            break;
        };
        if lineage.len() == configs.len() {
            // Compiler-owned source ancestry is acyclic. Never loop on malformed metadata.
            return ExtensionConfigScope::default();
        }
        lineage.push(config);
        current = config.parent_namespace.as_deref();
    }
    lineage.into_iter().rev().fold(inherited, |scope, config| {
        scope.with_state_mount(
            config.state_mount_id.clone(),
            config.mount.namespace.clone(),
            config.mount.package_namespace.clone(),
            config.config.clone(),
        )
    })
}

/// Validates bound config values against an extension's declared JSON Schema, applying schema
/// defaults first (eve `validateConfig`). No schema binds `{}`; a schema that does not compile
/// is rejected, as eve rejects a schema it cannot validate synchronously.
pub fn validate_extension_config(
    schema: Option<&str>,
    values: &JsonValue,
) -> Result<JsonValue, ExtensionConfigError> {
    let Some(schema) = schema else {
        return Ok(JsonValue::Object(Default::default()));
    };
    let schema: JsonValue = serde_json::from_str(schema).map_err(|error| {
        ExtensionConfigError(format!(
            "Extension config schema is not valid JSON: {error}"
        ))
    })?;
    let validator = jsonschema::validator_for(&schema).map_err(|error| {
        ExtensionConfigError(format!(
            "Extension config schema is not a valid JSON Schema: {error}"
        ))
    })?;
    let mut value = if values.is_null() {
        JsonValue::Object(Default::default())
    } else {
        values.clone()
    };
    apply_schema_defaults(&schema, &mut value);
    let issues: Vec<String> = validator
        .iter_errors(&value)
        .map(|error| {
            let path = error
                .instance_path()
                .segments()
                .map(|segment| match segment {
                    jsonschema::paths::LocationSegment::Property(name) => name.into_owned(),
                    jsonschema::paths::LocationSegment::Index(index) => index.to_string(),
                })
                .collect::<Vec<_>>()
                .join(".");
            if path.is_empty() {
                error.to_string()
            } else {
                format!("{path}: {error}")
            }
        })
        .collect();
    if !issues.is_empty() {
        return Err(ExtensionConfigError(format!(
            "Invalid extension config: {}",
            issues.join("; ")
        )));
    }
    Ok(value)
}

/// Fills missing object properties from their schema `default`s, recursing into nested object
/// schemas (zod's `.default()` applied during parse).
fn apply_schema_defaults(schema: &JsonValue, value: &mut JsonValue) {
    let (Some(properties), Some(object)) = (
        schema.get("properties").and_then(JsonValue::as_object),
        value.as_object_mut(),
    ) else {
        return;
    };
    for (name, property_schema) in properties {
        if !object.contains_key(name)
            && let Some(default) = property_schema.get("default")
        {
            object.insert(name.clone(), default.clone());
        }
        if let Some(child) = object.get_mut(name) {
            apply_schema_defaults(property_schema, child);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn mount_alias_prefixes_do_not_grant_an_enclosing_packages_config() {
        fn mounted(namespace: &str, package: &str, parent: Option<&str>) -> MountConfig {
            MountConfig {
                state_mount_id: format!("root:extensions/{namespace}.rs"),
                mount: CompiledExtensionMount {
                    external_dependencies: vec![],
                    mount_logical_path: format!("extensions/{namespace}.rs"),
                    mount_source_id: namespace.into(),
                    namespace: namespace.into(),
                    package_name: package.into(),
                    package_namespace: package.into(),
                    source_root: format!("/packages/{package}"),
                },
                parent_namespace: parent.map(str::to_string),
                config: BoundExtensionConfig {
                    package_name: package.into(),
                    config_json: json!({"value":namespace}),
                    config: std::sync::Arc::new(()),
                },
            }
        }
        let siblings = [mounted("a", "outer", None), mounted("a__b", "inner", None)];
        let scope = scope_for_namespace(ExtensionConfigScope::default(), &siblings, "a__b");
        assert!(scope.for_package("outer").is_none());
        assert_eq!(
            scope.for_package("inner").unwrap().config_json["value"],
            "a__b"
        );
        let nested = [
            mounted("a", "outer", None),
            mounted("a__b", "inner", Some("a")),
        ];
        let scope = scope_for_namespace(ExtensionConfigScope::default(), &nested, "a__b");
        assert_eq!(
            scope.for_package("outer").unwrap().config_json["value"],
            "a"
        );
    }

    const TOOLKIT_SCHEMA: &str = r#"{
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "properties": {
            "apiKey": { "type": "string" },
            "tier": { "type": "string", "default": "free" }
        },
        "required": ["apiKey"]
    }"#;

    #[test]
    fn applies_defaults_from_the_schema() {
        assert_eq!(
            validate_extension_config(Some(TOOLKIT_SCHEMA), &json!({"apiKey": "sk-456"})),
            Ok(json!({"apiKey": "sk-456", "tier": "free"}))
        );
    }

    #[test]
    fn lets_a_bound_value_override_a_default() {
        assert_eq!(
            validate_extension_config(Some(TOOLKIT_SCHEMA), &json!({"apiKey": "k", "tier": "pro"})),
            Ok(json!({"apiKey": "k", "tier": "pro"}))
        );
    }

    #[test]
    fn applies_nested_defaults() {
        let schema = r#"{"type":"object","properties":{"limits":{"type":"object","default":{},"properties":{"pageSize":{"type":"number","default":50}}}}}"#;
        assert_eq!(
            validate_extension_config(Some(schema), &json!({})),
            Ok(json!({"limits": {"pageSize": 50}}))
        );
    }

    #[test]
    fn rejects_a_missing_required_field() {
        let error = validate_extension_config(Some(TOOLKIT_SCHEMA), &json!({})).unwrap_err();
        assert!(error.0.starts_with("Invalid extension config: "), "{error}");
        assert!(error.0.contains("apiKey"), "{error}");
    }

    #[test]
    fn rejects_a_wrong_typed_value_with_its_path() {
        let schema = r#"{"type":"object","properties":{"pageSize":{"type":"number"}}}"#;
        let error =
            validate_extension_config(Some(schema), &json!({"pageSize": "nope"})).unwrap_err();
        assert!(
            error.0.starts_with("Invalid extension config: pageSize: "),
            "{error}"
        );
    }

    #[test]
    fn binds_an_empty_config_without_a_schema() {
        assert_eq!(
            validate_extension_config(None, &json!({"ignored": true})),
            Ok(json!({}))
        );
    }

    #[test]
    fn rejects_a_schema_that_cannot_be_compiled() {
        assert!(
            validate_extension_config(Some("not json"), &json!({}))
                .unwrap_err()
                .0
                .contains("not valid JSON")
        );
        assert!(
            validate_extension_config(Some(r#"{"type": 12}"#), &json!({}))
                .unwrap_err()
                .0
                .contains("not a valid JSON Schema")
        );
    }
}
