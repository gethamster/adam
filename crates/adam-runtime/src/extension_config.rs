//! Validates and binds configuration to each node's extension-owned runtime namespaces.
//!
//! Each hydrated module retains its logical mount ancestry. Namespace factories are memoized
//! independently from compiler evaluation, and callbacks restore their source scope on every
//! asynchronous poll. Typed configuration remains live only; durable descriptors keep source IDs.

use adam_compiler::manifest::{
    CompiledAgentManifest, CompiledExtensionMount, ROOT_COMPILED_AGENT_NODE_ID,
};
use adam_compiler::module_map::CompiledModuleMap;
use adam_definitions::Export;
use adam_definitions::extension::{BoundExtensionConfig, ExtensionConfigError};
use adam_definitions::extension_scope::ExtensionConfigScope;
use adam_protocol::JsonValue;

use crate::error::ResolveAgentError;

/// Creates independently scoped runtime namespaces for every node and logical mount.
/// Configuration values belong to this returned bundle, never a process-global package map.
pub fn bind_extension_mount_configs(
    manifest: &CompiledAgentManifest,
    module_map: &CompiledModuleMap,
) -> Result<CompiledModuleMap, ResolveAgentError> {
    let mut result = module_map.clone();
    let nodes = std::iter::once((ROOT_COMPILED_AGENT_NODE_ID, &manifest.node.resources)).chain(
        manifest
            .subagents
            .iter()
            .map(|node| (node.node_id.as_str(), node.resources())),
    );
    for (node_id, resources) in nodes {
        let Some(node) = module_map.nodes.get(node_id) else {
            continue;
        };
        let mut mounts: Vec<_> = resources.extension_mounts.iter().collect();
        mounts.sort_by_key(|mount| mount.namespace.len());
        let mut configs = Vec::new();
        for mount in mounts {
            let enclosing = scope_for_namespace(&configs, &mount.namespace, false);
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
            configs.push((
                mount.clone(),
                BoundExtensionConfig {
                    package_name: mount.package_name.clone(),
                    config_json,
                    config: mounted.config.clone(),
                },
            ));
        }
        let target = result.nodes.get_mut(node_id).expect("cloned node exists");
        for (source_id, namespace) in &mut target.modules {
            let scope = resources
                .bindings
                .get(source_id)
                .and_then(|binding| match &binding.owner {
                    adam_compiler::source_graph::AgentSourceOwner::Extension {
                        namespace, ..
                    } => Some(scope_for_namespace(&configs, namespace, true)),
                    _ => None,
                })
                .unwrap_or_default();
            *namespace = namespace.scoped(scope);
        }
    }
    Ok(result)
}

fn scope_for_namespace(
    configs: &[(CompiledExtensionMount, BoundExtensionConfig)],
    namespace: &str,
    include_self: bool,
) -> ExtensionConfigScope {
    configs
        .iter()
        .filter(|(mount, _)| {
            (include_self && mount.namespace == namespace)
                || namespace.starts_with(&format!("{}__", mount.namespace))
        })
        .fold(ExtensionConfigScope::default(), |scope, (mount, config)| {
            scope.with_mount(
                mount.namespace.clone(),
                mount.package_namespace.clone(),
                config.clone(),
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
