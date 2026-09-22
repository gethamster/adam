//! Binds every mounted extension's configuration when a compiled agent is hydrated.
//!
//! eve evaluates each mount module (`agent/extensions/<ns>.ts`, `export default crm({ apiKey })`)
//! while hydrating the compiled module map (`internal/authored-module-map-loader.ts`
//! `hydrateCompiledNodeScope`, with the mount's `packageNamespace` as the ambient config scope).
//! Evaluating it calls the extension handle, which validates the values against the extension's
//! declared schema — applying defaults, rejecting async schemas, and throwing
//! `Invalid extension config: <path>: <message>; ...` — and stores the result in the
//! process-global config registry under the package namespace
//! (`public/definitions/extension.ts`). The extension's own tools, hooks and connections then read
//! it back through `extension.config`.
//!
//! adam's mount module (`adam::mount!(pkg, Config { .. })`) yields an
//! [`adam_definitions::Export::Extension`]; [`bind_extension_mount_configs`] materializes each
//! node's mounts, validates `config_json` against the package's JSON Schema
//! ([`adam_definitions::ExtensionPackage::config_schema`], the analogue of eve's zod `config`
//! schema), applies schema defaults, and binds the result with
//! [`adam_definitions::bind_extension_config`]. Extension code reads it back with
//! [`adam_definitions::ExtensionPackage::config`].

use std::sync::Arc;

use adam_compiler::manifest::{
    CompiledAgentManifest, CompiledExtensionMount, ROOT_COMPILED_AGENT_NODE_ID,
};
use adam_compiler::module_map::CompiledModuleMap;
use adam_definitions::Export;
use adam_definitions::extension::{ExtensionConfigError, bind_extension_config};
use adam_protocol::JsonValue;

use crate::error::ResolveAgentError;

/// Materializes, validates and binds every extension mount across the root node and its
/// subagents, in manifest order (a later mount of the same package replaces an earlier binding,
/// as in eve).
pub fn bind_extension_mount_configs(
    manifest: &CompiledAgentManifest,
    module_map: &CompiledModuleMap,
) -> Result<(), ResolveAgentError> {
    let nodes = std::iter::once((
        ROOT_COMPILED_AGENT_NODE_ID,
        &manifest.node.resources.extension_mounts,
    ))
    .chain(manifest.subagents.iter().map(|subagent| {
        (
            subagent.node_id.as_str(),
            &subagent.resources().extension_mounts,
        )
    }));
    for (node_id, mounts) in nodes {
        for mount in mounts {
            bind_mount(module_map, node_id, mount)?;
        }
    }
    Ok(())
}

fn bind_mount(
    module_map: &CompiledModuleMap,
    node_id: &str,
    mount: &CompiledExtensionMount,
) -> Result<(), ResolveAgentError> {
    let Some(value) = module_map
        .nodes
        .get(node_id)
        .and_then(|scope| scope.modules.get(&mount.mount_source_id))
        .and_then(|namespace| namespace.get("default"))
    else {
        return Ok(());
    };
    let at = |message: String| {
        ResolveAgentError::at(message, &mount.mount_logical_path, &mount.mount_source_id)
    };
    let export = value.materialize().map_err(|error| {
        at(format!(
            "Failed to load the extension mount \"{}\": {error}",
            mount.mount_logical_path
        ))
    })?;
    let Export::Extension(mounted) = export else {
        return Ok(());
    };
    let config_json =
        validate_extension_config(mounted.package.config_schema, &mounted.config_json)
            .map_err(|error| at(error.to_string()))?;
    bind_extension_config(
        &mount.package_namespace,
        mounted.package.package_name,
        config_json,
        Arc::clone(&mounted.config),
    );
    Ok(())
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
