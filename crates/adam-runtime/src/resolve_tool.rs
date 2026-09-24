//! Tool resolution (`runtime/resolve-tool.ts`).

use std::sync::Arc;

use adam_compiler::manifest::CompiledToolDefinition;
use adam_compiler::module_map::CompiledModuleMap;
use adam_compiler::source_graph::AgentSourceOwner;
use adam_definitions::Export;
use adam_definitions::tool_result::{DefinitionSourceEntry, register_definition_source};

use crate::error::ResolveAgentError;
use crate::resolve_helpers::{
    create_resolved_module_source_ref, describe, load_resolved_module_export,
};
use crate::types::ResolvedToolDefinition;

/// Resolves one compiled authored tool into a runtime-owned definition with live callbacks
/// reattached from the linked module. A tool without an executor is surfaced without a
/// definition.
pub fn resolve_tool_definition(
    definition: &CompiledToolDefinition,
    module_map: &CompiledModuleMap,
    node_id: Option<&str>,
    owner: AgentSourceOwner,
) -> Result<ResolvedToolDefinition, ResolveAgentError> {
    let source = create_resolved_module_source_ref(
        &definition.source_id,
        &definition.logical_path,
        definition.export_name.as_deref(),
    );
    if !definition.has_execute {
        register_tool_definition_source(definition, &format!("tool:{}", definition.description));
        return Ok(ResolvedToolDefinition {
            name: definition.name.clone(),
            description: definition.description.clone(),
            definition: None,
            compiled: Arc::new(definition.clone()),
            owner,
            source,
        });
    }
    let export = load_resolved_module_export(module_map, node_id, &source, "tool")?;
    let tool = match export {
        Export::Tool(tool) => tool,
        other => {
            return Err(ResolveAgentError::at(
                format!(
                    "Failed to attach the tool execute function from \"{}\": {}",
                    definition.logical_path,
                    describe(
                        "tool",
                        &source,
                        &format!("to return a tool definition (found {})", other.kind())
                    )
                ),
                &definition.logical_path,
                &definition.source_id,
            ));
        }
    };
    if !tool.has_execute() {
        return Err(ResolveAgentError::at(
            format!(
                "Failed to attach the tool execute function from \"{}\": {}",
                definition.logical_path,
                describe("tool", &source, "to provide an execute function")
            ),
            &definition.logical_path,
            &definition.source_id,
        ));
    }
    register_tool_definition_source(definition, &tool.definition_key.0);
    Ok(ResolvedToolDefinition {
        name: definition.name.clone(),
        description: definition.description.clone(),
        definition: Some(tool),
        compiled: Arc::new(definition.clone()),
        owner,
        source,
    })
}

/// Registers the tool's source-derived and fallback identities for `toolResultFrom`
/// (`registerDefinitionSource` in `runtime/resolve-tool.ts`).
fn register_tool_definition_source(definition: &CompiledToolDefinition, fallback_key: &str) {
    let entry = DefinitionSourceEntry::tool(
        definition.name.clone(),
        Some(definition.logical_path.clone()),
    );
    for key in [
        format!("tool-source:{}", definition.source_id),
        fallback_key.to_string(),
    ] {
        if let Some(warning) = register_definition_source(&key, entry.clone()) {
            tracing::warn!("{warning}");
        }
    }
}

#[cfg(test)]
mod tests {
    //! Port of `runtime/resolve-tool.test.ts`.
    //!
    //! "validates and reattaches the scoped key callback" throws
    //! `expect(() => normalizeToolDefinition({ ...authored, approvalKey: "invalid" },
    //! "Invalid tool")).toThrow()` on a non-function `approvalKey` reaching a JS authored
    //! definition at runtime. adam's [`ApprovalKeyFn`] is a statically typed closure field, so an
    //! "invalid" `approvalKey` cannot be constructed and this half of the case is adapted, not
    //! ported; the reattachment half (the scoped key callback resolving correctly) is ported
    //! below.

    use std::sync::Arc;

    use adam_compiler::manifest::ROOT_COMPILED_AGENT_NODE_ID;
    use adam_compiler::module_map::CompiledModuleNodeScope;
    use adam_compiler::namespace::ModuleNamespace;
    use adam_definitions::tool::{ApprovalKeyFn, LabelProgressFn, LabelStartFn, ToolLabel};
    use adam_protocol::JsonValue;
    use indexmap::IndexMap;
    use serde_json::json;

    use super::*;

    fn module_map(source_id: &str, export: Export) -> CompiledModuleMap {
        CompiledModuleMap {
            nodes: IndexMap::from([(
                ROOT_COMPILED_AGENT_NODE_ID.to_string(),
                CompiledModuleNodeScope {
                    modules: IndexMap::from([(
                        source_id.to_string(),
                        ModuleNamespace::default_export(export),
                    )]),
                },
            )]),
        }
    }

    fn deploy_definition() -> CompiledToolDefinition {
        CompiledToolDefinition {
            available_in_subagents: None,
            behavior: None,
            description: "Deploy a project.".into(),
            execution: None,
            export_name: None,
            has_execute: true,
            has_model_output_projection: false,
            input_schema: Some(adam_protocol::JsonObject::new()),
            logical_path: "tools/deploy.ts".into(),
            name: "deploy".into(),
            output_schema: None,
            requires_approval: false,
            source_id: "tools/deploy.ts".into(),
            workflow_program: None,
            web_search_layout: false,
        }
    }

    #[test]
    fn reattaches_authored_label_callbacks() {
        let definition = deploy_definition();
        let start: LabelStartFn = Arc::new(|input: &JsonValue| {
            format!("Deploy to {}", input["environment"].as_str().unwrap())
        });
        let complete: LabelProgressFn = Arc::new(|_input: &JsonValue, output: &JsonValue| {
            format!("Deployed to {}", output["url"].as_str().unwrap())
        });
        let delta: LabelProgressFn = Arc::new(|_input: &JsonValue, partial: &JsonValue| {
            partial["phase"].as_str().unwrap().to_string()
        });
        let mut tool = adam_definitions::tool::ToolDefinition::new(
            definition.description.clone(),
            adam_protocol::JsonObject::new(),
            Arc::new(|_input, _ctx| {
                Box::pin(async { Ok(adam_definitions::tool::ToolOutcome::Value(JsonValue::Null)) })
            }),
        );
        tool.label = Some(ToolLabel {
            start: Some(start),
            delta: Some(delta),
            complete: Some(complete),
        });
        let module_map = module_map(&definition.source_id, Export::Tool(Arc::new(tool)));

        let resolved = resolve_tool_definition(
            &definition,
            &module_map,
            None,
            AgentSourceOwner::Application,
        )
        .expect("resolves the tool");
        let label = resolved.definition.expect("tool attached").label.clone();
        let label = label.expect("label reattached");

        assert_eq!(
            (label.start.expect("start"))(&json!({ "environment": "production" })),
            "Deploy to production"
        );
        assert_eq!(
            (label.complete.expect("complete"))(
                &json!({ "environment": "production" }),
                &json!({ "url": "https://example.com" })
            ),
            "Deployed to https://example.com"
        );
        assert_eq!(
            (label.delta.expect("delta"))(
                &json!({ "environment": "production" }),
                &json!({ "phase": "Uploading" })
            ),
            "Uploading"
        );
    }

    #[test]
    fn validates_and_reattaches_the_scoped_key_callback() {
        let definition = CompiledToolDefinition {
            name: "write".into(),
            logical_path: "tools/write.ts".into(),
            source_id: "tools/write.ts".into(),
            description: "Scoped write".into(),
            ..deploy_definition()
        };
        let approval_key: ApprovalKeyFn =
            Arc::new(|input: &JsonValue| format!("write:{}", input["scope"].as_str().unwrap()));
        let mut tool = adam_definitions::tool::ToolDefinition::new(
            definition.description.clone(),
            adam_protocol::JsonObject::new(),
            Arc::new(|_input, _ctx| {
                Box::pin(async { Ok(adam_definitions::tool::ToolOutcome::Value(JsonValue::Null)) })
            }),
        );
        tool.approval_key = Some(approval_key);
        let module_map = module_map(&definition.source_id, Export::Tool(Arc::new(tool)));

        let resolved = resolve_tool_definition(
            &definition,
            &module_map,
            None,
            AgentSourceOwner::Application,
        )
        .expect("resolves the tool");
        let approval_key = resolved
            .definition
            .expect("tool attached")
            .approval_key
            .clone()
            .expect("approval key reattached");

        assert_eq!(approval_key(&json!({ "scope": "repo" })), "write:repo");
    }
}
