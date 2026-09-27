//! Hook resolution (`runtime/resolve-hook.ts`).

use adam_compiler::manifest::CompiledHookDefinition;
use adam_compiler::module_map::CompiledModuleMap;
use adam_definitions::Export;

use crate::error::ResolveAgentError;
use crate::resolve_helpers::{
    create_resolved_module_source_ref, describe, load_resolved_module_export,
};
use crate::types::ResolvedHookDefinition;

/// Resolves one compiled authored hook into a runtime-owned definition with live handlers.
pub fn resolve_hook_definition(
    definition: &CompiledHookDefinition,
    module_map: &CompiledModuleMap,
    node_id: Option<&str>,
) -> Result<ResolvedHookDefinition, ResolveAgentError> {
    let source = create_resolved_module_source_ref(
        &definition.source_id,
        &definition.logical_path,
        definition.export_name.as_deref(),
    );
    let export = load_resolved_module_export(module_map, node_id, &source, "hook")?;
    match export {
        Export::Hook(hook) => Ok(ResolvedHookDefinition {
            slug: definition.slug.clone(),
            definition: hook,
            source,
        }),
        other => Err(ResolveAgentError::at(
            format!(
                "Failed to attach hook handlers from \"{}\": {}",
                definition.logical_path,
                describe(
                    "hook",
                    &source,
                    &format!("to return a hook definition (found {})", other.kind())
                )
            ),
            &definition.logical_path,
            &definition.source_id,
        )),
    }
}

/// eve `runtime/resolve-hook.test.ts`. eve-only (no Rust equivalent), listed here: "rejects a
/// non-function event handler with a typed error" — a `HookDefinition`'s handlers are typed
/// `HookHandler` closures, so a non-function value cannot be authored.
#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use adam_compiler::manifest::ROOT_COMPILED_AGENT_NODE_ID;
    use adam_compiler::module_map::CompiledModuleNodeScope;
    use adam_compiler::namespace::ModuleNamespace;
    use adam_definitions::hook::{HookDefinition, HookEventKey, HookHandler};
    use indexmap::IndexMap;

    use super::*;

    fn build_definition(slug: &str) -> CompiledHookDefinition {
        CompiledHookDefinition {
            event_names: Vec::new(),
            export_name: None,
            logical_path: format!("agent/hooks/{slug}.ts"),
            slug: slug.to_string(),
            source_id: format!("agent/hooks/{slug}.ts"),
            source_kind: Default::default(),
        }
    }

    fn build_module_map(source_id: &str, events: &[&str]) -> CompiledModuleMap {
        let events: BTreeMap<HookEventKey, HookHandler> = events
            .iter()
            .map(|key| {
                let handler: HookHandler = Arc::new(|_event, _ctx| Box::pin(async { Ok(()) }));
                (HookEventKey::parse(key).expect("known key"), handler)
            })
            .collect();
        let modules = IndexMap::from([(
            source_id.to_string(),
            ModuleNamespace::default_export(Export::Hook(Arc::new(HookDefinition { events }))),
        )]);
        CompiledModuleMap {
            nodes: IndexMap::from([(
                ROOT_COMPILED_AGENT_NODE_ID.to_string(),
                CompiledModuleNodeScope { modules },
            )]),
        }
    }

    fn resolved_event_names(slug: &str, events: &[&str]) -> Vec<&'static str> {
        let definition = build_definition(slug);
        let module_map = build_module_map(&definition.source_id, events);
        let resolved = resolve_hook_definition(&definition, &module_map, None).unwrap();
        let mut names = resolved.definition.event_names();
        names.sort_unstable();
        names
    }

    #[test]
    fn buckets_stream_event_keys_and_the_wildcard_from_the_nested_shape() {
        assert_eq!(
            resolved_event_names("audit", &["message.completed", "*"]),
            vec!["*", "message.completed"]
        );
    }

    #[test]
    fn accepts_a_hook_with_only_events_declared() {
        assert_eq!(
            resolved_event_names("audit", &["turn.completed", "session.started"]),
            vec!["session.started", "turn.completed"]
        );
    }

    #[test]
    fn accepts_a_hook_with_an_empty_export_no_events() {
        assert!(resolved_event_names("noop", &[]).is_empty());
    }
}
