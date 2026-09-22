//! Ports of eve's `runtime/resolve-dynamic-connection.test.ts` and
//! `runtime/resolve-dynamic-subagent.test.ts`.

use std::collections::BTreeMap;

use adam_compiler::manifest::ROOT_COMPILED_AGENT_NODE_ID;
use adam_compiler::module_map::CompiledModuleNodeScope;
use adam_compiler::namespace::ModuleNamespace;
use adam_definitions::dynamic::DynamicResolver;
use indexmap::IndexMap;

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

fn session_started<R: 'static>(handler: DynamicResolver<R>) -> DynamicDefinition<R> {
    DynamicDefinition::new(BTreeMap::from([(DynamicEvent::SessionStarted, handler)]))
}

#[test]
fn reattaches_the_authored_event_handlers() {
    let handler: DynamicResolver<adam_definitions::connection::DynamicConnectionResult> =
        Arc::new(|_event, _ctx| {
            Box::pin(async { Ok(adam_definitions::connection::DynamicConnectionResult::None) })
        });
    let definition = CompiledDynamicConnectionDefinition {
        event_names: vec!["session.started".into()],
        export_name: None,
        logical_path: "connections/accounts.ts".into(),
        slug: "accounts".into(),
        source_id: "connections/accounts".into(),
        source_kind: Default::default(),
        extension_namespace: None,
    };
    let module_map = module_map(
        &definition.source_id,
        Export::DynamicConnections(Arc::new(session_started(Arc::clone(&handler)))),
    );
    let resolved = resolve_dynamic_connection_definition(&definition, &module_map, None).unwrap();
    assert_eq!(resolved.event_names, vec!["session.started"]);
    assert_eq!(resolved.slug, "accounts");
    assert!(Arc::ptr_eq(
        &resolved.definition.events[&DynamicEvent::SessionStarted],
        &handler
    ));
}

#[test]
fn accepts_and_omits_compile_time_build_configuration() {
    let handler: DynamicResolver<adam_definitions::subagent::DynamicSubagentResult> =
        Arc::new(|_event, _ctx| Box::pin(async { Err("unused".into()) }));
    let definition = CompiledDynamicSubagentDefinition {
        build: None,
        event_names: vec!["session.started".into()],
        export_name: None,
        logical_path: "agent.ts".into(),
        source_id: "agent.ts".into(),
        source_kind: Default::default(),
    };
    let export = Export::Subagent(adam_definitions::subagent::SubagentExport::Dynamic {
        definition: Arc::new(session_started(Arc::clone(&handler))),
        build: Some(adam_definitions::agent::BuildConfig {
            external_dependencies: Some(vec!["sharp".into()]),
        }),
    });
    let resolved = normalize_resolved_dynamic_subagent_definition(&definition, export).unwrap();
    assert!(Arc::ptr_eq(
        &resolved.definition.events[&DynamicEvent::SessionStarted],
        &handler
    ));
    // The resolved runtime shape has no `build` field: the compile-time config is dropped.
    assert_eq!(resolved.event_names, vec!["session.started"]);
}
