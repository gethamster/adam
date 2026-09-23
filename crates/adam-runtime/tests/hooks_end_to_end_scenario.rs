//! Port of eve's `test/scenarios/hooks-end-to-end.scenario.test.ts` ("authored hooks
//! end-to-end"): `agent/hooks/**` files compile, resolve, and arrive on the runtime hook registry
//! with live handlers attached, through the disk-backed compiled artifacts
//! ([`common::disk_app`]).

mod common;

use std::sync::Arc;

use adam_definitions::Export;
use adam_definitions::agent::AgentDefinition;
use adam_definitions::hook::{HookDefinition, HookEventKey};
use adam_runtime::hook_registry::RuntimeHookRegistry;
use adam_runtime::loaders::{load_compiled_manifest, load_compiled_module_map};
use adam_runtime::resolve_agent_graph::resolve_runtime_agent_graph;
use common::disk_app::App;

const PACKAGE_NAME: &str = "hooks-scenario-agent";

fn agent() -> Export {
    Export::Agent(Arc::new(AgentDefinition::new("openai/gpt-5.4")))
}

fn hook(events: &[&str]) -> Export {
    let mut definition = HookDefinition::default();
    for event in events {
        definition.events.insert(
            HookEventKey::parse(event).unwrap(),
            Arc::new(|_event, _ctx| Box::pin(async { Ok(()) })),
        );
    }
    Export::Hook(Arc::new(definition))
}

/// eve's `AUDIT_HOOK_SOURCE`.
fn audit_hook() -> Export {
    hook(&["turn.completed", "session.started"])
}

/// eve's `METRICS_HOOK_SOURCE`.
fn metrics_hook() -> Export {
    hook(&["*"])
}

fn slugs_for(registry: &RuntimeHookRegistry, event: &str) -> Option<Vec<String>> {
    registry
        .stream_events_by_type
        .get(event)
        .map(|entries| entries.iter().map(|entry| entry.slug.clone()).collect())
}

fn wildcard_slugs(registry: &RuntimeHookRegistry) -> Vec<String> {
    registry
        .stream_events_wildcard
        .iter()
        .map(|entry| entry.slug.clone())
        .collect()
}

#[tokio::test]
async fn compiles_resolves_and_dispatches_stream_event_hooks_from_disk() {
    let app = App::new(PACKAGE_NAME)
        .module("agent.mjs", agent())
        .file("instructions.md", "You are a precise agent.\n")
        .module("hooks/audit.mjs", audit_hook())
        .module("hooks/metrics.mjs", metrics_hook());
    app.compile();

    let session = app.session();
    let source = app.source();
    let manifest = load_compiled_manifest(&session, &source).unwrap();
    let module_map = load_compiled_module_map(&session, &source, &manifest).unwrap();

    let mut slugs: Vec<String> = manifest
        .node
        .resources
        .hooks
        .iter()
        .map(|entry| entry.slug.clone())
        .collect();
    slugs.sort();
    assert_eq!(slugs, vec!["audit", "metrics"]);

    let graph = resolve_runtime_agent_graph(&manifest, &module_map)
        .await
        .unwrap();
    let registry = &graph.root.hook_registry;
    assert_eq!(
        slugs_for(registry, "turn.completed"),
        Some(vec!["audit".to_string()])
    );
    assert_eq!(
        slugs_for(registry, "session.started"),
        Some(vec!["audit".to_string()])
    );
    assert_eq!(wildcard_slugs(registry), vec!["metrics"]);
}

#[test]
fn rejects_authored_hook_filenames_that_violate_the_hook_charset_at_compile_time() {
    // A leading digit fails the segment charset rule.
    let app = App::new(PACKAGE_NAME)
        .module("agent.mjs", agent())
        .file("instructions.md", "You are a precise agent.\n")
        .module("hooks/1bad.mjs", audit_hook());
    let Err(error) = app.try_compile() else {
        panic!("an invalid hook filename fails the compile");
    };
    assert!(error.to_string().to_lowercase().contains("hook"), "{error}");
}

#[tokio::test]
async fn isolates_subagent_hook_registries_from_the_parent() {
    let mut researcher = AgentDefinition::new("openai/gpt-5.4");
    researcher.description = Some("Investigate one task in depth.".into());
    let app = App::new(PACKAGE_NAME)
        .module("agent.mjs", agent())
        .file("instructions.md", "You are a precise agent.\n")
        .module("hooks/audit.mjs", audit_hook())
        .module(
            "subagents/researcher/agent.mjs",
            Export::Agent(Arc::new(researcher)),
        )
        .file(
            "subagents/researcher/instructions.md",
            "Investigate research tasks thoroughly.\n",
        )
        .module(
            "subagents/researcher/hooks/subagent-only.mjs",
            metrics_hook(),
        );
    app.compile();

    let session = app.session();
    let source = app.source();
    let manifest = load_compiled_manifest(&session, &source).unwrap();
    let module_map = load_compiled_module_map(&session, &source, &manifest).unwrap();

    let root_slugs: Vec<&str> = manifest
        .node
        .resources
        .hooks
        .iter()
        .map(|entry| entry.slug.as_str())
        .collect();
    assert_eq!(root_slugs, vec!["audit"]);
    let manifest_json = serde_json::to_value(&*manifest).unwrap();
    let subagent_hooks: Vec<&str> = manifest_json["subagents"][0]["agent"]["hooks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["slug"].as_str().unwrap())
        .collect();
    assert_eq!(subagent_hooks, vec!["subagent-only"]);

    let graph = resolve_runtime_agent_graph(&manifest, &module_map)
        .await
        .unwrap();
    let researcher = graph
        .nodes_by_node_id
        .get("subagents/researcher")
        .expect("the researcher node");
    assert_eq!(
        slugs_for(&graph.root.hook_registry, "turn.completed"),
        Some(vec!["audit".to_string()])
    );
    assert!(researcher.hook_registry.stream_events_by_type.is_empty());
    assert_eq!(
        wildcard_slugs(&researcher.hook_registry),
        vec!["subagent-only"]
    );
}
