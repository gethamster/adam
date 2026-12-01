use adam_compiler::compile_from_memory::{CompileFromMemoryInput, compile_from_memory};
use adam_compiler::model_catalog::BuiltInModelCatalog;
use adam_compiler::testing::{StubChannel, eve_channel_routes};
use adam_definitions::Export;
use adam_definitions::channel::ChannelRouteMethod;
use adam_discover::module_grammar::ModuleGrammar;
use adam_tools::framework_registry;

fn channels(slot: &str) -> Option<Export> {
    match slot {
        "channels/eve" => Some(Export::Channel(StubChannel::routes(eve_channel_routes()))),
        "channels/home" => Some(Export::Channel(StubChannel::routes(vec![
            (ChannelRouteMethod::Get, "/"),
            (ChannelRouteMethod::Head, "/"),
        ]))),
        _ => None,
    }
}

#[test]
fn compiles_real_framework_tools() {
    let grammar = ModuleGrammar::eve();
    let registry = framework_registry(grammar.primary_extension, &channels).expect("registry");
    let result = compile_from_memory(
        &registry,
        &BuiltInModelCatalog::new(),
        CompileFromMemoryInput::model("anthropic/claude-sonnet-5"),
    )
    .expect("compile");
    let resources = &result.manifest.resources;
    let dynamic: Vec<&str> = resources
        .dynamic_tools
        .iter()
        .map(|tool| tool.slug.as_str())
        .collect();
    // Eve #4023 installs the fixed pair through one framework module. The legacy
    // discovery module remains an explicit compatibility export, not a default slot.
    assert_eq!(dynamic, vec!["connection_tools"]);
    let mut tools: Vec<serde_json::Value> = resources
        .tools
        .iter()
        .map(|tool| serde_json::to_value(tool).unwrap())
        .collect();
    tools.sort_by_key(|tool| tool["name"].as_str().unwrap_or_default().to_string());
    let names: Vec<&str> = tools
        .iter()
        .filter_map(|tool| tool["name"].as_str())
        .collect();
    assert_eq!(
        names,
        vec![
            "agent",
            "bash",
            "load_skill",
            "read_file",
            "task_cancel",
            "task_wait",
            "todo",
            "web_fetch",
            "web_search",
            "write_file",
        ]
    );
    // TODO(golden): verify against a recorded eve compiled manifest once one is captured.
    insta::assert_json_snapshot!("framework_tools", tools);
}

#[test]
fn new_fixed_connection_slot_coexists_with_the_legacy_discovery_slot() {
    for slot in ["tools/connection_tools", "tools/connection_search"] {
        assert!(
            matches!(
                adam_tools::framework::framework_slot_export(slot),
                Some(adam_definitions::Export::DynamicTools(_))
            ),
            "missing {slot}"
        );
    }
}
