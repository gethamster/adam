//! Eve #4745: actual compiler/module-map resolution registers identities for fresh imports.
use std::sync::Arc;

use adam_compiler::compile_from_memory::{CompileFromMemoryInput, compile_from_memory};
use adam_compiler::model_catalog::BuiltInModelCatalog;
use adam_compiler::source_graph::ProgrammaticAgentModule;
use adam_definitions::Export;
use adam_definitions::connection::{
    ConnectionDefinition, McpClientConnectionDefinition, OpenApiConnectionDefinition,
    OpenApiSpecSource,
};
use adam_definitions::tool_result::tool_result_from;
use adam_protocol::{JsonValue, RuntimeActionResult};
use adam_runtime::resolve_agent::{ResolveAgentInput, resolve_agent};
use serde_json::json;

fn mcp(url: &str, description: &str) -> ConnectionDefinition {
    ConnectionDefinition::Mcp(McpClientConnectionDefinition {
        url: url.into(),
        description: description.into(),
        protocol_version_discovery: None,
        forward_principal: None,
        auth: None,
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
fn openapi(url: Option<&str>, description: &str) -> ConnectionDefinition {
    ConnectionDefinition::OpenApi(OpenApiConnectionDefinition {
        base_url: url.map(str::to_owned),
        description: description.into(),
        spec: OpenApiSpecSource::Url("https://runtime-spec-only.example.test/openapi.json".into()),
        auth: None,
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        operations: None,
    })
}
fn result(tool: &str, output: JsonValue) -> RuntimeActionResult {
    serde_json::from_value(
        json!({"kind":"tool-result","callId":"retained-call-id","toolName":tool,"output":output}),
    )
    .unwrap()
}
fn compile_and_resolve(connections: Vec<(&str, ConnectionDefinition)>) {
    let framework = adam_tools::framework::framework_registry(".ts", &|slot| {
        slot.strip_prefix("channels/").map(|name| {
            let route = if name == "home" {
                "/".to_owned()
            } else {
                format!("/{name}")
            };
            Export::Channel(adam_channel::define_channel::define_channel(
                adam_channel::define_channel::ChannelDefinition::<()>::new(vec![
                    adam_channel::routes::get(&route, |_, _| async {
                        Ok(adam_channel::http::ChannelResponse::ok_json(&json!({})))
                    }),
                ]),
            ))
        })
    })
    .unwrap();
    let mut input = CompileFromMemoryInput::model("anthropic/claude-sonnet-5");
    for (name, connection) in connections {
        input.modules.push(ProgrammaticAgentModule::default_export(
            format!("connections/{name}.ts"),
            move || Ok(Export::Connection(Arc::new(connection.clone()))),
        ));
    }
    let compiled = compile_from_memory(&framework, &BuiltInModelCatalog::new(), input).unwrap();
    let resolved = resolve_agent(ResolveAgentInput {
        resources: &compiled.manifest.resources,
        config: Some(&compiled.manifest.config),
        module_map: &compiled.module_map,
        node_id: None,
    })
    .unwrap();
    assert!(!resolved.connections.is_empty());
}

#[test]
fn runtime_resolution_distinguishes_fresh_same_host_mcp_and_openapi_imports() {
    let mcp_url = "https://runtime-identity-mcp.example.test";
    let api_url = "https://runtime-identity-api.example.test";
    compile_and_resolve(vec![
        ("runtime_mcp_jira", mcp(mcp_url, "Jira")),
        ("runtime_mcp_confluence", mcp(mcp_url, "Confluence")),
        ("runtime_api_jira", openapi(Some(api_url), "Jira")),
        (
            "runtime_api_confluence",
            openapi(Some(api_url), "Confluence"),
        ),
    ]);
    // A separately bundled hook imports fresh definitions rather than the loaded objects.
    for (jira_name, confluence_name, jira, confluence) in [
        (
            "runtime_mcp_jira",
            "runtime_mcp_confluence",
            mcp(mcp_url, "Jira"),
            mcp(mcp_url, "Confluence"),
        ),
        (
            "runtime_api_jira",
            "runtime_api_confluence",
            openapi(Some(api_url), "Jira"),
            openapi(Some(api_url), "Confluence"),
        ),
    ] {
        let stored = serde_json::to_vec(&result(
            &format!("{jira_name}__getIssue"),
            json!({"issue":"ADAM-1"}),
        ))
        .unwrap();
        let restored = serde_json::from_slice(&stored).unwrap();
        let matched =
            tool_result_from(&restored, &jira).expect("same-host fallback must stay distinct");
        assert_eq!(matched.connection_tool_name, "getIssue");
        assert_eq!(matched.call_id, "retained-call-id");
        assert_eq!(matched.output, json!({"issue":"ADAM-1"}));
        assert!(tool_result_from(&restored, &confluence).is_none());
        let confluence_result = result(
            &format!("{confluence_name}__getPage"),
            json!({"page":"Home"}),
        );
        assert_eq!(
            tool_result_from(&confluence_result, &confluence)
                .unwrap()
                .connection_tool_name,
            "getPage"
        );
        assert!(tool_result_from(&confluence_result, &jira).is_none());
        assert_eq!(serde_json::to_vec(&restored).unwrap(), stored);
    }
}

#[test]
fn runtime_resolution_matches_a_fresh_spec_only_openapi_import() {
    compile_and_resolve(vec![(
        "runtime_spec_only",
        openapi(None, "Runtime spec-only API"),
    )]);
    let imported = openapi(None, "Runtime spec-only API");
    let event = result("runtime_spec_only__list", json!(["item"]));
    let matched = tool_result_from(&event, &imported).unwrap();
    assert_eq!(matched.connection_tool_name, "list");
    assert_eq!(matched.output, json!(["item"]));
}
