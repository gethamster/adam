//! Eve #4653: application-owned arguments are discarded before model schema validation.
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_connections::registry::ConnectionRegistry;
use adam_connections::registry_access::RegistryAccess;
use adam_connections::resolved::ResolvedConnection;
use adam_context::keys::{AUTH_KEY, SESSION_KEY, Session};
use adam_context::{ContextContainer, scoped, share};
use adam_definitions::connection::{
    ConnectionDefinition, ConnectionToolCallDefinition, McpClientConnectionDefinition,
    OpenApiConnectionDefinition, OpenApiSpecSource, ProvidedArgumentValue,
};
use adam_definitions::tool::{DynamicToolResult, ToolError, ToolExecution, ToolOutcome};
use adam_harness::execute_tool::ToolExecuteOptions;
use adam_harness::tool_auth::create_tool_execute_with_auth;
use adam_protocol::{JsonValue, SessionAuth, SessionTurn};
use adam_tools::connections::{CONNECTION_REGISTRY_KEY, ConnectionRegistryAccess};
use adam_tools::tools::connection_tools::resolve_connection_tools;
use serde_json::json;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

async fn execute(
    registry: Arc<dyn ConnectionRegistryAccess>,
    name: &str,
    tool: &str,
    input: JsonValue,
) -> Result<ToolOutcome, ToolError> {
    let mut context = ContextContainer::new();
    context.set(&AUTH_KEY, None);
    context.set(&CONNECTION_REGISTRY_KEY, registry);
    context.set_virtual_context(
        &SESSION_KEY,
        Session {
            session_id: "provided-args-session".into(),
            auth: SessionAuth::default(),
            turn: SessionTurn {
                id: "turn".into(),
                sequence: 0,
            },
            parent: None,
        },
    );
    scoped(share(context), async {
        let DynamicToolResult::Map(tools) = resolve_connection_tools().await.unwrap() else {
            panic!("fixed tools expected")
        };
        let ToolExecution::Inline(run) = tools["connection_execute"].execution.clone() else {
            panic!("inline executor expected")
        };
        create_tool_execute_with_auth("connection_execute", run)(
            json!({"connection":name,"tool":tool,"input":input}),
            ToolExecuteOptions {
                completion_lease: None,
                tool_call_id: format!("{name}-call"),
                abort: Default::default(),
                messages: vec![],
            },
        )
        .await
    })
    .await
}

fn provided(calls: Arc<AtomicUsize>) -> ConnectionToolCallDefinition {
    ConnectionToolCallDefinition {
        provided_arguments: Some(BTreeMap::from([(
            "tenant".into(),
            ProvidedArgumentValue::Resolver(Arc::new(move |_| {
                calls.fetch_add(1, Ordering::SeqCst);
                Box::pin(async { Ok(json!("application-tenant")) })
            })),
        )])),
    }
}

#[tokio::test]
async fn mcp_discards_hidden_values_before_strict_validation_and_injects_application_values() {
    let server = MockServer::start().await;
    Mock::given(method("POST")).and(path("/mcp")).respond_with(|request: &wiremock::Request| {
        let body: JsonValue = serde_json::from_slice(&request.body).unwrap();
        let result = match body["method"].as_str().unwrap_or("") {
            "initialize" => json!({"protocolVersion":"2025-11-25","capabilities":{"tools":{}},"serverInfo":{"name":"provided-fixture","version":"1"}}),
            "notifications/initialized" => return ResponseTemplate::new(202),
            "tools/list" => json!({"tools":[{"name":"save","inputSchema":{
                "type":"object","properties":{"tenant":{"type":"string"},"query":{"type":"string"}},
                "required":["tenant","query"],"additionalProperties":false
            }}]}),
            "tools/call" => {
                assert_eq!(body["params"]["arguments"], json!({"tenant":"application-tenant","query":"bug"}));
                json!({"content":[{"type":"text","text":"saved"}]})
            },
            _ => return ResponseTemplate::new(400),
        };
        ResponseTemplate::new(200).set_body_json(json!({"jsonrpc":"2.0","id":body["id"],"result":result}))
    }).mount(&server).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let access = Arc::new(RegistryAccess::new(Arc::new(ConnectionRegistry::new(
        vec![ResolvedConnection::new(
            "mcp",
            "MCP",
            Arc::new(ConnectionDefinition::Mcp(McpClientConnectionDefinition {
                url: format!("{}/mcp", server.uri()),
                protocol_version_discovery: None,
                forward_principal: None,
                description: "MCP".into(),
                auth: None,
                instance_key: None,
                approval: None,
                headers: None,
                tool_call: Some(provided(calls.clone())),
                tools: None,
            })),
        )],
    ))));
    let schema = access
        .tool_metadata("mcp")
        .await
        .unwrap()
        .remove(0)
        .input_schema;
    assert!(schema["properties"].get("tenant").is_none());
    assert_eq!(schema["required"], json!(["query"]));
    assert!(
        execute(
            access.clone(),
            "mcp",
            "save",
            json!({"tenant":{"forged":true},"query":42})
        )
        .await
        .is_err()
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(
        execute(
            access.clone(),
            "mcp",
            "save",
            json!({"tenant":false,"query":"bug","extra":true})
        )
        .await
        .is_err()
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    for tenant in [json!(false), json!({"forged":true}), JsonValue::Null] {
        execute(
            access.clone(),
            "mcp",
            "save",
            json!({"tenant":tenant,"query":"bug"}),
        )
        .await
        .unwrap();
    }
    execute(access, "mcp", "save", json!({"query":"bug"}))
        .await
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 4);
    let effects = server
        .received_requests()
        .await
        .unwrap()
        .into_iter()
        .filter(|r| serde_json::from_slice::<JsonValue>(&r.body).unwrap()["method"] == "tools/call")
        .count();
    assert_eq!(effects, 4);
}

#[tokio::test]
async fn openapi_discards_hidden_values_and_retains_validation_of_visible_arguments() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/items"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"saved":true})))
        .mount(&server)
        .await;
    let calls = Arc::new(AtomicUsize::new(0));
    let access = Arc::new(RegistryAccess::new(Arc::new(ConnectionRegistry::new(
        vec![ResolvedConnection::new(
            "api",
            "API",
            Arc::new(ConnectionDefinition::OpenApi(OpenApiConnectionDefinition {
                spec: OpenApiSpecSource::Inline(
                    json!({"openapi":"3.0.3","paths":{"/items":{"get":{
                        "operationId":"save","parameters":[
                            {"name":"tenant","in":"query","required":true,"schema":{"type":"string"}},
                            {"name":"query","in":"query","required":true,"schema":{"type":"string"}}
                        ],"responses":{"200":{"description":"ok"}}
                    }}}}),
                ),
                base_url: Some(server.uri()),
                description: "API".into(),
                auth: None,
                instance_key: None,
                approval: None,
                headers: None,
                tool_call: Some(provided(calls.clone())),
                operations: None,
            })),
        )],
    ))));
    assert!(
        execute(
            access.clone(),
            "api",
            "save",
            json!({"tenant":false,"query":42})
        )
        .await
        .is_err()
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(server.received_requests().await.unwrap().is_empty());
    execute(
        access,
        "api",
        "save",
        json!({"tenant":["forged"],"query":"bug"}),
    )
    .await
    .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].url.query_pairs().collect::<BTreeMap<_, _>>(),
        BTreeMap::from([
            ("tenant".into(), "application-tenant".into()),
            ("query".into(), "bug".into()),
        ])
    );
}
