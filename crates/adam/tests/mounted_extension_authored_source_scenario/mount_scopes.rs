use super::*;
use std::collections::BTreeMap;

use adam_definitions::connection::{
    ConnectionAuthDefinition, ConnectionDefinition, CredentialOwner, HeaderValue,
    HeadersDefinition, McpClientConnectionDefinition, StaticAuthorization, TokenRequest,
    TokenResult,
};
use adam_definitions::dynamic::{
    DynamicDefinition, DynamicEvent, DynamicResolveContext, ResolveSessionInfo,
};
use adam_definitions::hook::{HookContext, HookDefinition, HookEventKey};
use adam_definitions::tool::{DurableToolExecuteFn, DynamicToolResult};

fn mount(value: &str) -> Export {
    Export::Extension(Arc::new(adam::__private::mount_with_config(
        &CRM_PACKAGE,
        CrmConfig {
            api_key: value.into(),
        },
    )))
}
fn config_value() -> String {
    CRM_PACKAGE.config::<CrmConfig>().unwrap().api_key.clone()
}

fn agent_config() -> AgentDefinition {
    let mut config = AgentDefinition::new("openai/gpt-5.4");
    config.default_tools = Some(false);
    config.description = Some("Scoped child".into());
    config
}

fn app(values: [&str; 3]) -> App {
    let files = [
        ("agent.mjs", ""),
        ("instructions.md", "Test.\n"),
        (
            "extensions/east.mjs",
            "import crm from '@acme/crm'; export default crm({apiKey:'east'});",
        ),
        (
            "extensions/west.mjs",
            "import crm from '@acme/crm'; export default crm({apiKey:'west'});",
        ),
        ("subagents/child/agent.mjs", ""),
        ("subagents/child/instructions.md", "Child.\n"),
        (
            "subagents/child/extensions/east.mjs",
            "import crm from '@acme/crm'; export default crm({apiKey:'child'});",
        ),
    ];
    let mut app = App::new(&files, &[
        ("node_modules/@acme/crm/package.json", r#"{"name":"@acme/crm","type":"module","eve":{"extension":{"source":"source","dist":"extension"}},"exports":{".":"./extension/extension.mjs"}}"#),
        ("node_modules/@acme/crm/extension/_manifest.json", r#"{"kind":"eve-extension","formatVersion":1,"builtWithEve":"0.0.0-test","requires":{"extension":1,"tool":1,"config":1}}"#),
        ("node_modules/@acme/crm/extension/extension.mjs", ""),
        ("node_modules/@acme/crm/extension/tools/crm_echo.mjs", ""),
        ("node_modules/@acme/crm/extension/tools/dynamic.mjs", ""),
        ("node_modules/@acme/crm/extension/hooks/config.mjs", ""),
        ("node_modules/@acme/crm/extension/connections/service.mjs", ""),
    ]).export("agent.mjs", Export::Agent(Arc::new(agent_config())))
      .export("subagents/child/agent.mjs", Export::Agent(Arc::new(agent_config())))
      .export("extensions/east.mjs", mount(values[0]))
      .export("extensions/west.mjs", mount(values[1]))
      .export("subagents/child/extensions/east.mjs", mount(values[2]))
      .app_export("node_modules/@acme/crm/extension/tools/crm_echo.mjs", Export::Tool(crm_echo_tool()));
    let dynamic = DynamicDefinition::new(BTreeMap::from([(
        DynamicEvent::SessionStarted,
        Arc::new(
            |_, _| -> BoxFuture<'static, Result<DynamicToolResult, BoxError>> {
                let before = config_value();
                Box::pin(async move {
                    tokio::task::yield_now().await;
                    assert_eq!(config_value(), before);
                    Ok(DynamicToolResult::Single(crm_echo_tool()))
                })
            },
        ) as adam_definitions::dynamic::DynamicResolver<DynamicToolResult>,
    )]));
    app = app.app_export(
        "node_modules/@acme/crm/extension/tools/dynamic.mjs",
        Export::DynamicTools(Arc::new(dynamic)),
    );
    let hook = HookDefinition {
        events: BTreeMap::from([(
            HookEventKey::Wildcard,
            Arc::new(
                |_, context: HookContext| -> BoxFuture<'static, Result<(), BoxError>> {
                    let value = config_value();
                    assert_eq!(value, context.agent.name);
                    Box::pin(async move {
                        tokio::task::yield_now().await;
                        assert_eq!(config_value(), value);
                        Ok(())
                    })
                },
            ) as adam_definitions::hook::HookHandler,
        )]),
    };
    app = app.app_export(
        "node_modules/@acme/crm/extension/hooks/config.mjs",
        Export::Hook(Arc::new(hook)),
    );
    let connection = ConnectionDefinition::Mcp(McpClientConnectionDefinition {
        url: "https://example.test/mcp".into(),
        protocol_version_discovery: None,
        description: "Scope fixture".into(),
        instance_key: None,
        approval: None,
        tools: None,
        tool_call: None,
        headers: Some(HeadersDefinition::Map(BTreeMap::from([(
            "x-config".into(),
            HeaderValue::Resolver(Arc::new(|_| {
                let value = config_value();
                Box::pin(async move {
                    tokio::task::yield_now().await;
                    assert_eq!(config_value(), value);
                    Ok(value)
                })
            })),
        )]))),
        auth: Some(ConnectionAuthDefinition::Provider(Arc::new(
            StaticAuthorization {
                credential_owner: CredentialOwner::App,
                display_name: None,
                connector: None,
                evict: None,
                get_token: Arc::new(|_| {
                    Box::pin(async {
                        tokio::task::yield_now().await;
                        Ok(TokenResult {
                            token: config_value(),
                            expires_at: None,
                            provider_subject: None,
                        })
                    })
                }),
            },
        ))),
    });
    app.app_export(
        "node_modules/@acme/crm/extension/connections/service.mjs",
        Export::Connection(Arc::new(connection)),
    )
}

fn context() -> Arc<CallContext> {
    Arc::new(CallContext {
        session: SessionInfo {
            id: "scope-session".into(),
            auth: Default::default(),
            turn: adam_protocol::SessionTurn {
                id: "turn".into(),
                sequence: 0,
            },
            parent: None,
        },
        abort: CancelToken::new(),
    })
}

async fn verify(graph: &adam_runtime::graph::ResolvedAgentGraphBundle, values: [&str; 3]) {
    assert!(
        CRM_PACKAGE.config::<CrmConfig>().is_err(),
        "no ambient authority between callbacks"
    );
    assert_eq!(
        graph.nodes_by_node_id.len(),
        2,
        "root and declared child must both execute"
    );
    for node in graph.nodes_by_node_id.values() {
        let is_root = node.node_id == adam_runtime::graph::ROOT_RUNTIME_AGENT_NODE_ID;
        let expected_mounts = if is_root { 2 } else { 1 };
        assert_eq!(
            node.agent
                .tools
                .iter()
                .filter(|tool| tool.name.ends_with("__crm_echo"))
                .count(),
            expected_mounts
        );
        assert_eq!(
            node.agent
                .dynamic_tool_resolvers
                .iter()
                .filter(|resolver| resolver.slug.ends_with("__dynamic"))
                .count(),
            expected_mounts
        );
        assert_eq!(
            node.agent
                .hooks
                .iter()
                .filter(|hook| hook.slug.ends_with("__config"))
                .count(),
            expected_mounts
        );
        assert_eq!(
            node.agent
                .connections
                .iter()
                .filter(|connection| connection.connection_name.ends_with("__service"))
                .count(),
            expected_mounts
        );
        for tool in node
            .agent
            .tools
            .iter()
            .filter(|tool| tool.name.ends_with("__crm_echo"))
        {
            let expected = if !is_root {
                values[2]
            } else if tool.name.starts_with("east__") {
                values[0]
            } else {
                values[1]
            };
            assert_eq!(
                call(tool, json!({})).await["apiKey"],
                expected,
                "{}:{}",
                node.node_id,
                tool.name
            );
        }
        for resolver in node
            .agent
            .dynamic_tool_resolvers
            .iter()
            .filter(|resolver| resolver.slug.ends_with("__dynamic"))
        {
            let expected = if !is_root {
                values[2]
            } else if resolver.slug.starts_with("east__") {
                values[0]
            } else {
                values[1]
            };
            let export = adam_runtime::resolve_helpers::load_resolved_module_export(
                &graph.module_map,
                Some(&node.node_id),
                &resolver.source,
                "cold resolver",
            )
            .unwrap();
            let Export::DynamicTools(cold_definition) = export else {
                panic!("cold source resolver")
            };
            let input = DynamicResolveContext {
                abort: None,
                model: None,
                session: ResolveSessionInfo {
                    id: format!("session-{}", node.node_id),
                    auth: Default::default(),
                },
                channel: Default::default(),
                conversation: None,
                messages: vec![],
            };
            let DynamicToolResult::Single(tool) = cold_definition
                .handler(DynamicEvent::SessionStarted)
                .unwrap()(json!({}), input)
            .await
            .unwrap() else {
                panic!("dynamic tool")
            };
            let ToolExecution::Inline(execute) = &tool.execution else {
                panic!("inline")
            };
            let ToolOutcome::Value(result) = execute(json!({}), context()).await.unwrap() else {
                panic!("value")
            };
            assert_eq!(result["apiKey"], expected);
            let callback = tool
                .durable_callbacks
                .as_ref()
                .unwrap()
                .execute
                .as_ref()
                .unwrap();
            let execute = callback
                .callback
                .downcast_ref::<DurableToolExecuteFn>()
                .unwrap();
            let ToolOutcome::Value(result) =
                execute(callback.closure.clone(), json!({}), context())
                    .await
                    .unwrap()
            else {
                panic!("value")
            };
            assert_eq!(result["apiKey"], expected, "durable source binding");
        }
        for hook in node
            .agent
            .hooks
            .iter()
            .filter(|hook| hook.slug.ends_with("__config"))
        {
            let expected = if !is_root {
                values[2]
            } else if hook.slug.starts_with("east__") {
                values[0]
            } else {
                values[1]
            };
            for handler in hook.definition.events.values() {
                handler(
                    adam_protocol::StreamEventBody::SessionCompleted.stamp(None),
                    HookContext {
                        session: context(),
                        agent: adam_definitions::hook::HookAgentInfo {
                            name: expected.into(),
                            node_id: Some(node.node_id.clone()),
                        },
                        channel: Default::default(),
                    },
                )
                .await
                .unwrap();
            }
        }
        for connection in node
            .agent
            .connections
            .iter()
            .filter(|connection| connection.connection_name.ends_with("__service"))
        {
            let expected = if !is_root {
                values[2]
            } else if connection.connection_name.starts_with("east__") {
                values[0]
            } else {
                values[1]
            };
            let ConnectionDefinition::Mcp(definition) = connection.definition.as_ref() else {
                panic!("MCP fixture")
            };
            let HeadersDefinition::Map(headers) = definition.headers.as_ref().unwrap() else {
                panic!("header map")
            };
            let HeaderValue::Resolver(header) = &headers["x-config"] else {
                panic!("header resolver")
            };
            assert_eq!(header(context()).await.unwrap(), expected);
            let ConnectionAuthDefinition::Provider(provider) = definition.auth.as_ref().unwrap()
            else {
                panic!("provider")
            };
            assert_eq!(
                provider
                    .get_token(TokenRequest {
                        principal: adam_definitions::connection::ConnectionPrincipal::App,
                        connection: adam_definitions::connection::ConnectionAuthorizationContext {
                            url: "https://example.test/mcp".into()
                        }
                    })
                    .await
                    .unwrap()
                    .token,
                expected
            );
        }
    }
    assert!(CRM_PACKAGE.config::<CrmConfig>().is_err());
}

#[tokio::test]
async fn isolates_repeated_root_and_child_mounts_across_concurrent_warm_and_cold_bundles() {
    let first = Arc::new(app(["first-east", "first-west", "first-child"]).compile_and_resolve());
    let second =
        Arc::new(app(["second-east", "second-west", "second-child"]).compile_and_resolve());
    let warm = first.clone();
    let a =
        tokio::spawn(
            async move { verify(&warm, ["first-east", "first-west", "first-child"]).await },
        );
    let b = tokio::spawn(async move {
        verify(&second, ["second-east", "second-west", "second-child"]).await
    });
    a.await.unwrap();
    b.await.unwrap();
    verify(&first, ["first-east", "first-west", "first-child"]).await;
}
