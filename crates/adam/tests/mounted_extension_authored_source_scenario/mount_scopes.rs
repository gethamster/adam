use super::*;
use futures::StreamExt;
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

static INNER_PACKAGE: ExtensionPackage = ExtensionPackage {
    package_name: "@acme/inner",
    discovery_json: "{}",
    format_version: 1,
    requires: ExtensionCapabilityRequirements {
        extension: 1,
        tool: 1,
    },
    nodes: &[],
    config_schema: Some(CRM_CONFIG_SCHEMA),
};

fn nested_config_value() -> String {
    format!(
        "{}:{}",
        config_value(),
        INNER_PACKAGE.config::<CrmConfig>().unwrap().api_key
    )
}

fn scope_echo_tool(read: fn() -> String) -> Arc<ToolDefinition> {
    let mut object = adam_protocol::JsonObject::new();
    object.insert("type".into(), "object".into());
    ToolDefinition::new(
        "Read this source's configuration.",
        object,
        Arc::new(move |input, _| {
            Box::pin(async move {
                if input.get("stream").and_then(serde_json::Value::as_bool) == Some(true) {
                    let mut remaining = 2;
                    let stream = futures::stream::poll_fn(move |_| {
                        if remaining == 0 {
                            return std::task::Poll::Ready(None);
                        }
                        remaining -= 1;
                        std::task::Poll::Ready(Some(Ok(json!({"apiKey":read()}))))
                    });
                    Ok(ToolOutcome::Stream(Box::pin(stream)))
                } else {
                    Ok(ToolOutcome::Value(json!({"apiKey": read()})))
                }
            })
        }),
    )
    .into()
}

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
            "extensions/west/extension.mjs",
            "import crm from '@acme/crm'; export default crm({apiKey:'west'});",
        ),
        ("extensions/west/tools/crm_echo.mjs", ""),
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
        ("node_modules/@acme/crm/extension/subagents/helper/agent.mjs", ""),
        ("node_modules/@acme/crm/extension/subagents/helper/instructions.md", "Inherited.\n"),
        ("node_modules/@acme/crm/extension/subagents/helper/tools/inherited.mjs", ""),
        ("node_modules/@acme/crm/extension/extensions/inner.mjs", "import inner from '@acme/inner'; export default inner({apiKey:'inner'});"),
        ("node_modules/@acme/inner/package.json", r#"{"name":"@acme/inner","type":"module","eve":{"extension":{"source":"source","dist":"extension"}},"exports":{".":"./extension/extension.mjs"}}"#),
        ("node_modules/@acme/inner/extension/_manifest.json", r#"{"kind":"eve-extension","formatVersion":1,"builtWithEve":"0.0.0-test","requires":{"extension":1,"tool":1,"config":1}}"#),
        ("node_modules/@acme/inner/extension/extension.mjs", ""),
        ("node_modules/@acme/inner/extension/tools/crm_echo.mjs", ""),
        ("node_modules/@acme/inner/extension/tools/dynamic.mjs", ""),
        ("node_modules/@acme/inner/extension/hooks/config.mjs", ""),
        ("node_modules/@acme/inner/extension/connections/service.mjs", ""),
    ]).export("agent.mjs", Export::Agent(Arc::new(agent_config())))
      .export("subagents/child/agent.mjs", Export::Agent(Arc::new(agent_config())))
      .export("extensions/west/tools/crm_echo.mjs", Export::Tool(scope_echo_tool(config_value)))
      .export("extensions/east.mjs", mount(values[0]))
      .export("extensions/west/extension.mjs", mount(values[1]))
      .export("subagents/child/extensions/east.mjs", mount(values[2]))
      .app_export("node_modules/@acme/crm/extension/tools/crm_echo.mjs", Export::Tool(scope_echo_tool(config_value)))
      .app_export("node_modules/@acme/crm/extension/subagents/helper/agent.mjs", Export::Agent(Arc::new(agent_config())))
      .app_export("node_modules/@acme/crm/extension/subagents/helper/tools/inherited.mjs", Export::Tool(scope_echo_tool(config_value)));
    app = app
        .app_export(
            "node_modules/@acme/crm/extension/extensions/inner.mjs",
            Export::Extension(Arc::new(adam::__private::mount_with_config(
                &INNER_PACKAGE,
                CrmConfig {
                    api_key: "inner".into(),
                },
            ))),
        )
        .app_export(
            "node_modules/@acme/inner/extension/tools/crm_echo.mjs",
            Export::Tool(scope_echo_tool(nested_config_value)),
        );
    let app = add_callbacks(app, "node_modules/@acme/crm/extension", config_value);
    add_callbacks(
        app,
        "node_modules/@acme/inner/extension",
        nested_config_value,
    )
}

fn add_callbacks(mut app: App, prefix: &str, read: fn() -> String) -> App {
    let dynamic = DynamicDefinition::new(BTreeMap::from([(
        DynamicEvent::SessionStarted,
        Arc::new(
            move |_, _| -> BoxFuture<'static, Result<DynamicToolResult, BoxError>> {
                let before = read();
                Box::pin(async move {
                    tokio::task::yield_now().await;
                    assert_eq!(read(), before);
                    Ok(DynamicToolResult::Single(scope_echo_tool(read)))
                })
            },
        ) as adam_definitions::dynamic::DynamicResolver<DynamicToolResult>,
    )]));
    app = app.app_export(
        &format!("{prefix}/tools/dynamic.mjs"),
        Export::DynamicTools(Arc::new(dynamic)),
    );
    let hook = HookDefinition {
        events: BTreeMap::from([(
            HookEventKey::Wildcard,
            Arc::new(
                move |_, context: HookContext| -> BoxFuture<'static, Result<(), BoxError>> {
                    let value = read();
                    assert_eq!(value, context.agent.name);
                    Box::pin(async move {
                        tokio::task::yield_now().await;
                        assert_eq!(read(), value);
                        Ok(())
                    })
                },
            ) as adam_definitions::hook::HookHandler,
        )]),
    };
    app = app.app_export(
        &format!("{prefix}/hooks/config.mjs"),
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
            HeaderValue::Resolver(Arc::new(move |_| {
                let value = read();
                Box::pin(async move {
                    tokio::task::yield_now().await;
                    assert_eq!(read(), value);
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
                get_token: Arc::new(move |_| {
                    Box::pin(async move {
                        tokio::task::yield_now().await;
                        Ok(TokenResult {
                            token: read(),
                            expires_at: None,
                            provider_subject: None,
                        })
                    })
                }),
            },
        ))),
    });
    app.app_export(
        &format!("{prefix}/connections/service.mjs"),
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
        5,
        "root, declared child, and three extension-owned children must execute"
    );
    for node in graph.nodes_by_node_id.values() {
        if node.node_id.contains("helper") {
            let expected = if node.node_id.contains("::") {
                values[2]
            } else if node.node_id.starts_with("ext:east:") {
                values[0]
            } else {
                values[1]
            };
            let tool = node
                .agent
                .tools
                .iter()
                .find(|tool| tool.name == "inherited")
                .unwrap();
            assert_eq!(
                call(tool, json!({})).await["apiKey"],
                expected,
                "{}",
                node.node_id
            );
            continue;
        }
        let is_root = node.node_id == adam_runtime::graph::ROOT_RUNTIME_AGENT_NODE_ID;
        let expected_mounts = if is_root { 4 } else { 2 };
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
        let mut streams = Vec::new();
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
            let expected = if tool.name.contains("__inner__") {
                format!("{expected}:inner")
            } else {
                expected.to_string()
            };
            assert_eq!(
                call(tool, json!({})).await["apiKey"],
                expected,
                "{}:{}",
                node.node_id,
                tool.name
            );
            let ToolExecution::Inline(execute) = &tool.definition.as_ref().unwrap().execution
            else {
                panic!("inline")
            };
            let ToolOutcome::Stream(stream) =
                execute(json!({"stream":true}), context()).await.unwrap()
            else {
                panic!("stream")
            };
            streams.push((stream, expected));
        }
        // Producing futures have completed; alternate stream polls between different mounts.
        for _ in 0..2 {
            for (stream, expected) in &mut streams {
                assert_eq!(stream.next().await.unwrap().unwrap()["apiKey"], *expected);
                assert!(CRM_PACKAGE.config::<CrmConfig>().is_err());
            }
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
            let expected = if resolver.slug.contains("__inner__") {
                format!("{expected}:inner")
            } else {
                expected.to_string()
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
            assert!(
                callback.closure.is_empty(),
                "source rebinding does not serialize configuration"
            );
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
            let ToolExecution::Inline(inline) = &tool.execution else {
                panic!("inline")
            };
            let ToolOutcome::Stream(mut stream) =
                inline(json!({"stream":true}), context()).await.unwrap()
            else {
                panic!("dynamic stream")
            };
            assert_eq!(stream.next().await.unwrap().unwrap()["apiKey"], expected);
            let ToolOutcome::Stream(mut stream) =
                execute(callback.closure.clone(), json!({"stream":true}), context())
                    .await
                    .unwrap()
            else {
                panic!("durable stream")
            };
            assert_eq!(stream.next().await.unwrap().unwrap()["apiKey"], expected);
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
            let expected = if hook.slug.contains("__inner__") {
                format!("{expected}:inner")
            } else {
                expected.to_string()
            };
            for handler in hook.definition.events.values() {
                handler(
                    adam_protocol::StreamEventBody::SessionCompleted.stamp(None),
                    HookContext {
                        session: context(),
                        agent: adam_definitions::hook::HookAgentInfo {
                            name: expected.clone(),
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
            let expected = if connection.connection_name.contains("__inner__") {
                format!("{expected}:inner")
            } else {
                expected.to_string()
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
    let first_app = app(["first-east", "first-west", "first-child"]);
    let first = Arc::new(first_app.compile_and_resolve());
    let second =
        Arc::new(app(["second-east", "second-west", "second-child"]).compile_and_resolve());
    // Rebuild the entire graph from the same authored sources after another bundle was bound.
    let cold = Arc::new(first_app.compile_and_resolve());
    let warm = first.clone();
    let a =
        tokio::spawn(
            async move { verify(&warm, ["first-east", "first-west", "first-child"]).await },
        );
    let b = tokio::spawn(async move {
        verify(&second, ["second-east", "second-west", "second-child"]).await
    });
    let c =
        tokio::spawn(
            async move { verify(&cold, ["first-east", "first-west", "first-child"]).await },
        );
    a.await.unwrap();
    b.await.unwrap();
    c.await.unwrap();
    verify(&first, ["first-east", "first-west", "first-child"]).await;
}
