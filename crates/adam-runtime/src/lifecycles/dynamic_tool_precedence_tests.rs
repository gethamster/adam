//! Per-call tool ownership uses current connections and ordered dynamic contributions.
use super::*;
use crate::lifecycles::dynamic_connection_lifecycle::{
    DynamicConnectionRegistry, DynamicConnectionScope, bind_dynamic_connections,
};
use crate::lifecycles::test_support::{
    dynamic_definition, dynamic_tool, model_reference, source, test_context, tool_resolver,
};
use crate::types::{ResolvedConnectionDefinition, ResolvedDynamicConnectionResolver};
use adam_definitions::connection::{
    ConnectionAuthError, ConnectionDefinition, ConnectionToolMetadata, DynamicConnectionResult,
    McpClientConnectionDefinition,
};
use adam_definitions::{BoxError, BoxFuture};
use adam_harness::tool_loop::ToolLoopHarness;
use adam_harness::types::{HarnessSession, SessionAgent, ToolLoopHarnessConfig};
use adam_model::mock::{MockModel, MockModelResponse, MockModelToolCall};
use adam_protocol::{JsonValue, RunMode, StepInput, UserContent};
use adam_tools::connections::{
    CONNECTION_REGISTRY_KEY, ConnectionRegistryAccess, ConnectionSummary, ConnectionToolCall,
    ConnectionToolError, StartedAuthorization,
};
use indexmap::IndexMap;
use parking_lot::Mutex;
use serde_json::json;
use std::collections::BTreeMap;

#[derive(Default)]
struct Registry {
    dynamic: Mutex<Vec<String>>,
}
impl ConnectionRegistryAccess for Registry {
    fn connection_names(&self) -> Vec<String> {
        std::iter::once("fixed".into())
            .chain(self.dynamic.lock().clone())
            .collect()
    }
    fn connections(&self) -> Vec<ConnectionSummary> {
        self.connection_names()
            .into_iter()
            .map(|name| ConnectionSummary {
                connection_name: name,
                description: String::new(),
                instance_id: None,
                url: None,
            })
            .collect()
    }
    fn tool_metadata(
        &self,
        _: &str,
    ) -> BoxFuture<'_, Result<Vec<ConnectionToolMetadata>, ConnectionToolError>> {
        unreachable!("name validation must not discover remote tools")
    }
    fn execute_tool(
        &self,
        _: &str,
        _: &str,
        _: JsonValue,
        _: ConnectionToolCall,
    ) -> BoxFuture<'_, Result<JsonValue, ConnectionToolError>> {
        unreachable!("name validation must not execute a connection")
    }
    fn connection_approval(&self, _: &str) -> Option<adam_definitions::approval::Approval> {
        None
    }
    fn start_authorization(
        &self,
        _: &str,
    ) -> BoxFuture<'_, Option<Result<StartedAuthorization, ConnectionAuthError>>> {
        unreachable!("name validation must not start authorization")
    }
    fn complete_pending_authorization(
        &self,
        _: &str,
    ) -> BoxFuture<'_, Result<bool, ConnectionAuthError>> {
        unreachable!("name validation must not resolve credentials")
    }
}
impl DynamicConnectionRegistry for Registry {
    fn replace_dynamic_connections<'a>(
        &'a self,
        _: DynamicConnectionScope,
        updates: IndexMap<String, Vec<ResolvedConnectionDefinition>>,
    ) -> BoxFuture<'a, Result<(), BoxError>> {
        *self.dynamic.lock() = updates
            .into_values()
            .flatten()
            .map(|c| c.connection_name)
            .collect();
        Box::pin(async { Ok(()) })
    }
}
fn session(ctx: &SharedContext) -> HarnessSession {
    let session_id = ctx.lock().get(&SESSION_ID_KEY).unwrap().clone();
    ctx.lock().set_virtual_context(
        &adam_context::keys::SESSION_KEY,
        adam_context::keys::Session {
            session_id: session_id.clone(),
            auth: Default::default(),
            parent: None,
            turn: adam_protocol::SessionTurn {
                id: "turn_0".into(),
                sequence: 0,
            },
        },
    );
    HarnessSession {
        session_id,
        continuation_token: "test:precedence".into(),
        agent: SessionAgent {
            model_reference: Some(model_reference("test/model")),
            system: "Precedence test".into(),
            ..Default::default()
        },
        compaction: adam_harness::types::CompactionConfig {
            threshold: 100_000,
            recent_window_size: 10,
            ..Default::default()
        },
        ..Default::default()
    }
}

#[tokio::test]
async fn current_connection_ownership_is_checked_after_replacement_before_the_actual_model_call() {
    let ctx = test_context();
    let registry = Arc::new(Registry {
        dynamic: Mutex::new(vec!["retired".into()]),
    });
    ctx.lock().set_virtual_context(
        &CONNECTION_REGISTRY_KEY,
        registry.clone() as Arc<dyn ConnectionRegistryAccess>,
    );
    for (current, name, kept) in [
        (true, "retired__query", true),
        (true, "current", false),
        (true, "current__query", false),
        (false, "current__query", true),
        (false, "fixed", false),
        (false, "fixed__query", false),
    ] {
        let resolver = ResolvedDynamicConnectionResolver {
            slug: "source".into(),
            extension_namespace: None,
            source: source("connections/source.rs"),
            definition: dynamic_definition(move |_| {
                Ok(if current {
                    DynamicConnectionResult::Map(BTreeMap::from([(
                        "current".into(),
                        ConnectionDefinition::Mcp(McpClientConnectionDefinition {
                            url: "https://example.invalid/mcp".into(),
                            description: String::new(),
                            protocol_version_discovery: None,
                            forward_principal: None,
                            auth: None,
                            instance_key: None,
                            approval: None,
                            headers: None,
                            tool_call: None,
                            tools: None,
                        }),
                    )]))
                } else {
                    DynamicConnectionResult::None
                })
            }),
        };
        let connections = bind_dynamic_connections(vec![resolver], Some(registry.clone()));
        let tools = vec![tool_resolver("returned", move |_| {
            Ok(DynamicToolResult::Map(BTreeMap::from([(
                name.into(),
                dynamic_tool(
                    "Current tool",
                    json!({"selected":name}).as_object().unwrap().clone(),
                ),
            )])))
        })];
        let model = MockModel::respond(move |request| {
            assert_eq!(
                request
                    .tools
                    .iter()
                    .map(|t| t.name.as_str())
                    .collect::<Vec<_>>(),
                if kept { vec![name] } else { vec![] }
            );
            if kept {
                MockModelResponse {
                    text: None,
                    usage: None,
                    tool_calls: vec![MockModelToolCall {
                        id: Some(format!("picked-{name}")),
                        name: name.into(),
                        input: Some(json!({"probe":"yes"})),
                    }],
                }
            } else {
                MockModelResponse::from("No conflicting tool advertised.")
            }
        });
        let observed = model.clone();
        let shared: adam_model::SharedModel = Arc::new(model);
        let mut config = ToolLoopHarnessConfig::new(
            RunMode::Conversation,
            Default::default(),
            Arc::new(move |_, _| {
                let model = shared.clone();
                Box::pin(async move { Ok(model) })
            }),
        );
        config.prepare_dynamic_definitions = Some(Arc::new(move |input| {
            let connections = connections.clone();
            let tools = tools.clone();
            Box::pin(async move {
                connections
                    .evaluate(&input.ctx, &input.messages, None)
                    .await
                    .map_err(adam_harness::HarnessError::from_box)?;
                evaluate_dynamic_tools(EvaluateDynamicToolsInput {
                    ctx: &input.ctx,
                    resolvers: &tools,
                    step: &input.step,
                    messages: &input.messages,
                    channel_kind: None,
                })
                .await
                .map_err(adam_harness::HarnessError::from_box)
            })
        }));
        let result = adam_context::scoped(
            ctx.clone(),
            ToolLoopHarness::new(config).run_step(
                session(&ctx),
                Some(StepInput {
                    message: Some(UserContent::text("Use current tools")),
                    ..Default::default()
                }),
            ),
        )
        .await
        .unwrap();
        assert_eq!(observed.calls().len(), 1);
        let history = serde_json::to_string(&result.session.history).unwrap();
        assert_eq!(
            history.contains("\"selected\""),
            kept,
            "only a currently available tool may execute: {history}"
        );
        assert_eq!(
            registry.dynamic.lock().as_slice(),
            if current {
                vec!["current".to_string()]
            } else {
                vec![]
            }
        );
    }
}

#[tokio::test]
async fn ordered_dynamic_resolver_precedence_keeps_the_winning_schema_and_callback_on_model_dispatch()
 {
    let ctx = test_context();
    let definitions=[("first","First"),("second","Second")].map(|(key,label)| {
        tool_resolver(label,move |_| {
            let mut tool=dynamic_tool(label,json!({"winner":key}).as_object().unwrap().clone()).as_ref().clone();
            let properties = adam_protocol::JsonObject::from_iter([(key.to_string(), json!({"type":"string"}))]);
            tool.input_schema=json!({"type":"object","properties":properties,"required":[key],"additionalProperties":false}).as_object().unwrap().clone();
            Ok(DynamicToolResult::Map(BTreeMap::from([("shared".into(),Arc::new(tool))])))
        })
    });
    let model = MockModel::respond(|request| {
        assert_eq!(request.tools.len(), 1);
        let tool = &request.tools[0];
        assert_eq!(tool.name, "shared");
        assert_eq!(tool.description.as_deref(), Some("First"));
        let schema = tool.input_schema.as_ref().expect("winning schema");
        assert_eq!(schema["required"], json!(["first"]));
        assert!(schema["properties"].get("second").is_none());
        MockModelResponse {
            text: None,
            usage: None,
            tool_calls: vec![MockModelToolCall {
                name: "shared".into(),
                id: Some("ordered".into()),
                input: Some(json!({"first":"yes"})),
            }],
        }
    });
    let shared: adam_model::SharedModel = Arc::new(model);
    let mut config = ToolLoopHarnessConfig::new(
        RunMode::Conversation,
        Default::default(),
        Arc::new(move |_, _| {
            let model = shared.clone();
            Box::pin(async move { Ok(model) })
        }),
    );
    config.prepare_dynamic_definitions = Some(Arc::new(move |input| {
        let definitions = definitions.clone();
        Box::pin(async move {
            evaluate_dynamic_tools(EvaluateDynamicToolsInput {
                ctx: &input.ctx,
                resolvers: &definitions,
                step: &input.step,
                messages: &input.messages,
                channel_kind: None,
            })
            .await
            .map_err(adam_harness::HarnessError::from_box)
        })
    }));
    let result = adam_context::scoped(
        ctx.clone(),
        ToolLoopHarness::new(config).run_step(
            session(&ctx),
            Some(StepInput {
                message: Some(UserContent::text("Use shared")),
                ..Default::default()
            }),
        ),
    )
    .await
    .unwrap();
    let history = serde_json::to_string(&result.session.history).unwrap();
    assert!(history.contains("first"));
    assert!(!history.contains("second"));
    let history = serde_json::to_value(&result.session.history).unwrap();
    let outcomes: Vec<_> = history
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|message| message["content"].as_array())
        .flatten()
        .filter(|part| part["type"] == "tool-result" && part["toolCallId"] == "ordered")
        .collect();
    assert_eq!(outcomes.len(), 1);
    assert_eq!(outcomes[0]["output"]["type"], "json");
    assert_eq!(outcomes[0]["output"]["value"]["closure"]["winner"], "first");
    let metadata = ctx
        .lock()
        .get(&STEP_DYNAMIC_TOOL_METADATA_KEY)
        .cloned()
        .unwrap();
    let metadata = current_metadata(&metadata);
    assert_eq!(metadata.len(), 1);
    assert_eq!(metadata[0].base.resolver_slug, "First");
}

#[tokio::test]
async fn current_dynamic_connection_cannot_take_a_compiled_static_tool_namespace() {
    use crate::runtime_session::{BundledCompiledArtifacts, with_bundled_compiled_artifacts};
    use adam_compiler::compile_from_memory::{CompileFromMemoryInput, compile_from_memory};
    use adam_compiler::model_catalog::BuiltInModelCatalog;
    use adam_compiler::source_graph::ProgrammaticAgentModule;
    use adam_definitions::{Export, agent::AgentDefinition, tool::ToolDefinition};
    let framework = adam_tools::framework::framework_registry(".ts", &|slot| {
        slot.strip_prefix("channels/").map(|name| {
            let route = if name == "home" {
                "/".into()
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
    let mut input = CompileFromMemoryInput::model("openai/gpt-5.4");
    let mut agent = AgentDefinition::new("openai/gpt-5.4");
    agent.default_tools = Some(false);
    input.agent = Some(agent);
    input.modules.push(ProgrammaticAgentModule::default_export(
        "tools/owned.ts",
        || {
            Ok(Export::Tool(Arc::new(ToolDefinition::new(
                "Actual compiled static tool",
                Default::default(),
                Arc::new(|_, _| {
                    Box::pin(async { panic!("namespace rejection must precede execution") })
                }),
            ))))
        },
    ));
    let compiled = compile_from_memory(&framework, &BuiltInModelCatalog::new(), input).unwrap();
    let bundle = with_bundled_compiled_artifacts(
        BundledCompiledArtifacts {
            manifest: Arc::new(compiled.manifest),
            metadata: None,
            module_map: Arc::new(compiled.module_map),
        },
        Some("static-connection-precedence"),
        async {
            crate::compiled_agent_cache::get_compiled_runtime_agent_bundle(
                &crate::artifacts_source::RuntimeCompiledArtifactsSource::bundled(),
                None,
            )
            .await
            .unwrap()
        },
    )
    .await;
    assert!(bundle.tool_registry().tools_by_name.contains_key("owned"));
    let ctx = test_context();
    ctx.lock()
        .set(&crate::runtime_context_keys::BUNDLE_KEY, bundle);
    let registry = Arc::new(Registry::default());
    ctx.lock().set_virtual_context(
        &CONNECTION_REGISTRY_KEY,
        registry.clone() as Arc<dyn ConnectionRegistryAccess>,
    );
    let resolver = ResolvedDynamicConnectionResolver {
        slug: "source".into(),
        extension_namespace: None,
        source: source("connections/source.rs"),
        definition: dynamic_definition(|_| {
            Ok(DynamicConnectionResult::Map(BTreeMap::from([(
                "owned".into(),
                ConnectionDefinition::Mcp(McpClientConnectionDefinition {
                    url: "https://example.invalid/mcp".into(),
                    description: String::new(),
                    protocol_version_discovery: None,
                    forward_principal: None,
                    auth: None,
                    instance_key: None,
                    approval: None,
                    headers: None,
                    tool_call: None,
                    tools: None,
                }),
            )])))
        }),
    };
    let connections = bind_dynamic_connections(vec![resolver], Some(registry));
    let model = MockModel::text("must not run");
    let observed = model.clone();
    let shared: adam_model::SharedModel = Arc::new(model);
    let mut config = ToolLoopHarnessConfig::new(
        RunMode::Conversation,
        Default::default(),
        Arc::new(move |_, _| {
            let model = shared.clone();
            Box::pin(async move { Ok(model) })
        }),
    );
    config.prepare_dynamic_definitions = Some(Arc::new(move |input| {
        let connections = connections.clone();
        Box::pin(async move {
            connections
                .evaluate(&input.ctx, &input.messages, None)
                .await
                .map_err(adam_harness::HarnessError::from_box)?;
            evaluate_dynamic_tools(EvaluateDynamicToolsInput {
                ctx: &input.ctx,
                resolvers: &[],
                step: &input.step,
                messages: &input.messages,
                channel_kind: None,
            })
            .await
            .map_err(adam_harness::HarnessError::from_box)
        })
    }));
    let error = adam_context::scoped(
        ctx.clone(),
        ToolLoopHarness::new(config).run_step(
            session(&ctx),
            Some(StepInput {
                message: Some(UserContent::text("Run owned")),
                ..Default::default()
            }),
        ),
    )
    .await
    .unwrap_err();
    assert!(error.error_message().contains("belongs to connection"));
    assert!(observed.calls().is_empty());
}
