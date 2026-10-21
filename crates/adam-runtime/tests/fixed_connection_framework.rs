//! Eve #4023: compile the actual framework slot, resolve it, and retain its model prefix.
use std::sync::Arc;

use adam_compiler::compile_from_memory::{CompileFromMemoryInput, compile_from_memory};
use adam_compiler::model_catalog::BuiltInModelCatalog;
use adam_context::keys::{
    RuntimeModelReference, SESSION_ID_KEY, SESSION_KEY, STATIC_MODEL_REFERENCE_KEY,
};
use adam_context::{ContextContainer, SharedContext, share};
use adam_definitions::agent::AgentDefinition;
use adam_definitions::approval::Approval;
use adam_definitions::connection::{
    ConnectionAuthError, ConnectionDefinition, ConnectionToolMetadata,
    McpClientConnectionDefinition,
};
use adam_definitions::{BoxFuture, Export};
use adam_harness::announcements::get_pending_announcements;
use adam_harness::current_messages::CurrentMessages;
use adam_harness::dynamic_tools::build_dynamic_tools;
use adam_model::ToolSpec;
use adam_protocol::{JsonValue, ModelMessage, StepStartedData, StreamEventBody};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::bootstrap::{CreateTurnAgentInput, create_resolved_runtime_turn_agent};
use adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle;
use adam_runtime::lifecycles::dynamic_connection_lifecycle::bind_dynamic_connections;
use adam_runtime::lifecycles::dynamic_tool_lifecycle::{
    DispatchDynamicToolEventInput, dispatch_dynamic_tool_event,
};
use adam_runtime::runtime_session::{BundledCompiledArtifacts, with_bundled_compiled_artifacts};
use adam_runtime::types::ResolvedAgent;
use adam_tools::connections::{
    CONNECTION_REGISTRY_KEY, ConnectionRegistryAccess, ConnectionSummary, ConnectionToolCall,
    ConnectionToolError, StartedAuthorization,
};
use parking_lot::Mutex;
use serde_json::json;

#[path = "fixed_connection_framework/approval.rs"]
mod approval;

#[derive(Default)]
struct Registry {
    catalog: Mutex<Vec<ConnectionSummary>>,
    approval: Option<Approval>,
    remove_policy: std::sync::atomic::AtomicBool,
    effects: Mutex<Vec<(String, String, JsonValue)>>,
}
impl ConnectionRegistryAccess for Registry {
    fn connections(&self) -> Vec<ConnectionSummary> {
        self.catalog.lock().clone()
    }
    fn connection_names(&self) -> Vec<String> {
        self.connections()
            .into_iter()
            .map(|c| c.connection_name)
            .collect()
    }
    fn tool_metadata(
        &self,
        _: &str,
    ) -> BoxFuture<'_, Result<Vec<ConnectionToolMetadata>, ConnectionToolError>> {
        Box::pin(async {
            Ok(vec![ConnectionToolMetadata {
                annotations: None,
                description: "Save a note".into(),
                input_schema: json!({"type":"object"}).as_object().unwrap().clone(),
                name: "save".into(),
                output_schema: None,
            }])
        })
    }
    fn execute_tool(
        &self,
        connection: &str,
        tool: &str,
        input: JsonValue,
        _: ConnectionToolCall,
    ) -> BoxFuture<'_, Result<JsonValue, ConnectionToolError>> {
        self.effects
            .lock()
            .push((connection.into(), tool.into(), input));
        Box::pin(async { Ok(json!({"saved":true})) })
    }
    fn connection_approval(&self, _: &str) -> Option<Approval> {
        (!self.remove_policy.load(std::sync::atomic::Ordering::SeqCst))
            .then(|| self.approval.clone())
            .flatten()
    }
    fn start_authorization(
        &self,
        _: &str,
    ) -> BoxFuture<'_, Option<Result<StartedAuthorization, ConnectionAuthError>>> {
        unreachable!("catalog resolution must not start authorization")
    }
    fn complete_pending_authorization(
        &self,
        _: &str,
    ) -> BoxFuture<'_, Result<bool, ConnectionAuthError>> {
        Box::pin(async { Ok(false) })
    }
}

async fn compile_real_framework() -> ResolvedAgent {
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
    let mut input = CompileFromMemoryInput::model("openai/gpt-5.4");
    let mut definition = AgentDefinition::new("openai/gpt-5.4");
    definition.default_tools = Some(false);
    input.agent = Some(definition);
    input.modules.push(
        adam_compiler::source_graph::ProgrammaticAgentModule::default_export(
            "connections/notes.ts",
            || {
                Ok(Export::Connection(Arc::new(ConnectionDefinition::Mcp(
                    McpClientConnectionDefinition {
                        url: "http://127.0.0.1:9/mcp".into(),
                        protocol_version_discovery: None,
                        description: "Configured notes service".into(),
                        auth: None,
                        instance_key: None,
                        approval: None,
                        headers: None,
                        tool_call: None,
                        tools: None,
                    },
                ))))
            },
        ),
    );
    let compiled = compile_from_memory(&framework, &BuiltInModelCatalog::new(), input).unwrap();
    with_bundled_compiled_artifacts(
        BundledCompiledArtifacts {
            manifest: Arc::new(compiled.manifest),
            metadata: None,
            module_map: Arc::new(compiled.module_map),
        },
        Some("fixed-connection-framework"),
        async {
            get_compiled_runtime_agent_bundle(&RuntimeCompiledArtifactsSource::bundled(), None)
                .await
                .unwrap()
                .node
                .agent
                .clone()
        },
    )
    .await
}

fn context(agent: &ResolvedAgent, registry: Option<Arc<Registry>>) -> SharedContext {
    let turn = create_resolved_runtime_turn_agent(CreateTurnAgentInput {
        agent,
        dynamic_subagents_available: false,
        id: Some("fixed-tools"),
        node_id: Some("__root__"),
        tools: Vec::new(),
    })
    .unwrap();
    let adam_runtime::bootstrap::RuntimeTurnAgentModel::Static(model) = turn.model else {
        panic!("static test model")
    };
    let mut ctx = ContextContainer::default();
    let session_id = format!("fixed-connection-{}", uuid::Uuid::new_v4());
    ctx.set(&SESSION_ID_KEY, session_id.clone());
    ctx.set(
        &STATIC_MODEL_REFERENCE_KEY,
        Some(RuntimeModelReference {
            model,
            reasoning: None,
        }),
    );
    ctx.set_virtual_context(
        &SESSION_KEY,
        adam_context::keys::Session {
            auth: serde_json::from_value(json!({"current":null,"initiator":null})).unwrap(),
            parent: None,
            session_id,
            turn: adam_protocol::SessionTurn {
                id: "turn".into(),
                sequence: 1,
            },
        },
    );
    if let Some(registry) = registry {
        ctx.set_virtual_context(&CONNECTION_REGISTRY_KEY, registry);
    }
    share(ctx)
}

async fn resolve(ctx: &SharedContext, agent: &ResolvedAgent, step: u64) -> Vec<ToolSpec> {
    let event = StreamEventBody::StepStarted(StepStartedData {
        model_id: "openai/gpt-5.4".into(),
        sequence: 1,
        step_index: step,
        turn_id: "turn".into(),
    });
    bind_dynamic_connections(Vec::new(), None)
        .dispatch(ctx, &event)
        .await
        .unwrap();
    adam_context::scoped(
        ctx.clone(),
        dispatch_dynamic_tool_event(DispatchDynamicToolEventInput {
            ctx,
            resolvers: &agent.dynamic_tool_resolvers,
            event: &event,
            messages: &[],
            channel_kind: None,
        }),
    )
    .await
    .unwrap();
    let definitions = build_dynamic_tools(&*ctx.lock()).unwrap();
    let tools = adam_harness::tools::build_tool_set_from_definitions(
        &Default::default(),
        &Default::default(),
        None,
        None,
        &definitions,
    )
    .unwrap();
    adam_harness::tools::tool_specs(&tools)
}

#[tokio::test]
async fn compiled_fixed_tools_keep_the_model_prefix_across_catalog_changes_and_serialized_history()
{
    let agent = compile_real_framework().await;
    assert!(
        agent
            .dynamic_tool_resolvers
            .iter()
            .any(|r| r.slug == "connection_tools")
    );
    assert!(
        !agent
            .dynamic_tool_resolvers
            .iter()
            .any(|r| r.slug == "connection_search")
    );
    let registry = Arc::new(Registry::default());
    let ctx = context(&agent, Some(registry.clone()));
    let empty = resolve(&ctx, &agent, 0).await;
    assert_eq!(
        empty.iter().map(ToolSpec::name).collect::<Vec<_>>(),
        vec!["connection_execute", "connection_search"]
    );
    let turn = create_resolved_runtime_turn_agent(CreateTurnAgentInput {
        agent: &agent,
        dynamic_subagents_available: false,
        id: Some("fixed-tools"),
        node_id: Some("__root__"),
        tools: Vec::new(),
    })
    .unwrap();
    assert!(
        !turn
            .instructions
            .join("\n")
            .contains("Configured notes service")
    );
    let system: Vec<_> = turn
        .instructions
        .into_iter()
        .map(ModelMessage::system)
        .collect();
    let mut first = CurrentMessages::new(&system, None, &[], None);
    first.add_keyed_announcements(&get_pending_announcements(&ctx.lock()));
    assert_eq!(first.history(), system, "initial empty catalog is silent");
    let baseline = serde_json::to_value(first.history_state()).unwrap();

    *registry.catalog.lock() = vec![ConnectionSummary {
        connection_name: "notes".into(),
        description: "Notes service".into(),
        instance_id: Some("first".into()),
        url: None,
    }];
    let populated = resolve(&ctx, &agent, 1).await;
    assert_eq!(
        populated, empty,
        "catalog metadata must not change either model tool"
    );
    assert_eq!(
        serde_json::to_vec(&populated).unwrap(),
        serde_json::to_vec(&empty).unwrap()
    );
    assert!(registry.effects.lock().is_empty());
    let restored = serde_json::from_value(baseline).unwrap();
    let mut changed = CurrentMessages::new(&first.history(), Some(&restored), &[], None);
    changed.add_keyed_announcements(&get_pending_announcements(&ctx.lock()));
    assert_eq!(changed.system_messages(), first.system_messages());
    assert!(
        serde_json::to_string(&changed.history())
            .unwrap()
            .contains("Notes service")
    );

    registry.catalog.lock().clear();
    assert_eq!(resolve(&ctx, &agent, 2).await, empty);
    let persisted = serde_json::to_vec(&(changed.history(), changed.history_state())).unwrap();
    let (history, state): (Vec<ModelMessage>, adam_context::keys::HistoryState) =
        serde_json::from_slice(&persisted).unwrap();
    let mut removed = CurrentMessages::new(&history, Some(&state), &[], None);
    removed.add_keyed_announcements(&get_pending_announcements(&ctx.lock()));
    assert_eq!(removed.system_messages(), first.system_messages());
    assert!(
        serde_json::to_string(&removed.history())
            .unwrap()
            .contains("No connections are available")
    );
    assert!(
        resolve(&context(&agent, None), &agent, 3).await.is_empty(),
        "no configured registry must advertise neither tool"
    );
}
