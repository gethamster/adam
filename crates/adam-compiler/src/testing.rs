//! Test doubles: a framework registry with eve's default slot shapes, export builders, and an
//! environment bundle. Used by this crate's tests and by downstream crates' tests.

use std::any::Any;
use std::sync::Arc;

use adam_definitions::Export;
use adam_definitions::agent::{AgentDefinition, DEFAULT_AGENT_MODEL_ID};
use adam_definitions::channel::{
    ChannelCors, ChannelDescriptor, ChannelExport, ChannelRouteMethod,
    NormalizedChannelCorsOptions, RouteDescriptor, normalize_channel_cors,
};
use adam_definitions::dynamic::{DynamicDefinition, DynamicEvent};
use adam_definitions::sandbox::{OwnSandboxDefinition, SandboxDefinition};
use adam_definitions::tool::{
    CompiledToolBehavior, CompiledToolHandling, DispatchAction, DynamicToolResult,
    RequestInputKind, ToolAvailabilityCondition, ToolDefinition, ToolExecuteFn, ToolExecution,
    ToolOutcome, ToolPresentation, WebSearchProvider,
};
use adam_discover::module_grammar::ModuleGrammar;
use adam_discover::project_source::MemoryProjectSource;
use adam_protocol::JsonObject;
use adam_protocol::routes::*;

use crate::framework_sources::create_framework_registry;
use crate::loader::MapAuthoredModuleLoader;
use crate::model_catalog::BuiltInModelCatalog;
use crate::namespace::ModuleNamespace;
use crate::normalize_helpers::CompileEnvironment;
use crate::source_graph::{AgentSourceRegistry, ProgrammaticNamespaceLoader};

/// A no-op executor returning `null`.
pub fn noop_execute() -> ToolExecuteFn {
    Arc::new(|_input, _ctx| Box::pin(async { Ok(ToolOutcome::Value(serde_json::Value::Null)) }))
}

/// `{ "type": "object" }`.
pub fn object_schema() -> JsonObject {
    let mut schema = JsonObject::new();
    schema.insert("type".into(), "object".into());
    schema
}

/// An inline tool with the given description.
pub fn stub_tool(description: &str) -> Arc<ToolDefinition> {
    Arc::new(ToolDefinition::new(
        description,
        object_schema(),
        noop_execute(),
    ))
}

/// A framework-native tool with attached behavior.
pub fn stub_native_tool(
    description: &str,
    execution: ToolExecution,
    behavior: CompiledToolBehavior,
) -> Arc<ToolDefinition> {
    let mut definition = ToolDefinition::new(description, object_schema(), noop_execute());
    definition.execution = execution;
    definition.behavior = Some(behavior);
    Arc::new(definition)
}

/// A dynamic definition with no-op resolvers for the given events.
pub fn stub_dynamic<R>(events: &[DynamicEvent]) -> DynamicDefinition<R>
where
    R: DefaultResolverResult + Send + 'static,
{
    let mut map = std::collections::BTreeMap::new();
    for event in events {
        let resolver: adam_definitions::dynamic::DynamicResolver<R> =
            Arc::new(|_event, _ctx| Box::pin(async { Ok(R::empty()) }));
        map.insert(*event, resolver);
    }
    DynamicDefinition::new(map)
}

/// Values a stub resolver can produce.
pub trait DefaultResolverResult {
    fn empty() -> Self;
}

impl DefaultResolverResult for DynamicToolResult {
    fn empty() -> Self {
        DynamicToolResult::None
    }
}
impl DefaultResolverResult for adam_definitions::skill::DynamicSkillResult {
    fn empty() -> Self {
        adam_definitions::skill::DynamicSkillResult::None
    }
}
impl DefaultResolverResult for adam_definitions::instructions::DynamicInstructionsResult {
    fn empty() -> Self {
        adam_definitions::instructions::DynamicInstructionsResult::None
    }
}
impl DefaultResolverResult for adam_definitions::connection::DynamicConnectionResult {
    fn empty() -> Self {
        adam_definitions::connection::DynamicConnectionResult::None
    }
}
impl DefaultResolverResult for adam_definitions::agent::DynamicModelResult {
    fn empty() -> Self {
        adam_definitions::agent::ModelSelection::from(adam_definitions::agent::StaticModel::Id(
            DEFAULT_AGENT_MODEL_ID.into(),
        ))
    }
}
impl DefaultResolverResult for adam_definitions::subagent::DynamicSubagentResult {
    fn empty() -> Self {
        adam_definitions::subagent::DynamicSubagentResult::None
    }
}

/// A serializable-only channel export for tests.
pub struct StubChannel {
    pub descriptor: ChannelDescriptor,
}

impl StubChannel {
    pub fn routes(routes: Vec<(ChannelRouteMethod, &str)>) -> Arc<dyn ChannelExport> {
        Self::with_cors(routes, None)
    }

    pub fn with_cors(
        routes: Vec<(ChannelRouteMethod, &str)>,
        cors: Option<ChannelCors>,
    ) -> Arc<dyn ChannelExport> {
        let cors: Option<NormalizedChannelCorsOptions> =
            normalize_channel_cors(cors.as_ref()).expect("valid cors");
        Arc::new(StubChannel {
            descriptor: ChannelDescriptor {
                routes: routes
                    .into_iter()
                    .map(|(method, path)| RouteDescriptor {
                        method,
                        path: path.to_string(),
                    })
                    .collect(),
                cors,
                adapter_kind: "http".to_string(),
                has_receive: false,
                has_state: false,
                turn_policy: None,
                event_names: vec![],
            },
        })
    }
}

impl ChannelExport for StubChannel {
    fn describe(&self) -> ChannelDescriptor {
        self.descriptor.clone()
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn into_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
        self
    }
}

fn loader_for(export: Export) -> ProgrammaticNamespaceLoader {
    Arc::new(move |_| Ok(ModuleNamespace::default_export(export.clone())))
}

/// The eve default channel's routes as registered by the framework registry stub.
pub fn eve_channel_routes() -> Vec<(ChannelRouteMethod, &'static str)> {
    vec![
        (ChannelRouteMethod::Get, EVE_HEALTH_ROUTE_PATH),
        (ChannelRouteMethod::Get, EVE_INFO_ROUTE_PATH),
        (ChannelRouteMethod::Post, EVE_SESSION_ROUTE_PATH),
        (ChannelRouteMethod::Post, EVE_SESSION_ROUTE_PATTERN),
        (ChannelRouteMethod::Post, EVE_SESSION_CANCEL_ROUTE_PATTERN),
        (ChannelRouteMethod::Post, EVE_SESSION_COMPACT_ROUTE_PATTERN),
        (ChannelRouteMethod::Post, EVE_SESSION_CLEAR_ROUTE_PATTERN),
        (ChannelRouteMethod::Post, EVE_SESSION_RESET_ROUTE_PATTERN),
        (ChannelRouteMethod::Get, EVE_SESSION_STREAM_ROUTE_PATTERN),
        (ChannelRouteMethod::Get, EVE_SUBAGENT_STREAM_ROUTE_PATTERN),
        (ChannelRouteMethod::Post, EVE_CALLBACK_ROUTE_PATTERN),
        (ChannelRouteMethod::Post, EVE_TASK_INPUT_ROUTE_PATTERN),
    ]
}

/// The default export each framework slot produces in the stub registry.
pub fn framework_slot_export(slot: &str) -> Option<Export> {
    Some(match slot {
        "agent" => Export::Agent(Arc::new(AgentDefinition::new(DEFAULT_AGENT_MODEL_ID))),
        "sandbox" => Export::Sandbox(Arc::new(SandboxDefinition::Own(OwnSandboxDefinition {
            backend: None,
            description: None,
            on_session: None,
            bootstrap: None,
            revalidation_key: None,
        }))),
        "tools/bash" => Export::Tool(stub_tool("Run a shell command in the sandbox.")),
        "tools/read_file" => Export::Tool(stub_tool("Read a file from the sandbox.")),
        "tools/write_file" => Export::Tool(stub_tool("Write a file in the sandbox.")),
        "tools/todo" => Export::Tool(stub_tool("Manage the todo list.")),
        "tools/web_fetch" => Export::Tool(stub_tool("Fetch a URL.")),
        "tools/load_skill" => Export::Tool(stub_native_tool(
            "Load a skill.",
            ToolExecution::Inline(noop_execute()),
            CompiledToolBehavior {
                availability: vec![],
                handling: None,
                presentation: Some(ToolPresentation::LoadSkill),
                shape: None,
            },
        )),
        "tools/connection_search" => {
            Export::DynamicTools(Arc::new(stub_dynamic::<DynamicToolResult>(&[
                DynamicEvent::SessionStarted,
            ])))
        }
        "tools/connection_tools" => {
            Export::DynamicTools(Arc::new(stub_dynamic::<DynamicToolResult>(&[
                DynamicEvent::StepStarted,
            ])))
        }
        "tools/ask_question" => Export::Tool(stub_native_tool(
            "Ask the user a question.",
            ToolExecution::Native,
            CompiledToolBehavior {
                availability: vec![ToolAvailabilityCondition::RequiresRequestInput],
                handling: Some(CompiledToolHandling::RequestInput {
                    request: RequestInputKind::Question,
                }),
                presentation: None,
                shape: None,
            },
        )),
        "tools/task_cancel" => Export::Tool(stub_native_tool(
            "Cancel a background task.",
            ToolExecution::Native,
            CompiledToolBehavior {
                availability: vec![ToolAvailabilityCondition::RootSession],
                handling: Some(CompiledToolHandling::Dispatch {
                    action: DispatchAction::TaskCancel,
                }),
                presentation: None,
                shape: None,
            },
        )),
        "tools/web_search" => Export::WebSearch(WebSearchProvider::Exa),
        "tools/agent" => Export::Tool(stub_native_tool(
            "Delegate work to a subagent. This call starts a background task and returns a task receipt immediately.",
            ToolExecution::BackgroundInline(noop_execute()),
            CompiledToolBehavior {
                availability: vec![ToolAvailabilityCondition::RootSession],
                handling: Some(CompiledToolHandling::Dispatch {
                    action: DispatchAction::SelfAgent,
                }),
                presentation: None,
                shape: None,
            },
        )),
        "channels/eve" => Export::Channel(StubChannel::routes(eve_channel_routes())),
        "channels/home" => Export::Channel(StubChannel::routes(vec![
            (ChannelRouteMethod::Get, "/"),
            (ChannelRouteMethod::Head, "/"),
        ])),
        _ => return None,
    })
}

/// The memory wrapper template loader: a dynamic tool resolver on `turn.started` with callback
/// rebinding, anchored on the selected memory export.
pub fn memory_wrapper_template_loader() -> ProgrammaticNamespaceLoader {
    Arc::new(|context| {
        let slot = context.parameters.get("slot").and_then(|v| v.as_str());
        let logical_path = context
            .parameters
            .get("memoryLogicalPath")
            .and_then(|v| v.as_str());
        let export_name = context
            .parameters
            .get("memoryExportName")
            .and_then(|v| v.as_str());
        let dependency = context.dependencies.get("memory");
        let (Some(_slot), Some(logical_path), Some(export_name), Some(dependency)) =
            (slot, logical_path, export_name, dependency)
        else {
            return Err(compile_err!(
                "The compiled memory wrapper binding is missing its selected memory source."
            ));
        };
        let selected = dependency
            .get(export_name)
            .map(|value| value.materialize())
            .transpose()?;
        match selected {
            Some(Export::Memory(_)) => {}
            _ => {
                return Err(compile_err!(
                    "Expected the memory export \"{export_name}\" from \"{logical_path}\" to be created with defineMemory()."
                ));
            }
        }
        Ok(ModuleNamespace::default_export(Export::DynamicTools(
            Arc::new(
                stub_dynamic::<DynamicToolResult>(&[DynamicEvent::TurnStarted])
                    .with_callback_rebind(),
            ),
        )))
    })
}

/// A framework registry whose slots carry eve's default shapes without real behavior.
pub fn test_framework_registry(grammar: &ModuleGrammar) -> AgentSourceRegistry {
    create_framework_registry(
        "0.0.0-test",
        grammar.primary_extension,
        &|slot| framework_slot_export(slot).map(loader_for),
        memory_wrapper_template_loader(),
    )
    .expect("framework registry")
}

/// Everything a compile needs, owned so tests can borrow an environment from it.
pub struct TestEnvironment {
    pub framework: AgentSourceRegistry,
    pub loader: MapAuthoredModuleLoader,
    pub catalog: BuiltInModelCatalog,
    pub project_source: MemoryProjectSource,
    pub grammar: ModuleGrammar,
}

impl TestEnvironment {
    pub fn eve() -> Self {
        Self::with_grammar(ModuleGrammar::eve())
    }

    pub fn with_grammar(grammar: ModuleGrammar) -> Self {
        Self {
            framework: test_framework_registry(&grammar),
            loader: MapAuthoredModuleLoader::new(),
            catalog: BuiltInModelCatalog::new(),
            project_source: MemoryProjectSource::from_files::<[(String, String); 0], String, String>(
                [],
            ),
            grammar,
        }
    }

    pub fn env<'a>(&'a self, registries: Vec<&'a AgentSourceRegistry>) -> CompileEnvironment<'a> {
        CompileEnvironment {
            framework_registry: &self.framework,
            source_registries: registries,
            model_catalog: &self.catalog,
            authored_loader: &self.loader,
            project_source: &self.project_source,
            grammar: &self.grammar,
        }
    }
}
