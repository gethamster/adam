use super::*;
use adam_compiler::loader::MapAuthoredModuleLoader;
use adam_compiler::model_catalog::BuiltInModelCatalog;
use adam_compiler::module_map::create_programmatic_compiled_module_map;
use adam_compiler::namespace::ModuleNamespace;
use adam_compiler::normalize_helpers::CompileEnvironment;
use adam_context::keys::RuntimeModelReference;
use adam_definitions::agent::ModelInstance;
use adam_definitions::dynamic::{DynamicDefinition, DynamicResolver};
use adam_definitions::subagent::{DynamicSubagentResult, SubagentExport};
use adam_definitions::{BoxFuture, Export};
use adam_discover::discover_agent::{DiscoverRole, discover_agent_with};
use adam_discover::testing::{MemoryAgentProjectInput, build_memory_agent_project};
use adam_model::mock::{MockModel, MockModelResponse, MockModelToolCall};
use adam_model::resolve::ModelResolver;
use adam_runtime::runtime_session::{BundledCompiledArtifacts, install_bundled_compiled_artifacts};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};

struct Model(MockModel);
impl ModelResolver for Model {
    fn resolve(
        &self,
        _: &RuntimeModelReference,
        _: Option<&ModelInstance>,
    ) -> BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let model = self.0.clone();
        Box::pin(async move { Ok(Arc::new(model) as adam_model::SharedModel) })
    }
    fn resolve_id(
        &self,
        _: &str,
    ) -> BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let model = self.0.clone();
        Box::pin(async move { Ok(Arc::new(model) as adam_model::SharedModel) })
    }
}

pub(super) fn actor(name: &str) -> adam_protocol::SessionAuthContext {
    serde_json::from_value(json!({
        "attributes":{"acceptedSource":name},"authenticator":"fixture",
        "principalId":if name == "stranger" {"mallory"} else {"alice"},
        "principalType":"user"
    }))
    .unwrap()
}

fn remote(
    origin: &str,
    name: &str,
    current: bool,
    forward_principal: bool,
) -> adam_definitions::subagent::RemoteAgentDefinition {
    let sequence = Arc::new(AtomicUsize::new(0));
    let destination = format!("{origin}/{name}");
    let name = name.to_owned();
    adam::define_remote_agent(adam::RemoteAgentInput {
        remote_protocol: if current {
            adam_definitions::subagent::RemoteAgentProtocol::Current
        } else {
            adam_definitions::subagent::RemoteAgentProtocol::NativeUnversioned
        },
        description: "A current remote protocol fixture peer".into(),
        forward_principal: Some(forward_principal),
        headers: Some(adam::HeadersValue::Resolver(Arc::new(move || {
            let sequence = sequence.fetch_add(1, Ordering::SeqCst);
            let name = name.clone();
            Box::pin(async move {
                Ok(BTreeMap::from([
                    (
                        "authorization".into(),
                        format!("Bearer fixture-{name}-{sequence}"),
                    ),
                    ("x-definition".into(), name),
                ]))
            })
        }))),
        url: Some(adam::RemoteAgentUrl::Static(destination)),
        ..Default::default()
    })
}

pub(super) fn install(origin: &str, current: bool, forward_principal: bool) {
    adam_session::node_step::install_default_model_resolver(Arc::new(Model(MockModel::respond(
        |request| {
            let Some(command) = request
                .last_user_message
                .as_deref()
                .unwrap_or("")
                .lines()
                .find(|line| line.starts_with("open-") || line.starts_with("continue-"))
                .map(str::trim)
            else {
                return MockModelResponse::from("Done.");
            };
            let (command, agent_id) = command
                .split_once(' ')
                .map_or((command, None), |(command, id)| (command, Some(id)));
            let call = format!("{command}-call");
            if request.tool_results.iter().any(|result| result.id == call) {
                return MockModelResponse::from("Done.");
            }
            let name = command
                .strip_prefix("open-")
                .or_else(|| command.strip_prefix("continue-"))
                .unwrap();
            let mut input = json!({"message":command});
            if let Some(agent_id) = agent_id {
                input["agentId"] = json!(agent_id);
            }
            MockModelResponse {
                tool_calls: vec![MockModelToolCall {
                    name: name.into(),
                    input: Some(input),
                    id: Some(call),
                }],
                ..Default::default()
            }
        },
    ))));
    let framework = adam_tools::framework::framework_registry(".ts", &|slot| {
        slot.strip_prefix("channels/").map(|name| {
            Export::Channel(adam_channel::define_channel::define_channel(
                adam_channel::define_channel::ChannelDefinition::<()>::new(vec![
                    adam_channel::routes::get(format!("/{name}"), |_, _| async {
                        Ok(adam_channel::http::ChannelResponse::ok_json(&json!({})))
                    }),
                ]),
            ))
        })
    })
    .unwrap();
    let project = build_memory_agent_project(MemoryAgentProjectInput::default().agent_files(vec![
        ("agent.ts", ""),
        ("channels/opening.ts", ""),
        ("subagents/static.ts", ""),
        ("subagents/dynamic.ts", ""),
    ]));
    let mut loader = MapAuthoredModuleLoader::new();
    loader.insert(
        adam_discover::path::join2(&project.agent_root, "agent.ts"),
        ModuleNamespace::default_export(Export::Agent(Arc::new(
            adam_definitions::agent::AgentDefinition::new("openai/gpt-5.4"),
        ))),
    );
    let channel = adam_channel::define_channel::define_channel(
        adam_channel::define_channel::ChannelDefinition::<()>::new(vec![
            adam_channel::routes::get("/opening", |_, _| async {
                Ok(adam_channel::http::ChannelResponse::ok_json(&json!({})))
            }),
        ])
        .kind_hint("opening"),
    );
    loader.insert(
        adam_discover::path::join2(&project.agent_root, "channels/opening.ts"),
        ModuleNamespace::default_export(Export::Channel(channel)),
    );
    loader.insert(
        adam_discover::path::join2(&project.agent_root, "subagents/static.ts"),
        ModuleNamespace::default_export(
            remote(origin, "static", current, forward_principal).into(),
        ),
    );
    let origin = origin.to_owned();
    let resolver: DynamicResolver<DynamicSubagentResult> = Arc::new(move |ctx| {
        let origin = origin.clone();
        Box::pin(async move {
            // A durable opening observation makes the dynamic path exercise real restoration.
            let observed = ctx
                .memo
                .get_or_init(json!({"fixture":"remote-protocol"}), |_| async {
                    Ok(json!("dynamic"))
                })
                .await?;
            assert_eq!(observed, "dynamic");
            Ok(DynamicSubagentResult::Remote(remote(
                &origin,
                "dynamic",
                current,
                forward_principal,
            )))
        })
    });
    loader.insert(
        adam_discover::path::join2(&project.agent_root, "subagents/dynamic.ts"),
        ModuleNamespace::default_export(Export::Subagent(SubagentExport::Dynamic {
            definition: Arc::new(DynamicDefinition::new(resolver)),
            build: None,
        })),
    );
    let discovered = discover_agent_with(
        project.cx(),
        &project.agent_root,
        &project.app_root,
        DiscoverRole::Agent,
    )
    .unwrap();
    let catalog = BuiltInModelCatalog::new();
    let env = CompileEnvironment {
        framework_registry: &framework,
        source_registries: vec![],
        model_catalog: &catalog,
        authored_loader: &loader,
        project_source: &project.source,
        grammar: &project.grammar,
    };
    let mut diagnostics = Vec::new();
    let manifest =
        adam_compiler::compile_agent_manifest(&discovered.manifest, &env, &mut diagnostics)
            .unwrap();
    assert!(
        !diagnostics
            .iter()
            .any(|d| d.severity == adam_discover::diagnostics::DiscoverDiagnosticSeverity::Error),
        "{diagnostics:?}"
    );
    let module_map =
        create_programmatic_compiled_module_map(&manifest, &[&framework], &loader).unwrap();
    install_bundled_compiled_artifacts(BundledCompiledArtifacts {
        manifest: Arc::new(manifest),
        metadata: None,
        module_map: Arc::new(module_map),
    });
}
