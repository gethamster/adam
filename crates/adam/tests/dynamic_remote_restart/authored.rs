use super::*;
use adam_compiler::loader::MapAuthoredModuleLoader;
use adam_compiler::model_catalog::BuiltInModelCatalog;
use adam_compiler::module_map::create_programmatic_compiled_module_map;
use adam_compiler::namespace::ModuleNamespace;
use adam_compiler::normalize_helpers::CompileEnvironment;
use adam_context::keys::RuntimeModelReference;
use adam_definitions::agent::ModelInstance;
use adam_definitions::dynamic::{DynamicDefinition, DynamicResolveContext, DynamicResolver};
use adam_definitions::subagent::{DynamicSubagentResult, SubagentExport};
use adam_definitions::{BoxFuture, Export};
use adam_discover::discover_agent::{DiscoverRole, discover_agent_with};
use adam_discover::testing::{MemoryAgentProjectInput, build_memory_agent_project};
use adam_model::mock::{MockModel, MockModelResponse, MockModelToolCall};
use adam_model::resolve::ModelResolver;
use adam_runtime::runtime_session::{BundledCompiledArtifacts, install_bundled_compiled_artifacts};
use std::collections::BTreeMap;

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

pub(super) fn actor(tenant: &str) -> adam_protocol::SessionAuthContext {
    serde_json::from_value(json!({"attributes":{"tenant":tenant},"authenticator":"fixture","principalId":"alice","principalType":"user"})).unwrap()
}

async fn resolve(
    ctx: DynamicResolveContext,
    origin: String,
    phase: String,
    case: String,
    log: Log,
) -> Result<DynamicSubagentResult, adam_definitions::BoxError> {
    let adam_protocol::AuthAttributeValue::One(tenant) =
        &ctx.session.auth.current.as_ref().unwrap().attributes["tenant"]
    else {
        panic!("fixture tenant is scalar")
    };
    let tenant = tenant.clone();
    let turn = ctx.turn.as_ref().unwrap().id.clone();
    let channel = ctx.channel.kind.clone().unwrap();
    let mut captured = serde_json::Map::new();
    for (scope, value) in [
        ("tenant", json!(tenant)),
        ("turn", json!(turn)),
        ("channel", json!(channel)),
    ] {
        let key = json!({"scope":scope,"value":value,"revision":if case=="memo" {2} else {1}});
        let observations = log.clone();
        let observed = value.clone();
        let observed_key = key.clone();
        let value = ctx
            .memo
            .get_or_init(key, move |_| async move {
                observations
                    .lock()
                    .unwrap()
                    .push(json!({"kind":"memo","key":observed_key,"value":observed}));
                Ok(observed)
            })
            .await?;
        captured.insert(scope.into(), value);
    }
    let captured = Value::Object(captured);
    log.lock()
        .unwrap()
        .push(json!({"kind":"resolver","opening":captured,"sessionId":ctx.session.id}));
    let destination = if case == "url" {
        format!("{origin}/changed")
    } else {
        format!("{origin}/{}", captured["tenant"].as_str().unwrap())
    };
    let observations = log.clone();
    let opening = captured.clone();
    Ok(DynamicSubagentResult::Remote(adam::define_remote_agent(
        adam::RemoteAgentInput {
            remote_protocol: adam_definitions::subagent::RemoteAgentProtocol::NativeUnversioned,
            auth: None,
            description: "A remote child with opening-bound observations".into(),
            forward_principal: Some(false),
            headers: Some(adam::HeadersValue::Resolver(Arc::new(move || {
                let opening = opening.clone();
                let phase = phase.clone();
                let observations = observations.clone();
                Box::pin(async move {
                    use adam_context::ContextReaderExt;
                    let context = adam_context::load_context()
                        .expect("credential callback has its opening scope");
                    let session = context
                        .lock()
                        .require(&adam_context::keys::SESSION_KEY)?
                        .clone();
                    let adam_protocol::AuthAttributeValue::One(tenant) =
                        &session.auth.current.as_ref().unwrap().attributes["tenant"]
                    else {
                        panic!("fixture tenant is scalar")
                    };
                    assert_eq!(tenant, opening["tenant"].as_str().unwrap());
                    assert_eq!(session.turn.id, opening["turn"].as_str().unwrap());
                    let mut log = observations.lock().unwrap();
                    let sequence = log
                        .iter()
                        .filter(|entry| entry["kind"] == "credential")
                        .count();
                    log.push(json!({"kind":"credential","opening":opening,"phase":phase,"sequence":sequence}));
                    Ok(BTreeMap::from([
                        (
                            "authorization".into(),
                            format!("Bearer fixture-{phase}-{sequence}"),
                        ),
                        ("x-opening".into(), serde_json::to_string(&opening).unwrap()),
                    ]))
                })
            }))),
            output_schema: None,
            path: None,
            tool: None,
            url: Some(adam::RemoteAgentUrl::Static(destination)),
        },
    )))
}

pub(super) fn install(origin: &str, phase: &str, case: &str, log: Log, prior: &Value) {
    let prior = prior.clone();
    let model_log = log.clone();
    adam_session::node_step::install_default_model_resolver(Arc::new(Model(MockModel::respond(
        move |request| {
            let message = request.last_user_message.as_deref().unwrap_or("");
            let Some(command) = message
                .lines()
                .find(|line| line.starts_with("open-") || line.starts_with("continue-"))
            else {
                return MockModelResponse::from("Done.");
            };
            let command = command.trim();
            let call = format!("{command}-call");
            if request.tool_results.iter().any(|result| result.id == call) {
                return MockModelResponse::from("Done.");
            }
            model_log.lock().unwrap().push(json!({"kind":"model","command":command,"tools":request.tools.iter().map(|tool|tool.name.clone()).collect::<Vec<_>>()}));
            assert!(request.tools.iter().any(|tool| tool.name == "selected"));
            let mut input = json!({"message":command});
            if let Some(tenant) = command.strip_prefix("continue-") {
                input["agentId"] = prior["parents"][tenant]["agentId"].clone();
            }
            MockModelResponse {
                tool_calls: vec![MockModelToolCall {
                    name: "selected".into(),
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
    let origin = origin.to_string();
    let phase = phase.to_string();
    let case_owned = case.to_string();
    let selected = {
        let origin = origin.clone();
        let phase = phase.clone();
        let case = case_owned.clone();
        let log = log.clone();
        let resolver: DynamicResolver<DynamicSubagentResult> = Arc::new(move |ctx| {
            Box::pin(resolve(
                ctx,
                origin.clone(),
                phase.clone(),
                case.clone(),
                log.clone(),
            ))
        });
        Export::Subagent(SubagentExport::Dynamic {
            definition: Arc::new(DynamicDefinition::new(resolver)),
            build: None,
        })
    };
    let selected_path = if case == "name" {
        "subagents/renamed.ts"
    } else {
        "subagents/selected.ts"
    };
    let mut files = vec![
        ("agent.ts", ""),
        ("channels/opening-a.ts", ""),
        ("channels/opening-b.ts", ""),
    ];
    if case != "source" {
        files.push((selected_path, ""));
    }
    let project = build_memory_agent_project(MemoryAgentProjectInput::default().agent_files(files));
    let mut loader = MapAuthoredModuleLoader::new();
    loader.insert(
        adam_discover::path::join2(&project.agent_root, "agent.ts"),
        ModuleNamespace::default_export(Export::Agent(Arc::new(
            adam_definitions::agent::AgentDefinition::new("openai/gpt-5.4"),
        ))),
    );
    for kind in ["opening-a", "opening-b"] {
        let channel = adam_channel::define_channel::define_channel(
            adam_channel::define_channel::ChannelDefinition::<()>::new(vec![
                adam_channel::routes::get(format!("/{kind}"), |_, _| async {
                    Ok(adam_channel::http::ChannelResponse::ok_json(&json!({})))
                }),
            ])
            .kind_hint(kind),
        );
        loader.insert(
            adam_discover::path::join2(&project.agent_root, &format!("channels/{kind}.ts")),
            ModuleNamespace::default_export(Export::Channel(channel)),
        );
    }
    if case != "source" {
        loader.insert(
            adam_discover::path::join2(&project.agent_root, selected_path),
            ModuleNamespace::default_export(selected),
        );
    }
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
