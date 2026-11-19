//! Shared real compiled fixture for SessionRuntime and the owning Host route test.
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use adam_channel::compiled_channel::Channel;
use adam_channel::invoke_tool::{AuthoredToolRouteOwner, InvokeToolOptions};
use adam_compiler::compile_from_memory::{CompileFromMemoryInput, compile_from_memory};
use adam_compiler::model_catalog::BuiltInModelCatalog;
use adam_compiler::source_graph::ProgrammaticAgentModule;
use adam_context::state::define_state;
use adam_definitions::Export;
use adam_definitions::agent::AgentDefinition;
use adam_definitions::approval::{Approval, ApprovalStatus};
use adam_definitions::authorization::{AuthorizationChallenge, AuthorizationSignal};
use adam_definitions::context::CancelToken;
use adam_definitions::extension::BoundExtensionConfig;
use adam_definitions::extension_scope::ExtensionConfigScope;
use adam_definitions::extension_scoped_export::scope_export;
use adam_definitions::tool::{
    CompiledToolBehavior, CompiledToolHandling, RequestInputKind, ToolDefinition, ToolExecution,
    ToolOutcome,
};
use adam_protocol::{JsonValue, SessionAuthContext};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle;
use adam_runtime::runtime_session::BundledCompiledArtifacts;
use adam_session::workflow_registry::register_session_workflows;
use adam_session::workflow_runtime::{SessionRuntime, SessionRuntimeConfig};
use adam_workflow::{Engine, EngineConfig, MemoryStore, WorkflowRegistry};
use serde_json::json;

#[derive(Default)]
pub struct Observations {
    pub model_resolutions: AtomicUsize,
    pub sandbox_opens: AtomicUsize,
    pub sign_in_starts: AtomicUsize,
    pub executions: Mutex<Vec<JsonValue>>,
    pub policies: Mutex<Vec<JsonValue>>,
}

struct UnusedSandbox(Arc<Observations>);
impl adam_definitions::sandbox::SandboxBackend for UnusedSandbox {
    fn name(&self) -> &str {
        "standalone-unused"
    }
    fn create(
        &self,
        _: adam_definitions::sandbox::SandboxBackendCreateInput,
    ) -> adam_definitions::BoxFuture<
        '_,
        Result<
            Box<dyn adam_definitions::sandbox::SandboxBackendHandle>,
            adam_definitions::BoxError,
        >,
    > {
        self.0.sandbox_opens.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Err("standalone fixture must not open a sandbox".into()) })
    }
    fn prewarm(
        &self,
        _: adam_definitions::sandbox::SandboxBackendPrewarmInput,
    ) -> adam_definitions::BoxFuture<
        '_,
        Result<adam_definitions::sandbox::SandboxBackendPrewarmResult, adam_definitions::BoxError>,
    > {
        self.0.sandbox_opens.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Err("standalone fixture must not prewarm a sandbox".into()) })
    }
}

pub fn principal(id: &str) -> SessionAuthContext {
    serde_json::from_value(json!({"attributes":{},"authenticator":"fixture",
        "issuer":"fixture","principalType":"user","principalId":id}))
    .unwrap()
}

pub fn options(current: &str, initiator: Option<Option<&str>>) -> InvokeToolOptions {
    InvokeToolOptions {
        auth: principal(current),
        initiator: initiator.map(|value| value.map(principal)),
        abort: CancelToken::new(),
        trace_parent: None,
    }
}

pub fn runtime() -> (Arc<SessionRuntime>, Arc<MemoryStore>) {
    let registry = WorkflowRegistry::new();
    register_session_workflows(&registry);
    let store = Arc::new(MemoryStore::new());
    let engine = Engine::new(
        store.clone(),
        registry,
        EngineConfig::for_deployment("standalone-proof"),
    );
    (
        SessionRuntime::new(engine, SessionRuntimeConfig::default()),
        store,
    )
}

pub async fn owner() -> AuthoredToolRouteOwner {
    let bundle =
        get_compiled_runtime_agent_bundle(&RuntimeCompiledArtifactsSource::bundled(), None)
            .await
            .unwrap();
    let route = bundle
        .all_channels()
        .into_iter()
        .find(|route| route.name == "mcp")
        .expect("real compiled authored MCP slot");
    AuthoredToolRouteOwner::from_route(&route).unwrap()
}

pub fn artifacts(observations: Arc<Observations>) -> BundledCompiledArtifacts {
    artifacts_with_channel(
        observations,
        adam_channel::define_channel::define_channel(
            adam_channel::define_channel::ChannelDefinition::<()> {
                kind_hint: Some("mcp".into()),
                routes: vec![adam_channel::routes::get("/fixture/mcp", |_, _| async {
                    Ok(adam_channel::http::ChannelResponse::new(
                        http::StatusCode::NOT_FOUND,
                    ))
                })],
                ..Default::default()
            },
        ),
    )
}

pub fn artifacts_with_channel(
    observations: Arc<Observations>,
    channel: Channel,
) -> BundledCompiledArtifacts {
    adam_session::node_step::install_default_model_resolver(Arc::new(NoModel(
        observations.clone(),
    )));
    let framework = adam_tools::framework::framework_registry(".ts", &|slot| {
        slot.strip_prefix("channels/").map(|name| {
            Export::Channel(adam_channel::define_channel::define_channel(
                adam_channel::define_channel::ChannelDefinition::<()>::new(vec![
                    adam_channel::routes::get(&format!("/fixture/{name}"), |_, _| async {
                        Ok(adam_channel::http::ChannelResponse::new(
                            http::StatusCode::NOT_FOUND,
                        ))
                    }),
                ]),
            ))
        })
    })
    .unwrap();
    let mut input = CompileFromMemoryInput::model("openai/gpt-5.4");
    input.name = Some("standalone-proof".into());
    let policy_observations = observations.clone();
    let mut agent = AgentDefinition::new("openai/gpt-5.4");
    agent.approval = Some(Arc::new(move |context| {
        let observations = policy_observations.clone();
        Box::pin(async move {
            observations.policies.lock().unwrap().push(json!({
                "tool":context.tool_name, "auth":context.session.session().auth,
            }));
            Ok(match context.tool_name.as_str() {
                "denied" => ApprovalStatus::Denied {
                    reason: Some("agent policy".into()),
                },
                "approval" => ApprovalStatus::UserApproval,
                "tool_denied" | "tool_approval" => ApprovalStatus::Approved { reason: None },
                _ => ApprovalStatus::NotApplicable,
            })
        })
    }));
    input.agent = Some(agent);
    let sandbox_observations = observations.clone();
    input.modules.push(ProgrammaticAgentModule::default_export(
        "sandbox.ts",
        move || {
            use adam_definitions::sandbox::{
                OwnSandboxDefinition, SandboxBackendSource, SandboxDefinition,
            };
            Ok(Export::Sandbox(Arc::new(SandboxDefinition::Own(
                OwnSandboxDefinition {
                    backend: Some(SandboxBackendSource::Value(Arc::new(UnusedSandbox(
                        sandbox_observations.clone(),
                    )))),
                    description: None,
                    on_session: None,
                    bootstrap: None,
                    revalidation_key: None,
                },
            ))))
        },
    ));
    input.modules.push(ProgrammaticAgentModule::default_export(
        "channels/mcp.ts",
        move || Ok(Export::Channel(channel.clone())),
    ));
    for (name, label) in [("identity_a", "scope-a"), ("identity_b", "scope-b")] {
        let observations = observations.clone();
        let counter = Arc::new(define_state(&format!("standalone.{name}"), || 0_u32).unwrap());
        let scope = ExtensionConfigScope::default().with_mount(
            "fixture".into(),
            "fixture-package".into(),
            BoundExtensionConfig {
                package_name: "fixture-package".into(),
                config_json: json!({"label":label}),
                config: Arc::new(()),
            },
        );
        input.modules.push(ProgrammaticAgentModule::default_export(format!("tools/{name}.ts"), move || {
            let observations = observations.clone();
            let counter = counter.clone();
            let tool = ToolDefinition::new("Inspect actual standalone caller and source scope", schema(), Arc::new(move |input, context| {
                let observations = observations.clone();
                let counter = counter.clone();
                Box::pin(async move {
                    let before = scope_label();
                    tokio::task::yield_now().await;
                    let after = scope_label();
                    counter.update(|value| value + 1).unwrap();
                    let value = json!({"input":input,"auth":context.session().auth,
                        "session":context.session().id,"call":context.call_id(),"tool":context.tool_name(),
                        "before":before,"after":after,"count":counter.get().unwrap(),
                        "completionLease":context.completion_lease().is_some()});
                    observations.executions.lock().unwrap().push(value.clone());
                    Ok(ToolOutcome::Value(value))
                })
            }));
            Ok(scope_export(Export::Tool(Arc::new(tool)), &scope))
        }));
    }
    for name in [
        "scalar",
        "denied",
        "approval",
        "tool_denied",
        "tool_approval",
        "auth_required",
        "nonexecute",
        "workflow",
    ] {
        let observations = observations.clone();
        input.modules.push(ProgrammaticAgentModule::default_export(format!("tools/{name}.ts"), move || {
            let observations = observations.clone();
            let mut tool = ToolDefinition::new("Standalone fixture tool", schema(), Arc::new(move |_, context| {
                let observations = observations.clone();
                Box::pin(async move {
                    observations.executions.lock().unwrap().push(json!({"tool":context.tool_name(),"auth":context.session().auth}));
                    if context.tool_name() == "auth_required" {
                        let challenge: AuthorizationChallenge = serde_json::from_value(json!({
                            "name":"fixture-account","challenge":{},"hookUrl":"https://fixture.invalid/callback"
                        })).unwrap();
                        return Ok(ToolOutcome::Authorization(AuthorizationSignal::new(vec![challenge])));
                    }
                    Ok(ToolOutcome::Value(json!(7)))
                })
            }));
            tool.approval = match name {
                "denied" | "approval" => Some(Approval::Policy(Arc::new(|_| Box::pin(async {
                    Ok(ApprovalStatus::Approved { reason: None })
                })))),
                "tool_denied" => Some(Approval::Policy(Arc::new(|_| Box::pin(async {
                    Ok(ApprovalStatus::Denied { reason: Some("tool policy".into()) })
                })))),
                "tool_approval" => Some(Approval::always()),
                _ => None,
            };
            if name == "nonexecute" { tool.execution = ToolExecution::Native;
                    tool.behavior = Some(CompiledToolBehavior { handling: Some(CompiledToolHandling::RequestInput { request: RequestInputKind::Question }), ..Default::default() }); }
            if name == "workflow" {
                tool.execution = ToolExecution::Workflow {
                    workflow_id:"workflow//standalone-proof/never//execute".into(),
                    execute:Arc::new(|_, _| Box::pin(async { panic!("standalone must never dispatch workflow") })),
                };
            }
            Ok(Export::Tool(Arc::new(tool)))
        }));
    }
    let required_observations = observations.clone();
    input.modules.push(ProgrammaticAgentModule::default_export(
        "tools/requires_token.ts",
        move || {
            let observations = required_observations.clone();
            let starts = observations.clone();
            let provider = adam_definitions::connection::define_interactive_authorization(
                adam_definitions::connection::InteractiveAuthorizationDefinition {
                    display_name: Some("Standalone account".into()),
                    connector: None,
                    evict: None,
                    get_token: Arc::new(|_| {
                        Box::pin(async {
                            Err(adam_definitions::connection::ConnectionAuthError::required(
                                "requires_token",
                            ))
                        })
                    }),
                    start_authorization: Arc::new(move |_, _| {
                        starts.sign_in_starts.fetch_add(1, Ordering::SeqCst);
                        Box::pin(async {
                            panic!("standalone must not start interactive authorization")
                        })
                    }),
                    complete_authorization: Arc::new(|_| {
                        Box::pin(async { panic!("standalone has no callback to complete") })
                    }),
                },
            );
            Ok(Export::Tool(Arc::new(ToolDefinition::new(
                "Requires an existing signed-in account",
                schema(),
                Arc::new(move |_, context| {
                    let provider = provider.clone();
                    let observations = observations.clone();
                    Box::pin(async move {
                        context.get_token(provider, None).await?;
                        observations
                            .executions
                            .lock()
                            .unwrap()
                            .push(json!({"tool":"requires_token"}));
                        Ok(ToolOutcome::Value(json!({"effect":true})))
                    })
                }),
            ))))
        },
    ));
    let compiled = compile_from_memory(&framework, &BuiltInModelCatalog::new(), input).unwrap();
    BundledCompiledArtifacts {
        manifest: Arc::new(compiled.manifest),
        metadata: None,
        module_map: Arc::new(compiled.module_map),
    }
}

pub fn schema() -> adam_protocol::JsonObject {
    json!({"type":"object","properties":{"value":{"type":"string"}},"required":["value"],"additionalProperties":false})
        .as_object().unwrap().clone()
}
fn scope_label() -> JsonValue {
    ExtensionConfigScope::current()
        .unwrap()
        .for_namespace("fixture")
        .unwrap()
        .config_json["label"]
        .clone()
}

/// A model-free route must never enter provider selection, even if the fixture has a model.
struct NoModel(Arc<Observations>);
impl adam_model::resolve::ModelResolver for NoModel {
    fn resolve(
        &self,
        _: &adam_context::keys::RuntimeModelReference,
        _: Option<&adam_definitions::agent::ModelInstance>,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        self.0.model_resolutions.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { panic!("standalone authored tool attempted model resolution") })
    }
    fn resolve_id(
        &self,
        _: &str,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        self.0.model_resolutions.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { panic!("standalone authored tool attempted model resolution") })
    }
}
