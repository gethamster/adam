//! Real ordinary evaluation, native dispatch reservation and private stream commit faults.
#![allow(clippy::disallowed_methods)]
use super::*;
use crate::child_binding::{ChildBindingLog, StartState};
use crate::http::testing::FakeRemoteHttp;
use crate::tools::invoke_preparation::OwnerAgentDispatchPlanEntry;
use crate::tools::invoke_step::{
    AgentInvocationDispatchResult, DispatchAgentInvocation, dispatch_agent_invocation,
};
use crate::tools::start::{SubagentStartTarget, subagent_parent_context};
use adam_compiler::loader::MapAuthoredModuleLoader;
use adam_compiler::model_catalog::BuiltInModelCatalog;
use adam_compiler::module_map::create_programmatic_compiled_module_map;
use adam_compiler::namespace::ModuleNamespace;
use adam_compiler::normalize_helpers::CompileEnvironment;
use adam_context::keys::{RuntimeModelReference, SESSION_ID_KEY, STATIC_MODEL_REFERENCE_KEY};
use adam_context::{ContextContainer, share};
use adam_definitions::dynamic::{DynamicDefinition, DynamicResolver};
use adam_definitions::subagent::{
    DynamicSubagentResult, HeadersValue, RemoteAgentInput, SubagentExport, define_remote_agent,
};
use adam_definitions::{BoxFuture, Export};
use adam_discover::discover_agent::{DiscoverRole, discover_agent_with};
use adam_discover::testing::{MemoryAgentProjectInput, build_memory_agent_project};
use adam_harness::handles::query::read_agent_handles;
use adam_harness::handles::store::{AgentAddress, AgentHandle};
use adam_model::ModelResult;
use adam_model::catalog::{RuntimeModelCatalog, RuntimeModelMetadata};
use adam_protocol::{
    JsonObject, RuntimeAgentDispatchRequest, SessionStartedData, StepStartedData, StreamEventBody,
    TurnStartedData,
};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle;
use adam_runtime::dynamic_remote_credentials::capture_dynamic_remote_opening;
use adam_runtime::lifecycles::dynamic_subagent_lifecycle::{
    EvaluateDynamicSubagentsInput, evaluate_dynamic_subagents, get_dynamic_subagent_selection,
};
use adam_runtime::lifecycles::resolve_context::prepare_dynamic_revision;
use adam_runtime::runtime_context_keys::{BUNDLE_KEY, CompiledBundle};
use adam_runtime::runtime_session::{BundledCompiledArtifacts, with_bundled_compiled_artifacts};
use adam_workflow::testing::{ChaosMode, ChaosStore};
use adam_workflow::{Engine, MemoryStore, StartOptions, WorkflowRegistry};
use serde_json::json;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

const PRIVATE_NAMESPACE: &str = "eve.internal.remoteChildBindings.v1";
struct Catalog;
impl RuntimeModelCatalog for Catalog {
    fn get_by_gateway_id(
        &self,
        _: &str,
    ) -> BoxFuture<'_, ModelResult<Option<RuntimeModelMetadata>>> {
        Box::pin(async { panic!("remote evaluation must not request a live model/catalog") })
    }

    fn get_by_provider_model_id(
        &self,
        _: &str,
        _: &str,
    ) -> BoxFuture<'_, ModelResult<Option<RuntimeModelMetadata>>> {
        Box::pin(async { panic!("remote evaluation must not request a live model/catalog") })
    }
}

#[derive(Default)]
struct Counts {
    memos: AtomicUsize,
    credentials: AtomicUsize,
    refuse_auth_once: AtomicBool,
}

fn artifacts(counts: Arc<Counts>) -> BundledCompiledArtifacts {
    let framework = adam_tools::framework::framework_registry(".ts", &|slot| {
        slot.strip_prefix("channels/").map(|name| {
            let path = if name == "home" {
                "/".to_string()
            } else {
                format!("/{name}")
            };
            Export::Channel(adam_channel::define_channel::define_channel(
                adam_channel::define_channel::ChannelDefinition::<()>::new(vec![
                    adam_channel::routes::get(&path, |_, _| async {
                        Ok(adam_channel::http::ChannelResponse::ok_json(&json!({})))
                    }),
                ]),
            ))
        })
    })
    .unwrap();
    let selected = {
        let counts = counts.clone();
        let resolver: DynamicResolver<DynamicSubagentResult> = Arc::new(move |ctx| {
            let counts = counts.clone();
            Box::pin(async move {
                let producer = counts.clone();
                let observed = ctx
                    .memo
                    .get_or_init(json!({"tenant":"opening"}), move |_| async move {
                        producer.memos.fetch_add(1, Ordering::SeqCst);
                        Ok(json!("opening"))
                    })
                    .await?;
                Ok(DynamicSubagentResult::Remote(define_remote_agent(
                    RemoteAgentInput {
                        description: "Native private binding fault control".into(),
                        url: Some("https://remote.fixture".into()),
                        headers: Some(HeadersValue::Resolver(Arc::new(move || {
                            let counts = counts.clone();
                            let observed = observed.clone();
                            Box::pin(async move {
                                counts.credentials.fetch_add(1, Ordering::SeqCst);
                                if counts.refuse_auth_once.swap(false, Ordering::SeqCst) {
                                    return Err(Box::new(
                                        adam_protocol::ConnectionAuthorizationRequiredError::new(
                                            "native-remote",
                                            None,
                                        ),
                                    )
                                        as adam_definitions::BoxError);
                                }
                                Ok(std::collections::BTreeMap::from([(
                                    "x-opening".into(),
                                    observed.as_str().unwrap().into(),
                                )]))
                            })
                        }))),
                        ..Default::default()
                    },
                )))
            })
        });
        Export::Subagent(SubagentExport::Dynamic {
            definition: Arc::new(DynamicDefinition::new(resolver)),
            build: None,
        })
    };
    let project = build_memory_agent_project(
        MemoryAgentProjectInput::default()
            .agent_files([("agent.ts", ""), ("subagents/selected.ts", "")]),
    );
    let mut loader = MapAuthoredModuleLoader::new();
    loader.insert(
        adam_discover::path::join2(&project.agent_root, "agent.ts"),
        ModuleNamespace::default_export(Export::Agent(Arc::new(
            adam_definitions::agent::AgentDefinition::new("openai/gpt-5.4"),
        ))),
    );
    loader.insert(
        adam_discover::path::join2(&project.agent_root, "subagents/selected.ts"),
        ModuleNamespace::default_export(selected),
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
    BundledCompiledArtifacts {
        manifest: Arc::new(manifest),
        metadata: None,
        module_map: Arc::new(module_map),
    }
}

async fn context(
    parent: &str,
) -> (
    ContextContainer,
    CompiledBundle,
    adam_context::DynamicRemoteAgentConfig,
) {
    let bundle =
        get_compiled_runtime_agent_bundle(&RuntimeCompiledArtifactsSource::bundled(), None)
            .await
            .unwrap();
    let mut context = ContextContainer::new();
    context.set(&BUNDLE_KEY, bundle.clone());
    context.set(&SESSION_ID_KEY, parent.into());
    let turn_agent = bundle.turn_agent();
    let adam_runtime::bootstrap::RuntimeTurnAgentModel::Static(model) = turn_agent.model else {
        panic!("private-start fixture requires its compiled static model");
    };
    let model_id = model.id.clone();
    context.set(
        &STATIC_MODEL_REFERENCE_KEY,
        Some(RuntimeModelReference {
            model,
            reasoning: turn_agent.reasoning,
        }),
    );
    for (position, body) in [
        StreamEventBody::SessionStarted(SessionStartedData::default()),
        StreamEventBody::TurnStarted(TurnStartedData {
            sequence: 0,
            turn_id: "opening-turn".into(),
            trace: None,
        }),
        StreamEventBody::StepStarted(StepStartedData {
            model_id,
            sequence: 0,
            step_index: 0,
            turn_id: "opening-turn".into(),
        }),
    ]
    .into_iter()
    .enumerate()
    {
        adam_context::record_dynamic_commit(&mut context, &body.stamp(None), position as u64);
    }
    let context = share(context);
    prepare_dynamic_revision(&context, "native-binding-fault", None);
    evaluate_dynamic_subagents(EvaluateDynamicSubagentsInput {
        ctx: &context,
        catalog: &Catalog,
        messages: &[],
        resolvers: &bundle.subagent_registry().dynamic_resolvers,
        channel_kind: Some("fixture".into()),
    })
    .await
    .unwrap();
    let node = bundle.subagent_registry().dynamic_resolvers[0]
        .node_id
        .clone();
    let config = match get_dynamic_subagent_selection(&*context.lock(), &node).unwrap() {
        adam_context::keys::DurableDynamicSubagentSelectionValue::Remote {
            remote_agent, ..
        } => remote_agent,
        _ => panic!("native ordinary evaluation selected a remote"),
    };
    let serialized = adam_context::serialize_context(&context.lock()).unwrap();
    (
        adam_context::deserialize_context(serialized).await.unwrap(),
        bundle,
        config,
    )
}

async fn dispatch(
    context: &ContextContainer,
    bundle: &CompiledBundle,
    bindings: &ChildBindingLog,
    config: &adam_context::DynamicRemoteAgentConfig,
    session: HarnessSession,
    http: &FakeRemoteHttp,
    resume: bool,
) -> AgentInvocationDispatchResult {
    let resolver = &bundle.subagent_registry().dynamic_resolvers[0];
    let call_id = if resume {
        "continue-call"
    } else {
        "opening-call"
    };
    let mut input = JsonObject::from_iter([("message".into(), json!("verify private binding"))]);
    let known = read_agent_handles(session.state.as_ref()).first().cloned();
    if resume {
        input.insert(
            "agentId".into(),
            json!(known.as_ref().unwrap().identity().id),
        );
    }
    let action = RuntimeAgentDispatchRequest::RemoteAgentCall {
        call_id: call_id.into(),
        description: "Native private binding fault control".into(),
        input,
        name: resolver.name.clone(),
        node_id: resolver.node_id.clone(),
        remote_agent_name: resolver.name.clone(),
    };
    let entry = if resume {
        OwnerAgentDispatchPlanEntry::Resume {
            action,
            agent_id: known.unwrap().identity().id.clone(),
        }
    } else {
        OwnerAgentDispatchPlanEntry::Start {
            target: SubagentStartTarget::Remote {
                action,
                dynamic_remote_agent: Some(config.clone()),
            },
        }
    };
    let binding = capture_dynamic_remote_opening(context, &resolver.node_id).unwrap();
    let start_bundle = bundle.clone();
    let start_bindings = bindings.clone();
    let start_config = config.clone();
    let start_http = http.clone();
    let parent = subagent_parent_context(
        call_id,
        None,
        None,
        &session.session_id,
        None,
        "opening-turn",
        0,
        None,
        None,
    );
    let parent_id = session.session_id.clone();
    let runtime = crate::test_support::RecordingRuntimes::new("unused", None).runtime;
    dispatch_agent_invocation(DispatchAgentInvocation {
        activity_work_identity: None,
        bundle,
        ctx: context,
        callback_base_url: Some("https://parent.fixture"),
        entry,
        owner_id: "native-owner",
        reply_to: "native-reply",
        session,
        session_id: &parent_id,
        turn_id: "opening-turn",
        sequence: 0,
        task_id: None,
        local_runtime: runtime,
        http,
        child_bindings: Some(bindings),
        allowance: None,
        start: Box::new(move |target, current_session, mint| {
            Box::pin(async move {
                start_remote_subagent(StartRemoteSubagent {
                    capabilities: None,
                    action: target.action(),
                    auth: None,
                    registry: start_bundle.subagent_registry(),
                    callback_base_url: Some("https://parent.fixture"),
                    current_session: current_session.clone(),
                    dynamic_remote_agent: Some(&start_config),
                    opening: Some(binding),
                    bundle: Some(start_bundle.clone()),
                    start_operation: Some(mint),
                    bindings: Some(start_bindings),
                    initiator_auth: None,
                    parent: &parent,
                    activity_observer: None,
                    task_activity_observer: None,
                    session: &current_session,
                    task_id: None,
                    http: &start_http,
                })
                .await
            })
        }),
    })
    .await
}

fn session(result: &AgentInvocationDispatchResult) -> HarnessSession {
    match result {
        AgentInvocationDispatchResult::Dispatched { session, .. }
        | AgentInvocationDispatchResult::Failed { session, .. }
        | AgentInvocationDispatchResult::NotAdmitted { session } => session.clone(),
    }
}

async fn fault_case(mode: ChaosMode, append: usize) {
    let counts = Arc::new(Counts::default());
    let base = Arc::new(MemoryStore::new());
    let chaos = Arc::new(
        ChaosStore::new(base, usize::MAX, mode)
            .with_stream_write_failure(PRIVATE_NAMESPACE, append),
    );
    let registry = WorkflowRegistry::new();
    registry.register_fn("native-parent", |_, _| Box::pin(async { Ok(json!(null)) }));
    let engine = Engine::new(chaos.clone(), registry, Default::default());
    let run = engine
        .start("native-parent", json!(null), StartOptions::default())
        .await
        .unwrap();
    let parent = run.run_id().to_string();
    with_bundled_compiled_artifacts(artifacts(counts.clone()), Some(&parent), async {
        let (context, bundle, config) = context(&parent).await;
        let bindings = ChildBindingLog::for_parent(&engine, &parent).unwrap();
        let http = FakeRemoteHttp::constant(
            200,
            json!({"ok":true,"status":"accepted","sessionId":"exact-child"}).to_string(),
        );
        let fresh = HarnessSession {
            continuation_token: format!("http:{parent}"),
            session_id: parent.clone(),
            ..Default::default()
        };
        if append == 4 {
            let opened = dispatch(&context, &bundle, &bindings, &config, fresh, &http, false).await;
            assert!(
                matches!(opened, AgentInvocationDispatchResult::Dispatched { .. }),
                "{:?}",
                match &opened {
                    AgentInvocationDispatchResult::Failed { result, .. } => Some(&result.output),
                    _ => None,
                }
            );
            let available = crate::tools::invoke_step::release_agent_invocation_owner(
                "native-owner",
                &session(&opened),
                false,
            );
            let failed = dispatch(
                &context, &bundle, &bindings, &config, available, &http, true,
            )
            .await;
            assert!(matches!(
                failed,
                AgentInvocationDispatchResult::Failed { .. }
            ));
            assert_eq!(http.requests().len(), 1);
            assert_eq!(counts.credentials.load(Ordering::SeqCst), 1);
            assert!(matches!(
                read_agent_handles(session(&failed).state.as_ref()).as_slice(),
                [AgentHandle::Claimed { .. }]
            ));
            chaos.disarm();
            let continued = dispatch(
                &context,
                &bundle,
                &bindings,
                &config,
                session(&failed),
                &http,
                true,
            )
            .await;
            assert!(matches!(
                continued,
                AgentInvocationDispatchResult::Dispatched { .. }
            ));
            assert_eq!(http.requests().len(), 2);
            assert_eq!(counts.credentials.load(Ordering::SeqCst), 2);
        } else {
            let first = dispatch(&context, &bundle, &bindings, &config, fresh, &http, false).await;
            assert!(matches!(
                first,
                AgentInvocationDispatchResult::Failed { .. }
            ));
            assert_eq!(http.requests().len(), 1);
            assert_eq!(counts.credentials.load(Ordering::SeqCst), 1);
            assert!(matches!(
                read_agent_handles(session(&first).state.as_ref()).as_slice(),
                [AgentHandle::Reserved { .. }]
            ));
            chaos.disarm();
            let retry = dispatch(
                &context,
                &bundle,
                &bindings,
                &config,
                session(&first),
                &http,
                false,
            )
            .await;
            match mode {
                ChaosMode::BeforeCommit => assert!(matches!(
                    retry,
                    AgentInvocationDispatchResult::Failed { .. }
                )),
                ChaosMode::AfterCommit => {
                    assert!(matches!(
                        retry,
                        AgentInvocationDispatchResult::Dispatched { .. }
                    ));
                    assert_eq!(
                        read_agent_handles(session(&retry).state.as_ref())[0].address(),
                        Some(&AgentAddress::Remote {
                            session_id: "exact-child".into(),
                            url: "https://remote.fixture".into(),
                            callback_base_url: "https://parent.fixture".into(),
                            credential_resolver: Some(CredentialResolverRef {
                                resolver_id: Some(dynamic_resolver_id(
                                    &bundle.subagent_registry().dynamic_resolvers[0].node_id
                                ))
                            }),
                        })
                    );
                }
            }
            assert_eq!(http.requests().len(), 1, "retry cannot POST another child");
            assert_eq!(
                counts.credentials.load(Ordering::SeqCst),
                1,
                "retry cannot borrow fresh credentials"
            );
        }
        assert_eq!(chaos.failures(), 1);
        assert_eq!(counts.memos.load(Ordering::SeqCst), 1);
    })
    .await;
}

#[tokio::test]
async fn started_append_before_commit_keeps_the_exact_start_ambiguous() {
    fault_case(ChaosMode::BeforeCommit, 3).await;
}
#[tokio::test]
async fn started_append_after_commit_reuses_the_exact_child_without_post_or_credentials() {
    fault_case(ChaosMode::AfterCommit, 3).await;
}
#[tokio::test]
async fn call_append_failures_retain_the_existing_child_before_any_http() {
    for mode in [ChaosMode::BeforeCommit, ChaosMode::AfterCommit] {
        fault_case(mode, 4).await;
    }
}

#[tokio::test]
async fn authorization_refusal_before_dispatch_leaves_the_original_prepare_resumable() {
    let counts = Arc::new(Counts::default());
    counts.refuse_auth_once.store(true, Ordering::SeqCst);
    let registry = WorkflowRegistry::new();
    registry.register_fn("native-parent", |_, _| Box::pin(async { Ok(json!(null)) }));
    let engine = Engine::new(Arc::new(MemoryStore::new()), registry, Default::default());
    let run = engine
        .start("native-parent", json!(null), StartOptions::default())
        .await
        .unwrap();
    let parent = run.run_id().to_string();
    with_bundled_compiled_artifacts(artifacts(counts.clone()), Some(&parent), async {
        let (context, bundle, config) = context(&parent).await;
        let bindings = ChildBindingLog::for_parent(&engine, &parent).unwrap();
        let http = FakeRemoteHttp::constant(
            200,
            json!({"ok":true,"status":"accepted","sessionId":"exact-child"}).to_string(),
        );
        let fresh = HarnessSession {
            continuation_token: format!("http:{parent}"),
            session_id: parent.clone(),
            ..Default::default()
        };
        let refused = dispatch(&context, &bundle, &bindings, &config, fresh, &http, false).await;
        assert!(matches!(
            refused,
            AgentInvocationDispatchResult::Failed { .. }
        ));
        assert!(http.requests().is_empty());
        let mint = mint_start_operation(
            "opening-call",
            "selected",
            &bundle.subagent_registry().dynamic_resolvers[0].node_id,
            &parent,
            "opening-turn",
        );
        assert_eq!(
            bindings.start_state(mint.operation_id()).await.unwrap(),
            StartState::Prepared
        );
        let resumed = dispatch(
            &context,
            &bundle,
            &bindings,
            &config,
            session(&refused),
            &http,
            false,
        )
        .await;
        assert!(matches!(
            resumed,
            AgentInvocationDispatchResult::Dispatched { .. }
        ));
        assert_eq!(http.requests().len(), 1);
        assert_eq!(counts.credentials.load(Ordering::SeqCst), 2);
        assert_eq!(counts.memos.load(Ordering::SeqCst), 1);
    })
    .await;
}

#[tokio::test]
async fn a_redirect_after_dispatch_keeps_the_original_start_reserved_and_ambiguous() {
    let counts = Arc::new(Counts::default());
    let registry = WorkflowRegistry::new();
    registry.register_fn("native-parent", |_, _| Box::pin(async { Ok(json!(null)) }));
    let engine = Engine::new(Arc::new(MemoryStore::new()), registry, Default::default());
    let run = engine
        .start("native-parent", json!(null), StartOptions::default())
        .await
        .unwrap();
    let parent = run.run_id().to_string();
    with_bundled_compiled_artifacts(artifacts(counts.clone()), Some(&parent), async {
        let (context, bundle, config) = context(&parent).await;
        let bindings = ChildBindingLog::for_parent(&engine, &parent).unwrap();
        let http = FakeRemoteHttp::constant(302, "redirect after remote may have accepted work");
        let fresh = HarnessSession {
            continuation_token: format!("http:{parent}"),
            session_id: parent.clone(),
            ..Default::default()
        };
        let failed = dispatch(&context, &bundle, &bindings, &config, fresh, &http, false).await;
        assert!(matches!(
            failed,
            AgentInvocationDispatchResult::Failed { .. }
        ));
        assert!(matches!(
            read_agent_handles(session(&failed).state.as_ref()).as_slice(),
            [AgentHandle::Reserved { .. }]
        ));
        let retry = dispatch(
            &context,
            &bundle,
            &bindings,
            &config,
            session(&failed),
            &http,
            false,
        )
        .await;
        assert!(matches!(
            retry,
            AgentInvocationDispatchResult::Failed { .. }
        ));
        assert_eq!(http.requests().len(), 1);
        assert_eq!(counts.credentials.load(Ordering::SeqCst), 1);
        assert_eq!(counts.memos.load(Ordering::SeqCst), 1);
    })
    .await;
}

#[path = "start_remote_dynamic_unconfirmed_tests.rs"]
mod unconfirmed_cases;
