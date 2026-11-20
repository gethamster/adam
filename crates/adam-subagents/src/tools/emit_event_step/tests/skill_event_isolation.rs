//! #3670 on the current function-form model preparation path, without event-phase flags.
use super::*;
use adam_context::keys::{
    AUTH_KEY, DYNAMIC_SKILL_MANIFEST_KEY, DurableDynamicSkillMetadata, HISTORY_STATE_KEY,
    HistoryState, SANDBOX_KEY, SESSION_ID_KEY, STATIC_MODEL_REFERENCE_KEY,
};
use adam_context::lifecycles::PENDING_SKILL_ANNOUNCEMENT_KEY;
use adam_context::{SandboxAccess, deserialize_context, scoped, share};
use adam_definitions::dynamic::DynamicDefinition;
use adam_definitions::sandbox::{
    SandboxBackendSessionState, SandboxCommandResult, SandboxDeleteOptions, SandboxNetworkPolicy,
    SandboxProcess, SandboxReadTextFileOptions, SandboxRemovePathOptions, SandboxRunOptions,
    SandboxSession, SandboxSpawnOptions,
};
use adam_definitions::skill::{DynamicSkillResult, SkillDefinition, SkillHandle};
use adam_harness::tool_loop::ToolLoopHarness;
use adam_harness::types::{HarnessSession, HarnessToolMap, SessionAgent, ToolLoopHarnessConfig};
use adam_model::catalog::{RuntimeModelCatalog, RuntimeModelMetadata};
use adam_model::mock::MockModel;
use adam_model::{ModelResult, SharedModel};
use adam_protocol::{RunMode, StepInput, UserContent};
use adam_runtime::lifecycles::{SessionLifecycles, SessionLifecyclesInput};
use adam_runtime::types::ResolvedDynamicSkillResolver;
use bytes::Bytes;
use futures::stream::BoxStream;
use indexmap::IndexMap;
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Default)]
struct SkillFiles(Mutex<BTreeMap<String, String>>);

impl SandboxSession for SkillFiles {
    fn id(&self) -> &str {
        "skill-event-isolation"
    }
    fn resolve_path(&self, path: &str) -> String {
        path.into()
    }
    fn run(
        &self,
        options: SandboxRunOptions,
    ) -> BoxFuture<'_, Result<SandboxCommandResult, BoxError>> {
        assert_eq!(options.shell_command(), Some("printf '%s\\n' \"$HOME\""));
        Box::pin(async {
            Ok(SandboxCommandResult {
                exit_code: 0,
                stdout: "/home/agent\n".into(),
                stderr: String::new(),
            })
        })
    }
    fn spawn(
        &self,
        _: SandboxSpawnOptions,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
        Box::pin(async { Err("process execution is outside this fixture".into()) })
    }
    fn read_file(
        &self,
        _: &str,
    ) -> BoxFuture<'_, Result<Option<BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>> {
        Box::pin(async { Err("streamed reads are outside this fixture".into()) })
    }
    fn read_binary_file(&self, path: &str) -> BoxFuture<'_, Result<Option<Bytes>, BoxError>> {
        let content = self.0.lock().unwrap().get(path).cloned();
        Box::pin(async move { Ok(content.map(Bytes::from)) })
    }
    fn read_text_file(
        &self,
        options: SandboxReadTextFileOptions,
    ) -> BoxFuture<'_, Result<Option<String>, BoxError>> {
        let content = self.0.lock().unwrap().get(&options.path).cloned();
        Box::pin(async move { Ok(content) })
    }
    fn write_file(
        &self,
        _: &str,
        _: BoxStream<'static, Result<Bytes, BoxError>>,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Err("streamed writes are outside this fixture".into()) })
    }
    fn write_binary_file(&self, _: &str, _: Bytes) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Err("binary writes are outside this fixture".into()) })
    }
    fn write_text_file(&self, path: &str, text: String) -> BoxFuture<'_, Result<(), BoxError>> {
        self.0.lock().unwrap().insert(path.into(), text);
        Box::pin(async { Ok(()) })
    }
    fn remove_path(&self, _: SandboxRemovePathOptions) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Err("skill removal is outside this fixture".into()) })
    }
    fn set_network_policy(&self, _: SandboxNetworkPolicy) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Err("network operations are outside this fixture".into()) })
    }
}

struct SkillAccess {
    files: Arc<SkillFiles>,
    lookups: Arc<AtomicUsize>,
}
impl SandboxAccess for SkillAccess {
    fn capture_state(&self) -> BoxFuture<'_, Result<SandboxBackendSessionState, BoxError>> {
        Box::pin(async { Err("no provider state in this fixture".into()) })
    }
    fn get(&self) -> BoxFuture<'_, Result<Option<Arc<dyn SandboxSession>>, BoxError>> {
        self.lookups.fetch_add(1, Ordering::SeqCst);
        let files = self.files.clone() as Arc<dyn SandboxSession>;
        Box::pin(async move { Ok(Some(files)) })
    }
    fn delete(&self, _: SandboxDeleteOptions) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Err("delete is outside this fixture".into()) })
    }
    fn stop(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Err("stop is outside this fixture".into()) })
    }
    fn skill_handle(&self, _: &str) -> Box<dyn SkillHandle> {
        unreachable!("the actual skill-content loader uses get/read_text_file")
    }
}

struct UnusedCatalog;
impl RuntimeModelCatalog for UnusedCatalog {
    fn get_by_gateway_id(
        &self,
        _: &str,
    ) -> BoxFuture<'_, ModelResult<Option<RuntimeModelMetadata>>> {
        panic!("the fixture's existing static model needs no catalog lookup")
    }
    fn get_by_provider_model_id(
        &self,
        _: &str,
        _: &str,
    ) -> BoxFuture<'_, ModelResult<Option<RuntimeModelMetadata>>> {
        panic!("the fixture's existing static model needs no catalog lookup")
    }
}

async fn skill_bundle(calls: Arc<AtomicUsize>, description: Arc<Mutex<String>>) -> CompiledBundle {
    let base = bundle_with_hook_registry(create_runtime_hook_registry(&[])).await;
    let root = &base.node;
    let mut agent = root.agent.clone();
    agent.dynamic_skill_resolvers = vec![ResolvedDynamicSkillResolver {
        slug: "policy".into(),
        extension_namespace: None,
        source: ModuleSourceRef::new("skill-policy", "skills/policy.rs"),
        definition: Arc::new(DynamicDefinition::new(Arc::new(move |_| {
            calls.fetch_add(1, Ordering::SeqCst);
            let value = description.lock().unwrap().clone();
            Box::pin(async move {
                Ok(DynamicSkillResult::Single(SkillDefinition {
                    description: value.clone(),
                    markdown: format!("Policy body: {value}"),
                    license: None,
                    metadata: None,
                    files: None,
                }))
            })
        }))),
    }];
    let node = ResolvedRuntimeAgentNode {
        approval: None,
        session_usage_limit: None,
        agent,
        channels: root.channels.clone(),
        hook_registry: root.hook_registry.clone(),
        node_id: root.node_id.clone(),
        sandbox_registry: parking_lot::RwLock::new(root.sandbox_registry.read().clone()),
        source_id: root.source_id.clone(),
        subagent_registry: root.subagent_registry.clone(),
        tool_registry: root.tool_registry.clone(),
        turn_agent: parking_lot::RwLock::new(root.turn_agent.read().clone()),
    };
    Arc::new(CompiledRuntimeAgentBundle {
        adapter_registry: base.adapter_registry.clone(),
        compiled_artifacts_source: base.compiled_artifacts_source.clone(),
        graph: base.graph.clone(),
        module_map: base.module_map.clone(),
        node_id: base.node_id.clone(),
        node: Arc::new(node),
    })
}

fn bind_native_event_context(container: &mut ContextContainer, bundle: &CompiledBundle) {
    // Live code/channel handles are native fixture inputs. Only durable session values are
    // serialized below; no model or public JSON decides which callbacks run.
    container.set_virtual_context(&BUNDLE_KEY, bundle.clone());
    container.set_virtual_context(&CHANNEL_KEY, ChannelAdapter::bare("test"));
    container.set_virtual_context(&SESSION_KEY, session());
}

async fn reopen(mut snapshot: JsonObject, bundle: &CompiledBundle) -> ContextContainer {
    // The fixture supplies its exact native bundle/adapter again, just as it does initially.
    // Their codecs cannot reconstruct this test-only in-memory authored resolver.
    snapshot.remove(BUNDLE_KEY.name());
    snapshot.remove(CHANNEL_KEY.name());
    let bytes = serde_json::to_vec(&snapshot).unwrap();
    let mut container = deserialize_context(serde_json::from_slice(&bytes).unwrap())
        .await
        .unwrap();
    bind_native_event_context(&mut container, bundle);
    container
}

#[tokio::test]
async fn notifications_preserve_durable_skill_values_without_a_sandbox_or_resolver_evaluation() {
    let calls = Arc::new(AtomicUsize::new(0));
    let bundle = skill_bundle(calls.clone(), Arc::new(Mutex::new("unused".into()))).await;
    let manifest = IndexMap::from_iter([(
        "policy".into(),
        vec![DurableDynamicSkillMetadata {
            name: "policy".into(),
            description: "Retained policy".into(),
        }],
    )]);
    let history = HistoryState {
        available_skills: Some("Available skills\n- policy: Retained policy".into()),
        ..Default::default()
    };
    let mut container = ContextContainer::new();
    container.set(&DYNAMIC_SKILL_MANIFEST_KEY, manifest.clone());
    container.set(&HISTORY_STATE_KEY, history.clone());
    bind_native_event_context(&mut container, &bundle);
    let store = Arc::new(MemoryStore::new());
    let writable = RunWritable::new(store.clone(), "skill-parent".into(), None);
    let mut snapshot = serialize_context(&container).unwrap();
    for event in [called_event(), completed_event()] {
        let container = reopen(snapshot, &bundle).await;
        assert!(container.get(&SANDBOX_KEY).is_none());
        snapshot = emit_subagent_event(container, "parent", writable.clone(), event.clone())
            .await
            .unwrap();
        let restored = reopen(snapshot.clone(), &bundle).await;
        assert_eq!(restored.get(&DYNAMIC_SKILL_MANIFEST_KEY), Some(&manifest));
        assert_eq!(restored.get(&HISTORY_STATE_KEY), Some(&history));
        assert!(restored.get(&PENDING_SKILL_ANNOUNCEMENT_KEY).is_none());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
    let chunks = store
        .stream_chunks("skill-parent", writable.name(), 0, 10)
        .await
        .unwrap();
    assert_eq!(chunks.chunks.len(), 2);
    let events: Vec<adam_protocol::StreamEvent> = chunks
        .chunks
        .iter()
        .map(|chunk| serde_json::from_slice(chunk).unwrap())
        .collect();
    assert_eq!(events[0].body, called_event());
    assert_eq!(events[1].body, completed_event());
}

fn model_reference() -> adam_context::keys::RuntimeModelReference {
    adam_context::keys::RuntimeModelReference {
        model: adam_compiler::manifest::CompiledRuntimeModelReference {
            id: "test/model".into(),
            routing: adam_definitions::agent::StaticModel::Id("test/model".into()).routing(),
            context_window_tokens: Some(128_000),
            max_output_tokens: None,
            provider_options: None,
            prompt_cache_ttl: None,
            source: None,
        },
        reasoning: None,
    }
}

fn model_harness(
    lifecycles: &Arc<SessionLifecycles>,
    model: &MockModel,
    ctx: &adam_context::SharedContext,
) -> ToolLoopHarness {
    let shared_model = Arc::new(model.clone()) as SharedModel;
    let mut config = ToolLoopHarnessConfig::new(
        RunMode::Conversation,
        HarnessToolMap::new(),
        Arc::new(move |_, _| {
            let model = shared_model.clone();
            Box::pin(async move { Ok(model) })
        }),
    );
    lifecycles.install(&mut config);
    let observer = lifecycles.clone();
    let event_context = ctx.clone();
    config.handle_event = Some(Arc::new(move |event, messages| {
        let observer = observer.clone();
        let ctx = event_context.clone();
        Box::pin(async move {
            observer
                .observe(&ctx, &event, messages.as_deref())
                .await
                .map_err(adam_harness::HarnessError::from_box)?;
            Ok(())
        })
    }));
    ToolLoopHarness::new(config)
}

#[tokio::test]
async fn actual_model_preparation_refreshes_and_loads_skills_after_notification_context_reopen() {
    let calls = Arc::new(AtomicUsize::new(0));
    let description = Arc::new(Mutex::new("Initial policy".into()));
    let bundle = skill_bundle(calls.clone(), description.clone()).await;
    let lifecycles = Arc::new(SessionLifecycles::new(SessionLifecyclesInput {
        bundle: bundle.clone(),
        turn_agent: bundle.turn_agent(),
        catalog: Arc::new(UnusedCatalog),
        runtime_revision: "skill-notification-test".into(),
        abort: None,
        connection_registry: None,
        prepared_tool_lowering: None,
        memory_instrumentation: None,
    }));
    let model = MockModel::text("The report is ready.");
    let files = Arc::new(SkillFiles::default());
    let lookups = Arc::new(AtomicUsize::new(0));
    let access = Arc::new(SkillAccess {
        files,
        lookups: lookups.clone(),
    });
    let mut container = ContextContainer::new();
    container.set(&AUTH_KEY, None);
    container.set(&SESSION_ID_KEY, "parent".into());
    container.set(&STATIC_MODEL_REFERENCE_KEY, Some(model_reference()));
    bind_native_event_context(&mut container, &bundle);
    container.set_virtual_context(&SANDBOX_KEY, access.clone() as Arc<dyn SandboxAccess>);
    let ctx = share(container);
    let harness = model_harness(&lifecycles, &model, &ctx);
    let initial = HarnessSession {
        session_id: "parent".into(),
        continuation_token: "http:skill-parent".into(),
        agent: SessionAgent {
            model_reference: Some(model_reference()),
            ..Default::default()
        },
        compaction: adam_harness::types::CompactionConfig {
            threshold: 100_000,
            recent_window_size: 10,
            ..Default::default()
        },
        ..Default::default()
    };
    let first = scoped(
        ctx.clone(),
        harness.run_step(
            initial,
            Some(StepInput {
                message: Some(UserContent::Text("Draft the report.".into())),
                ..Default::default()
            }),
        ),
    )
    .await
    .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(model.calls().len(), 1);
    assert!(
        model.calls()[0]
            .messages
            .iter()
            .any(|message| message.text.contains("policy: Initial policy"))
    );
    let body =
        adam_runtime::skills::load_skill_from_sandbox(&*access, "policy", &["policy".into()])
            .await
            .unwrap();
    assert_eq!(body, "\nPolicy body: Initial policy\n");
    let manifest = ctx.lock().get(&DYNAMIC_SKILL_MANIFEST_KEY).unwrap().clone();
    let history = ctx.lock().get(&HISTORY_STATE_KEY).unwrap().clone();
    assert!(
        history
            .available_skills
            .as_ref()
            .unwrap()
            .contains("policy: Initial policy")
    );
    let mut snapshot = serialize_context(&ctx.lock()).unwrap();
    let notification_lookups = lookups.load(Ordering::SeqCst);
    *description.lock().unwrap() = "Updated policy".into();
    for event in [called_event(), completed_event()] {
        let restored = reopen(snapshot, &bundle).await;
        assert!(restored.get(&SANDBOX_KEY).is_none());
        snapshot = emit_subagent_event(restored, "parent", writable(), event)
            .await
            .unwrap();
        let restored = reopen(snapshot.clone(), &bundle).await;
        assert_eq!(restored.get(&DYNAMIC_SKILL_MANIFEST_KEY), Some(&manifest));
        assert_eq!(restored.get(&HISTORY_STATE_KEY), Some(&history));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(lookups.load(Ordering::SeqCst), notification_lookups);
        assert_eq!(model.calls().len(), 1);
    }
    let mut restored = reopen(snapshot, &bundle).await;
    restored.set_virtual_context(&SANDBOX_KEY, access.clone() as Arc<dyn SandboxAccess>);
    let ctx = share(restored);
    let harness = model_harness(&lifecycles, &model, &ctx);
    let saved_history = serde_json::to_value(&first.session.history).unwrap();
    let session = serde_json::from_value(serde_json::to_value(first.session).unwrap()).unwrap();
    let second = scoped(
        ctx.clone(),
        harness.run_step(
            session,
            Some(StepInput {
                message: Some(UserContent::Text("Review the delegated report.".into())),
                ..Default::default()
            }),
        ),
    )
    .await
    .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(model.calls().len(), 2);
    assert!(
        model.calls()[1]
            .messages
            .iter()
            .any(|message| message.text.contains("policy: Updated policy"))
    );
    assert!(lookups.load(Ordering::SeqCst) > notification_lookups);
    let body =
        adam_runtime::skills::load_skill_from_sandbox(&*access, "policy", &["policy".into()])
            .await
            .unwrap();
    assert_eq!(body, "\nPolicy body: Updated policy\n");
    assert_eq!(
        serde_json::to_value(&second.session.history[..saved_history.as_array().unwrap().len()])
            .unwrap(),
        saved_history
    );
    assert_eq!(
        ctx.lock().get(&DYNAMIC_SKILL_MANIFEST_KEY).unwrap()["policy"][0].description,
        "Updated policy"
    );
}
