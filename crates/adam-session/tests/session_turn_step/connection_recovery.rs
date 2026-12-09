//! Connection preparation failure checkpoints a recoverable turn, not a dead session.
use super::*;
use adam_definitions::connection::{
    ConnectionDefinition, DynamicConnectionResult, McpClientConnectionDefinition,
};
use adam_definitions::dynamic::DynamicDefinition;
use std::sync::atomic::AtomicBool;

#[derive(Default)]
struct ResolverState {
    fail: AtomicBool,
    fail_on_call: AtomicUsize,
    calls: AtomicUsize,
    cancel: Mutex<Option<adam_definitions::CancelToken>>,
    models: AtomicUsize,
}

async fn connection_bundle(state: Arc<ResolverState>) -> CompiledBundle {
    let base = bundle().await;
    let root = &base.node;
    let mut agent = root.agent.clone();
    agent.dynamic_connection_resolvers.push(
        adam_runtime::types::ResolvedDynamicConnectionResolver {
            slug: "accounts".into(),
            source: ModuleSourceRef::new("connections/accounts.rs", "connections/accounts.rs"),
            extension_namespace: None,
            definition: Arc::new(DynamicDefinition::new(Arc::new(move |_| {
                let state = state.clone();
                Box::pin(async move {
                    let call = state.calls.fetch_add(1, Ordering::SeqCst) + 1;
                    if let Some(abort) = state.cancel.lock().clone() {
                        abort.cancel();
                    }
                    if state.fail.load(Ordering::SeqCst)
                        || state.fail_on_call.load(Ordering::SeqCst) == call
                    {
                        return Err("private connection lookup failure".into());
                    }
                    Ok(DynamicConnectionResult::Map(
                        std::collections::BTreeMap::from([(
                            "production".into(),
                            ConnectionDefinition::Mcp(McpClientConnectionDefinition {
                                url: "https://no-network.invalid/mcp".into(),
                                description: "Caller-owned production account".into(),
                                protocol_version_discovery: None,
                                forward_principal: None,
                                auth: None,
                                instance_key: None,
                                approval: None,
                                headers: None,
                                tool_call: None,
                                tools: None,
                            }),
                        )]),
                    ))
                })
            }))),
        },
    );
    let node = Arc::new(adam_runtime::graph::ResolvedRuntimeAgentNode {
        approval: root.approval.clone(),
        session_usage_limit: root.session_usage_limit.clone(),
        agent,
        channels: root.channels.clone(),
        hook_registry: root.hook_registry.clone(),
        node_id: root.node_id.clone(),
        sandbox_registry: parking_lot::RwLock::new(root.sandbox_registry.read().clone()),
        source_id: root.source_id.clone(),
        subagent_registry: root.subagent_registry.clone(),
        tool_registry: root.tool_registry.clone(),
        turn_agent: parking_lot::RwLock::new(root.turn_agent.read().clone()),
    });
    let mut graph = base.graph.clone();
    graph.root = node.clone();
    Arc::new(
        adam_runtime::compiled_agent_cache::CompiledRuntimeAgentBundle {
            adapter_registry: base.adapter_registry.clone(),
            compiled_artifacts_source: base.compiled_artifacts_source.clone(),
            graph,
            module_map: base.module_map.clone(),
            node_id: base.node_id.clone(),
            node,
        },
    )
}

fn native_model(
    state: Arc<ResolverState>,
    abort: Option<adam_definitions::CancelToken>,
) -> HarnessStepRunner {
    script_call(move |call| {
        let state = state.clone();
        let abort = abort.clone();
        async move {
            let model_state = state.clone();
            let model: adam_model::SharedModel =
                Arc::new(adam_model::mock::MockModel::respond(move |_| {
                    model_state.models.fetch_add(1, Ordering::SeqCst);
                    "Connection recovered."
                }));
            let mut config = adam_harness::types::ToolLoopHarnessConfig::new(
                RunMode::Conversation,
                Default::default(),
                adam_harness::types::ToolLoopHarnessConfig::resolve_model_fn(move |_, _| {
                    let model = model.clone();
                    async move { Ok(model) }
                }),
            );
            config.handle_event = Some(call.handle_event);
            config.history_view = Some(call.history_view);
            config.abort = abort.clone();
            let bundle = live(|ctx| ctx.get(&BUNDLE_KEY).cloned().unwrap());
            let registry = adam_session::connection_provider::connection_registry_for_session(
                &bundle,
                &call.session.session_id,
            );
            let lifecycles=adam_runtime::lifecycles::SessionLifecycles::new(adam_runtime::lifecycles::SessionLifecyclesInput {
                turn_agent:bundle.node.turn_agent(), catalog:Arc::new(adam_model::catalog::GatewayModelCatalog::new(None)),
                runtime_revision:adam_runtime::loaders::resolve_runtime_compiled_artifacts_versioned_cache_key(
                    &adam_runtime::runtime_session::get_active_runtime_session(),&bundle.compiled_artifacts_source),
                bundle, abort, connection_registry:Some(Arc::new(adam_session::connection_provider::RuntimeConnectionRegistry(registry))),
                prepared_tool_lowering:None, memory_instrumentation:None,
            });
            lifecycles.install(&mut config);
            let mut session = call.session;
            session.agent.model_reference = Some(adam_context::keys::RuntimeModelReference {
                model: support::bundle::model_reference("connection/mock"),
                reasoning: None,
            });
            session.compaction.threshold = 100_000;
            adam_harness::tool_loop::ToolLoopHarness::new(config)
                .run_step(session, call.input)
                .await
                .map_err(|error| Box::new(error) as BoxError)
        }
    })
}

async fn initial(bundle: CompiledBundle, state: Arc<ResolverState>) -> Step {
    static IDS: AtomicUsize = AtomicUsize::new(0);
    let id = format!("connection-recovery-{}", IDS.fetch_add(1, Ordering::SeqCst));
    let mut session = stub_session();
    session.session_id = id.clone();
    session.history = vec![adam_protocol::ModelMessage::user_with_kind(
        adam_protocol::UserMessageKind::User,
        adam_protocol::UserMessageContent::Text("Original history".into()),
        Some(json!({"public":"kept"}).as_object().unwrap().clone()),
    )]
    .into();
    let mut context = serialized_context(RunMode::Conversation).await;
    context.insert(SESSION_ID_KEY.name().into(), json!(id));
    let mut step = Step::new(context, durable_state(&session), native_model(state, None));
    step.bundle_override = Some(bundle);
    step.input = Some(deliver(json!({"payloads":[{"message":"first request"}]})));
    step
}

fn reopened(
    result: DurableStepResult,
    bundle: CompiledBundle,
    state: Arc<ResolverState>,
    message: Option<&str>,
) -> Step {
    // Real native checkpoint data is cold-deserialized rather than sharing a HarnessSession.
    let result: DurableStepResult =
        serde_json::from_slice(&serde_json::to_vec(&result).unwrap()).unwrap();
    let mut step = Step::new(
        result.fields.serialized_context,
        result.fields.session_state,
        native_model(state, None),
    );
    step.bundle_override = Some(bundle);
    step.input = message.map(|message| deliver(json!({"payloads":[{"message":message}]})));
    step
}

fn assert_recoverable(events: &[JsonValue], result: &DurableStepResult) {
    for event in ["step.failed", "turn.failed", "session.waiting"] {
        assert_eq!(
            events.iter().filter(|value| value["type"] == event).count(),
            1,
            "{events:?}"
        );
    }
    assert!(!events.iter().any(|value| value["type"] == "session.failed"));
    assert!(
        !serde_json::to_string(events)
            .unwrap()
            .contains("private connection lookup failure")
    );
    assert!(result.is_park());
    assert_eq!(result.settled().unwrap().is_error, Some(true));
}

fn count_input(result: &DurableStepResult, text: &str) -> usize {
    history_json(&result.fields.session_state)
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| {
            message["role"] == "user" && message["content"].to_string().contains(text)
        })
        .count()
}

#[tokio::test]
async fn dynamic_connection_failure_keeps_a_cold_session_available_until_a_new_message_recovers() {
    let state = Arc::new(ResolverState::default());
    state.fail.store(true, Ordering::SeqCst);
    let bundle = connection_bundle(state.clone()).await;
    let (failed, events) =
        turn_step_with_events(initial(bundle.clone(), state.clone()).await).await;
    let failed = failed.unwrap();
    assert_recoverable(&events, &failed);
    assert_eq!(state.calls.load(Ordering::SeqCst), 1);
    assert_eq!(state.models.load(Ordering::SeqCst), 0);
    assert_eq!(count_input(&failed, "first request"), 1);
    assert_eq!(
        history_json(&failed.fields.session_state)[0]["metadata"],
        json!({"public":"kept"})
    );

    state.fail.store(false, Ordering::SeqCst);
    let recovered = turn_step(reopened(
        failed,
        bundle.clone(),
        state.clone(),
        Some("fresh recovery"),
    ))
    .await
    .unwrap();
    assert_eq!(state.models.load(Ordering::SeqCst), 1);
    assert_eq!(count_input(&recovered, "first request"), 1);
    assert_eq!(count_input(&recovered, "fresh recovery"), 1);
    let session_id = recovered
        .fields
        .session_state
        .snapshot
        .session
        .session_id
        .clone();
    let registry =
        adam_session::connection_provider::connection_registry_for_session(&bundle, &session_id);
    let before = registry.get_connection_names();
    assert_eq!(before, vec!["production"]);

    // A later ordinary per-model evaluation can fail after exact restoration succeeded.
    state
        .fail_on_call
        .store(state.calls.load(Ordering::SeqCst) + 2, Ordering::SeqCst);
    let before_calls = state.calls.load(Ordering::SeqCst);
    let (turn_failed, events) = turn_step_with_events(reopened(
        recovered,
        bundle.clone(),
        state.clone(),
        Some("later turn lookup failure"),
    ))
    .await;
    let turn_failed = turn_failed.unwrap();
    assert_recoverable(&events, &turn_failed);
    assert_eq!(
        state.calls.load(Ordering::SeqCst),
        before_calls + 2,
        "one restore and one ordinary evaluation, no automatic retry"
    );
    assert_eq!(state.models.load(Ordering::SeqCst), 1);
    assert_eq!(registry.get_connection_names(), before);
    assert_eq!(count_input(&turn_failed, "later turn lookup failure"), 1);
    state.fail_on_call.store(0, Ordering::SeqCst);
    let recovered = turn_step(reopened(
        turn_failed,
        bundle.clone(),
        state.clone(),
        Some("recover later turn"),
    ))
    .await
    .unwrap();
    assert_eq!(state.models.load(Ordering::SeqCst), 2);
    assert_eq!(count_input(&recovered, "later turn lookup failure"), 1);

    state.fail.store(true, Ordering::SeqCst);
    let before_calls = state.calls.load(Ordering::SeqCst);
    let (failed, events) = turn_step_with_events(reopened(
        recovered,
        bundle.clone(),
        state.clone(),
        Some("failed after cold restore"),
    ))
    .await;
    let failed = failed.unwrap();
    assert_recoverable(&events, &failed);
    assert_eq!(
        state.calls.load(Ordering::SeqCst),
        before_calls + 1,
        "no automatic resolver retry"
    );
    assert_eq!(
        state.models.load(Ordering::SeqCst),
        2,
        "no model call after restoration failure"
    );
    assert_eq!(
        registry.get_connection_names(),
        before,
        "failed restore must not expose fallback or clear descriptors"
    );
    assert_eq!(count_input(&failed, "failed after cold restore"), 1);

    state.fail.store(false, Ordering::SeqCst);
    let recovered = turn_step(reopened(
        failed,
        bundle.clone(),
        state.clone(),
        Some("second fresh recovery"),
    ))
    .await
    .unwrap();
    assert_eq!(state.models.load(Ordering::SeqCst), 3);
    assert_eq!(count_input(&recovered, "failed after cold restore"), 1);
    assert_eq!(count_input(&recovered, "second fresh recovery"), 1);
    assert_eq!(registry.get_connection_names(), before);
    adam_session::connection_provider::forget_connection_registry(&session_id);
}

#[tokio::test]
async fn cancellation_wins_over_dynamic_connection_resolution_failure() {
    let state = Arc::new(ResolverState::default());
    state.fail.store(true, Ordering::SeqCst);
    let abort = adam_definitions::CancelToken::new();
    *state.cancel.lock() = Some(abort.clone());
    let bundle = connection_bundle(state.clone()).await;
    let mut step = initial(bundle, state.clone()).await;
    step.abort = Some(abort.clone());
    step.harness_step = native_model(state.clone(), Some(abort));
    let (result, events) = turn_step_with_events(step).await;
    let result = result.unwrap();
    assert!(matches!(result.action, DurableStepAction::Cancelled));
    assert_eq!(state.models.load(Ordering::SeqCst), 0);
    assert!(
        !events
            .iter()
            .any(|value| value["type"] == "turn.failed" || value["type"] == "session.failed")
    );
}

#[tokio::test]
async fn connection_failure_uses_existing_task_park_and_parent_notification_projection() {
    let emit: adam_harness::types::HarnessEmitFn = Arc::new(|_, _| Box::pin(async { Ok(()) }));
    let error = adam_harness::HarnessError::dynamic_connection_resolution(
        "private scheduled dependency failure".into(),
    );
    let step = adam_harness::tool_loop::recover_dynamic_connection_resolution(
        error,
        Some(&emit),
        &Default::default(),
        stub_session(),
        None,
        None,
    )
    .await
    .unwrap();
    let projected = adam_session::session::turn_step_result::resolve_session_step_result(
        &step,
        Default::default(),
        RunMode::Task,
        &Default::default(),
    )
    .unwrap();
    assert!(projected.is_park());
    let settled = projected.settled().unwrap();
    assert_eq!(settled.is_error, Some(true));
    assert_eq!(settled.notify_caller, Some(true));
    assert!(
        !settled
            .output
            .to_string()
            .contains("private scheduled dependency failure")
    );
}
