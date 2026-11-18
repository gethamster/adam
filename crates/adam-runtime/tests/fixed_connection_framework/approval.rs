//! The actual harness must preserve the fixed executor's approval instance across a cold park.
use super::*;
use adam_context::ContextReaderExt;
use adam_harness::tool_loop::ToolLoopHarness;
use adam_harness::types::{HarnessSession, SessionAgent, ToolLoopHarnessConfig};
use adam_model::{FinishReason, LanguageModel, ModelRequest, ModelStream, ModelStreamPart};
use adam_protocol::{InputResponse, RunMode, StepInput, UserContent};
use adam_runtime::lifecycles::dynamic_connection_lifecycle::bind_dynamic_connections;
use adam_runtime::lifecycles::dynamic_tool_lifecycle::{
    EvaluateDynamicToolsInput, RestoreDynamicToolsInput, evaluate_dynamic_tools,
    restore_dynamic_tools,
};

#[derive(Default)]
struct Model {
    requests: Mutex<Vec<ModelRequest>>,
    catalog_only: bool,
}
impl LanguageModel for Model {
    fn provider(&self) -> &str {
        "eve-mock"
    }
    fn model_id(&self) -> &str {
        "fixed-approval-test"
    }
    fn is_mock(&self) -> bool {
        true
    }
    fn stream(&self, request: ModelRequest) -> BoxFuture<'_, adam_model::ModelResult<ModelStream>> {
        let call = {
            let mut requests = self.requests.lock();
            requests.push(request);
            requests.len()
        };
        let call_tools = call == 1 && !self.catalog_only;
        Box::pin(async move {
            let input = json!({"connection":"notes","tool":"save","input":{"note":"hello"}});
            let mut parts = if call_tools {
                vec![ModelStreamPart::ToolCall {
                    tool_call_id: "parent".into(),
                    tool_name: "connection_execute".into(),
                    raw_input: input.to_string(),
                    input,
                    provider_executed: false,
                    invalid: None,
                    provider_metadata: None,
                }]
            } else {
                vec![
                    ModelStreamPart::TextStart {
                        id: "answer".into(),
                        provider_metadata: None,
                    },
                    ModelStreamPart::TextDelta {
                        id: "answer".into(),
                        delta: "Finished.".into(),
                    },
                    ModelStreamPart::TextEnd {
                        id: "answer".into(),
                        provider_metadata: None,
                    },
                ]
            };
            parts.push(ModelStreamPart::Finish {
                finish_reason: if call_tools {
                    FinishReason::ToolCalls
                } else {
                    FinishReason::Stop
                },
                usage: Default::default(),
                provider_metadata: None,
            });
            Ok(Box::pin(futures::stream::iter(parts.into_iter().map(Ok))) as ModelStream)
        })
    }
}

fn harness_with_agent_approval(
    agent: &ResolvedAgent,
    model: &Arc<Model>,
    events: &Arc<Mutex<Vec<StreamEventBody>>>,
    approval: Option<adam_definitions::approval::ApprovalPolicy>,
) -> ToolLoopHarness {
    let model: adam_model::SharedModel = model.clone();
    let mut config = ToolLoopHarnessConfig::new(
        RunMode::Conversation,
        Default::default(),
        Arc::new(move |_, _| {
            let model = model.clone();
            Box::pin(async move { Ok(model) })
        }),
    );
    config.agent_approval = approval;
    let resolvers = agent.dynamic_tool_resolvers.clone();
    config.prepare_approval_turn = Some(Arc::new(move |ctx, _| {
        let resolvers = resolvers.clone();
        Box::pin(async move {
            restore_dynamic_tools(RestoreDynamicToolsInput {
                ctx: &ctx,
                resolvers: &resolvers,
            })
            .await
            .map_err(adam_harness::error::HarnessError::from_box)
        })
    }));
    let resolvers = agent.dynamic_tool_resolvers.clone();
    config.resolve_step_dynamic_tools = Some(Arc::new(move |input| {
        let resolvers = resolvers.clone();
        Box::pin(async move {
            restore_dynamic_tools(RestoreDynamicToolsInput {
                ctx: &input.ctx,
                resolvers: &resolvers,
            })
            .await
            .map_err(adam_harness::error::HarnessError::from_box)
        })
    }));
    let resolvers = agent.dynamic_tool_resolvers.clone();
    config.prepare_dynamic_definitions = Some(Arc::new(move |input| {
        let resolvers = resolvers.clone();
        Box::pin(async move {
            bind_dynamic_connections(Vec::new(), None)
                .evaluate(&input.ctx, &input.messages, None)
                .await
                .map_err(adam_harness::error::HarnessError::from_box)?;
            evaluate_dynamic_tools(EvaluateDynamicToolsInput {
                ctx: &input.ctx,
                resolvers: &resolvers,
                step: &input.step,
                messages: &input.messages,
                channel_kind: None,
            })
            .await
            .map_err(adam_harness::error::HarnessError::from_box)
        })
    }));
    let events = events.clone();
    config.handle_event = Some(Arc::new(move |event, _| {
        events.lock().push(event);
        Box::pin(async { Ok(()) })
    }));
    config.deployment_host = None;
    ToolLoopHarness::new(config)
}

/// Observe the compiled tools on an actual provider request, after ordinary preparation.
pub(super) async fn catalog_tools(ctx: &SharedContext, agent: &ResolvedAgent) -> Vec<ToolSpec> {
    let model = Arc::new(Model {
        catalog_only: true,
        ..Default::default()
    });
    let (model_reference, session_id) = {
        let context = ctx.lock();
        (
            context.get(&STATIC_MODEL_REFERENCE_KEY).cloned().flatten(),
            context.get(&SESSION_ID_KEY).unwrap().clone(),
        )
    };
    let session = HarnessSession {
        agent: SessionAgent {
            model_reference,
            system: "Catalog test".into(),
            ..Default::default()
        },
        compaction: adam_harness::types::CompactionConfig {
            threshold: 100_000,
            recent_window_size: 10,
            ..Default::default()
        },
        session_id,
        continuation_token: "test:fixed-catalog".into(),
        ..Default::default()
    };
    adam_context::scoped(
        ctx.clone(),
        harness_with_agent_approval(agent, &model, &Arc::default(), None).run_step(
            session,
            Some(StepInput {
                message: Some(UserContent::Text("List the available tools.".into())),
                ..Default::default()
            }),
        ),
    )
    .await
    .unwrap();
    let requests = model.requests.lock();
    assert_eq!(
        requests.len(),
        1,
        "catalog preparation must reach the model"
    );
    requests[0].tools.clone()
}

#[tokio::test]
async fn cold_approval_rebind_executes_only_the_original_connection_instance() {
    let agent = compile_real_framework().await;
    for case in 0..5 {
        let root_only = case >= 3;
        let changed = case == 1 || case == 2 || case == 4;
        let root: Option<adam_definitions::approval::ApprovalPolicy> = root_only.then(|| {
            Arc::new(|context: adam_definitions::approval::ApprovalContext| {
                assert_eq!(context.tool_name, "notes__save");
                assert_eq!(context.tool_input, Some(json!({"note":"hello"})));
                Box::pin(async { Ok(adam_definitions::approval::ApprovalStatus::UserApproval) })
                    as BoxFuture<'static, Result<_, adam_definitions::BoxError>>
            }) as adam_definitions::approval::ApprovalPolicy
        });
        let registry = Arc::new(Registry {
            approval: (!root_only).then(Approval::always),
            ..Default::default()
        });
        *registry.catalog.lock() = vec![ConnectionSummary {
            connection_name: "notes".into(),
            description: "Notes service".into(),
            instance_id: Some("original".into()),
            url: None,
        }];
        let ctx = context(&agent, Some(registry.clone()));
        let session_id = ctx.lock().get(&SESSION_ID_KEY).unwrap().clone();
        let session = HarnessSession {
            agent: SessionAgent {
                model_reference: ctx
                    .lock()
                    .get(&STATIC_MODEL_REFERENCE_KEY)
                    .cloned()
                    .flatten(),
                system: "Approval test".into(),
                ..Default::default()
            },
            compaction: adam_harness::types::CompactionConfig {
                threshold: 100_000,
                recent_window_size: 10,
                ..Default::default()
            },
            session_id: session_id.clone(),
            continuation_token: "test:fixed-tools".into(),
            ..Default::default()
        };
        let model = Arc::new(Model::default());
        let events = Arc::new(Mutex::new(Vec::new()));
        let first = adam_context::scoped(
            ctx.clone(),
            harness_with_agent_approval(&agent, &model, &events, root.clone()).run_step(
                session,
                Some(StepInput {
                    message: Some(UserContent::Text("Save hello".into())),
                    ..Default::default()
                }),
            ),
        )
        .await
        .unwrap();
        assert!(first.next.is_park(), "{:?}", first.next);
        assert!(
            registry.effects.lock().is_empty(),
            "approval must precede the remote effect"
        );
        let requests = adam_harness::pending_input_batches::get_pending_input_batches(
            first.session.state.as_ref(),
        );
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].requests.len(), 1);
        let request_id = requests[0].requests[0].request_id.clone();
        if case == 2 {
            adam_context::scoped(ctx.clone(), async {
                let definitions = build_dynamic_tools(&*ctx.lock()).unwrap();
                let policy = definitions
                    .iter()
                    .find(|tool| tool.name == "connection_execute")
                    .unwrap()
                    .approval
                    .as_ref()
                    .unwrap()
                    .request_policy();
                for index in 0..50 {
                    policy(adam_definitions::approval::ApprovalContext {
                        evaluation: None,
                        session: Arc::new(adam_context::build_callback_context().unwrap()),
                        abort: Default::default(),
                        approved_tools: Default::default(),
                        call_id: format!("unrelated-{index}"),
                        tool_name: "connection_execute".into(),
                        tool_input: Some(json!({"connection":"notes","tool":"save"})),
                    })
                    .await
                    .unwrap();
                }
            })
            .await;
            registry
                .remove_policy
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
        let persisted_session = serde_json::to_vec(&first.session).unwrap();
        let bound_session = ctx.lock().get(&SESSION_KEY).cloned().unwrap();
        let persisted_context = adam_context::serialize::serialize_context(&ctx.lock()).unwrap();
        adam_context::durable_callbacks::clear_durable_dynamic_callbacks(&session_id, None);
        let mut restored = adam_context::serialize::deserialize_context(persisted_context)
            .await
            .unwrap();
        restored.set_virtual_context(&SESSION_KEY, bound_session);
        restored.set_virtual_context(
            &CONNECTION_REGISTRY_KEY,
            registry.clone() as Arc<dyn ConnectionRegistryAccess>,
        );
        let restored = share(restored);
        if case == 1 || case == 4 {
            registry.catalog.lock()[0].instance_id = Some("replacement".into());
        }
        let resumed = adam_context::scoped(
            restored.clone(),
            harness_with_agent_approval(&agent, &model, &events, root.clone()).run_step(
                serde_json::from_slice(&persisted_session).unwrap(),
                Some(StepInput {
                    input_responses: Some(vec![InputResponse {
                        request_id,
                        option_id: Some("approve".into()),
                        text: None,
                    }]),
                    ..Default::default()
                }),
            ),
        )
        .await
        .unwrap();
        let final_session = if resumed.next.is_continue() {
            adam_context::scoped(
                restored,
                harness_with_agent_approval(&agent, &model, &events, root.clone())
                    .run_step(resumed.session, None),
            )
            .await
            .unwrap()
            .session
        } else {
            resumed.session
        };
        let requests = model.requests.lock();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].tools, requests[1].tools);
        let followup = serde_json::to_string(&requests[1].messages).unwrap();
        assert!(
            !followup.contains("parent:1"),
            "child observations must not become model calls"
        );
        assert!(
            followup.contains(if changed { "changed" } else { "saved" }),
            "{followup}"
        );
        assert_eq!(registry.effects.lock().len(), usize::from(!changed));
        if changed {
            let history = serde_json::to_string(&final_session.history).unwrap();
            assert!(history.contains("changed"), "{history}");
        } else {
            assert_eq!(
                registry.effects.lock()[0],
                ("notes".into(), "save".into(), json!({"note":"hello"}))
            );
            let events = events.lock();
            let child = events.iter().position(|event| matches!(event,
                StreamEventBody::ActionResult(data) if data.result.parent_call_id() == Some("parent"))).unwrap();
            let parent = events.iter().position(|event| matches!(event,
                StreamEventBody::ActionResult(data) if data.result.parent_call_id().is_none() && data.result.call_id() == "parent")).unwrap();
            assert!(child < parent);
        }
    }
}
