//! Approved agent execution plans under its requester while receiver lifecycle context stays put.
use super::*;
use adam_context::keys::{AUTH_KEY, SESSION_KEY, Session};
use adam_definitions::approval::{Approval, ApprovalResponseDecision};
use adam_harness::{
    HarnessToolDefinition, HarnessToolMap, StepInput, ToolLoopHarness, ToolLoopHarnessConfig,
};
use adam_protocol::{
    AttributedInputResponse, InputResponse, RunMode, SessionAuth, SessionAuthContext, SessionTurn,
};

async fn approved_state() -> DurableSessionState {
    let alice:SessionAuthContext=serde_json::from_value(serde_json::json!({"attributes":{"private":"alice-claim"},"authenticator":"verified-idp","issuer":"alice-issuer","principalId":"alice","principalType":"user"})).unwrap();
    let receiver: SessionAuthContext =
        serde_json::from_value(owner_context()["eve.auth"].clone()).unwrap();
    let mut tool = HarnessToolDefinition::new("helper", "helper", JsonObject::new());
    tool.workflow_id = Some("workflow//fixture//approved-agent".into());
    tool.approval = Some(Approval::Configured {
        request: Approval::always().request_policy().clone(),
        response: Some(Arc::new(move |ctx| {
            assert_eq!(ctx.responder, receiver);
            Box::pin(async { Ok(ApprovalResponseDecision::Allowed) })
        })),
    });
    let model = Arc::new(MockModel::respond(|_| MockModelResponse {
        text: None,
        usage: None,
        tool_calls: vec![adam_model::mock::MockModelToolCall {
            name: "helper".into(),
            id: Some("approved-agent".into()),
            input: Some(serde_json::json!({})),
        }],
    }));
    let mut config = ToolLoopHarnessConfig::new(
        RunMode::Conversation,
        HarnessToolMap::from_iter([("helper".into(), tool)]),
        Arc::new(move |_, _| {
            let model = model.clone() as adam_model::SharedModel;
            Box::pin(async move { Ok(model) })
        }),
    );
    config.capabilities = Some(adam_protocol::SessionCapabilities {
        request_input: Some(true),
    });
    let harness = ToolLoopHarness::new(config);
    let mut session = adam_harness::HarnessSession {
        session_id: OWNER_SESSION_ID.into(),
        continuation_token: OWNER_CONTINUATION_TOKEN.into(),
        ..Default::default()
    };
    session.compaction = adam_harness::types::CompactionConfig {
        recent_window_size: 20,
        threshold: 180_000,
        ..Default::default()
    };
    session.agent.model_reference = Some(adam_context::keys::RuntimeModelReference {
        model: model_reference(),
        reasoning: None,
    });
    let mut container = adam_context::ContextContainer::new();
    container.set(&AUTH_KEY, Some(alice.clone()));
    container.set_virtual_context(
        &SESSION_KEY,
        Session {
            auth: SessionAuth {
                current: Some(alice),
                initiator: None,
            },
            parent: None,
            session_id: OWNER_SESSION_ID.into(),
            turn: SessionTurn {
                id: "approval-origin".into(),
                sequence: 0,
            },
        },
    );
    let context = adam_context::share(container);
    let parked = adam_context::scoped(
        context.clone(),
        harness.run_step(
            session,
            Some(StepInput {
                message: Some("Delegate after approval".into()),
                ..Default::default()
            }),
        ),
    )
    .await
    .unwrap();
    let request = adam_harness::pending_input_batches::get_pending_input_batches(
        parked.session.state.as_ref(),
    )[0]
    .requests[0]
        .clone();
    let receiver: SessionAuthContext =
        serde_json::from_value(owner_context()["eve.auth"].clone()).unwrap();
    {
        let mut context = context.lock();
        context.set(&AUTH_KEY, Some(receiver.clone()));
        let mut session = context.get(&SESSION_KEY).unwrap().clone();
        session.auth.current = Some(receiver.clone());
        context.set_virtual_context(&SESSION_KEY, session);
    }
    let mut approved = adam_context::scoped(
        context.clone(),
        harness.run_step(
            parked.session,
            Some(StepInput {
                attributed_input_responses: Some(vec![AttributedInputResponse {
                    auth: Some(receiver),
                    source_delivery_id: None,
                    response: InputResponse {
                        request_id: request.request_id,
                        option_id: Some("approve".into()),
                        text: None,
                    },
                }]),
                ..Default::default()
            }),
        ),
    )
    .await
    .unwrap();
    for _ in 0..8 {
        if !approved.next.is_continue() {
            break;
        }
        approved = adam_context::scoped(context.clone(), harness.run_step(approved.session, None))
            .await
            .unwrap();
    }
    assert!(
        adam_harness::coordination::get_pending_coordination_batch(approved.session.state.as_ref())
            .is_some()
    );
    let mut state = create_durable_session_state(&approved.session);
    // Preserve receiving-turn lifecycle coordinates independently of the old approved origin.
    state.snapshot.session.state.as_mut().unwrap().insert(
        "eve.harness.emission".into(),
        owner_session_state().snapshot.session.state.unwrap()["eve.harness.emission"].clone(),
    );
    state
}
async fn cold_reopen(state: DurableSessionState) -> DurableSessionState {
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("approved-agent.sqlite");
    let store = Arc::new(adam_workflow::SqliteStore::open(&database).await.unwrap());
    let registry = WorkflowRegistry::new();
    registry.register_fn("workflow//fixture//requester-checkpoint", |ctx, value| {
        Box::pin(async move {
            ctx.step("checkpoint", value, |_, value| async move { Ok(value) })
                .await
        })
    });
    let engine = Engine::new(
        store.clone(),
        registry,
        EngineConfig::for_deployment("requester-checkpoint"),
    );
    let run = engine
        .start(
            "workflow//fixture//requester-checkpoint",
            serde_json::to_value(state).unwrap(),
            Default::default(),
        )
        .await
        .unwrap();
    let id = run.run_id().to_string();
    engine.drive(&id).await.unwrap();
    assert_eq!(
        run.status().await.unwrap(),
        adam_workflow::RunStatus::Completed
    );
    drop(run);
    drop(engine);
    store.pool().close().await;
    drop(store);
    let store = Arc::new(adam_workflow::SqliteStore::open(&database).await.unwrap());
    let engine = Engine::new(
        store.clone(),
        WorkflowRegistry::new(),
        EngineConfig::for_deployment("requester-checkpoint"),
    );
    let value = engine.get_run(&id).return_value().await.unwrap();
    drop(engine);
    store.pool().close().await;
    serde_json::from_value(value).unwrap()
}

#[tokio::test]
async fn approved_agent_requester_survives_private_checkpoint_and_real_child_dispatch_without_replacing_receiver()
 {
    let _order = TEST_ORDER.lock().await;
    install_bundle();
    LIFECYCLE_HOOK_CALLS.lock().unwrap().clear();
    REPLY_PAYLOADS.lock().unwrap().clear();
    let state = cold_reopen(approved_state().await).await;
    let h = harness(MockModel::respond(|_| {
        MockModelResponse::from("requester child finished")
    }));
    let run = h
        .engine
        .start(
            RUN_REPLY_COLLECTOR_WORKFLOW,
            JsonValue::Null,
            Default::default(),
        )
        .await
        .unwrap();
    let run_id = run.run_id().to_string();
    h.engine.drive(&run_id).await.unwrap();
    let children = adam_session::child_session_runtime::default_child_session_runtime().unwrap();
    let message = agent_invoke_message("approved-agent", &run_id, "approved-agent");
    let receiving = owner_context();
    let transition = children
        .apply_workflow_agent_request(
            &receiving,
            &state,
            &h.engine.writable(OWNER_SESSION_ID, None),
            &message,
            true,
        )
        .await
        .unwrap();
    assert_eq!(
        transition.serialized_context.as_ref().unwrap()["eve.auth"],
        receiving["eve.auth"]
    );
    let owner_events = events(&h.engine, OWNER_SESSION_ID).await;
    let called = owner_events
        .iter()
        .find(|event| event.event_type() == "subagent.called")
        .unwrap();
    let called = serde_json::to_value(called).unwrap();
    let child = called["data"]["childSessionId"].as_str().unwrap();
    let child_run = h.engine.store().get_run(child).await.unwrap();
    let identity = &child_run.input["serializedContext"]["eve.auth"];
    assert_eq!(identity["principalId"], "alice");
    assert_eq!(identity["issuer"], "alice-issuer");
    assert_eq!(identity["attributes"]["private"], "alice-claim");
    h.engine.drive(child).await.unwrap();
    h.engine.drive(&run_id).await.ok();
    assert!(
        reply_payloads()
            .iter()
            .any(|payload| payload["kind"] == "runtime-action-result")
    );
}
