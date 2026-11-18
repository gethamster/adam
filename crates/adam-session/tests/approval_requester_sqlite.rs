//! Eve #3928: actual tool-loop park/candidate, Engine SQLite checkpoint/reopen, and policy resume.
//! Uses the existing durable-session checkpoint/hydration API, not a live provider or ingress.

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

use adam_compiler::manifest::CompiledRuntimeModelReference;
use adam_context::keys::{AUTH_KEY, SESSION_KEY, Session};
use adam_definitions::agent::ModelRouting;
use adam_definitions::approval::{Approval, ApprovalResponseDecision};
use adam_definitions::tool::ToolOutcome;
use adam_harness::approval_candidates::get_approval_audit_state;
use adam_harness::pending_input_batches::{PENDING_INPUT_BATCHES_KEY, get_pending_input_batches};
use adam_harness::{
    HarnessSession, HarnessToolDefinition, HarnessToolMap, ResolveModelFn, StepInput,
    ToolLoopHarness, ToolLoopHarnessConfig,
};
use adam_model::mock::{MockModel, MockModelRequest, MockModelResponse, MockModelToolCall};
use adam_protocol::{
    AttributedInputResponse, InputResponse, JsonObject, RunMode, SessionAuth, SessionAuthContext,
    SessionTurn, UserContent,
};
use adam_runtime::bootstrap::{RuntimeTurnAgent, RuntimeTurnAgentModel};
use adam_runtime::turn::PreparedRuntimeTool;
use adam_runtime::workspace::WorkspaceRuntimeSpec;
use adam_session::durable_session_store::{
    DurableSessionState, create_durable_session_state, read_durable_session,
};
use adam_session::session::{CreateSessionInput, create_session, hydrate_durable_session};
use adam_workflow::{
    Engine, EngineConfig, RunStatus, SqliteStore, StartOptions, WorkflowRegistry, WorldStore,
    workflow_id,
};
use serde_json::json;

fn actor(id: &str) -> SessionAuthContext {
    serde_json::from_value(json!({
        "attributes": {"tenant": "sqlite-fixture", "roles": ["member", id]},
        "authenticator": "verified-fixture", "issuer": "https://issuer.test",
        "principalId": id, "principalType": "user", "subject": format!("subject-{id}")
    }))
    .unwrap()
}

fn context(session: &str, caller: &str, turn: &str) -> adam_context::SharedContext {
    let mut context = adam_context::ContextContainer::default();
    context.set(&AUTH_KEY, Some(actor(caller)));
    context.set_virtual_context(
        &SESSION_KEY,
        Session {
            auth: SessionAuth {
                current: Some(actor(caller)),
                initiator: Some(actor("session-owner")),
            },
            parent: None,
            session_id: session.into(),
            turn: SessionTurn {
                id: turn.into(),
                sequence: 1,
            },
        },
    );
    adam_context::share(context)
}

fn turn_agent() -> RuntimeTurnAgent {
    let tool: PreparedRuntimeTool = serde_json::from_value(json!({
        "kind": "authored-tool", "name": "publish", "description": "Publish a change.",
        "inputSchema": {"type": "object", "properties": {}},
        "logicalPath": "tools/publish", "sourceId": "requester-fixture"
    }))
    .unwrap();
    RuntimeTurnAgent {
        available_skills: Vec::new(),
        id: "requester-agent".into(),
        instructions: vec!["Publish the requested change after approval.".into()],
        initial_messages: Vec::new(),
        compaction_model: None,
        node_id: None,
        output_schema: None,
        reasoning: None,
        tools: vec![tool],
        workspace_spec: WorkspaceRuntimeSpec::default(),
        model: RuntimeTurnAgentModel::Static(CompiledRuntimeModelReference {
            id: "requester-mock".into(),
            routing: ModelRouting::External {
                provider: "fixture".into(),
            },
            context_window_tokens: Some(200_000),
            max_output_tokens: None,
            provider_options: None,
            prompt_cache_ttl: None,
            source: None,
        }),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct PolicyObservation {
    requester: Option<SessionAuthContext>,
    responder: SessionAuthContext,
    initiator: Option<SessionAuthContext>,
    call_id: String,
    request_id: String,
}

fn harness(
    execute_calls: &Arc<AtomicUsize>,
    observations: &Arc<Mutex<Vec<PolicyObservation>>>,
    expected_requester: &SessionAuthContext,
) -> ToolLoopHarness {
    let model = Arc::new(MockModel::respond(|request: MockModelRequest| {
        if request
            .tool_results
            .iter()
            .any(|result| result.name == "publish")
        {
            return MockModelResponse::from("PUBLISHED_ONCE");
        }
        MockModelResponse {
            text: None,
            tool_calls: vec![MockModelToolCall {
                name: "publish".into(),
                input: Some(json!({})),
                id: Some("call-publish".into()),
            }],
            usage: None,
        }
    }));
    let resolve: ResolveModelFn = Arc::new(move |_reference, _instance| {
        let model = Arc::clone(&model) as adam_model::SharedModel;
        Box::pin(async move { Ok(model) })
    });
    let mut tool = HarnessToolDefinition::new(
        "publish",
        "Publish a change.",
        serde_json::from_value::<JsonObject>(json!({"type": "object", "properties": {}})).unwrap(),
    );
    let execute_calls = Arc::clone(execute_calls);
    tool.execute = Some(HarnessToolDefinition::execute_fn(
        move |_input, _options| {
            let execute_calls = Arc::clone(&execute_calls);
            async move {
                execute_calls.fetch_add(1, Ordering::SeqCst);
                Ok(ToolOutcome::Value(json!({"published": true})))
            }
        },
    ));
    let observed = Arc::clone(observations);
    let expected = expected_requester.clone();
    tool.approval = Some(Approval::Configured {
        request: Approval::always().request_policy().clone(),
        response: Some(Arc::new(move |ctx| {
            assert_eq!(ctx.request.principal, Some(expected.clone()));
            assert_eq!(ctx.responder, actor("bob"));
            assert_eq!(ctx.session.initiator, Some(actor("session-owner")));
            assert_eq!(ctx.request.call_id, "call-publish");
            observed.lock().unwrap().push(PolicyObservation {
                requester: ctx.request.principal,
                responder: ctx.responder,
                initiator: ctx.session.initiator,
                call_id: ctx.request.call_id,
                request_id: ctx.request.request_id,
            });
            Box::pin(async { Ok(ApprovalResponseDecision::Allowed) })
        })),
    });
    ToolLoopHarness::new(ToolLoopHarnessConfig::new(
        RunMode::Conversation,
        HarnessToolMap::from_iter([("publish".into(), tool)]),
        resolve,
    ))
}

async fn checkpoint_and_reopen(session: HarnessSession) -> HarnessSession {
    let registry = WorkflowRegistry::new();
    let name = workflow_id("adam", "approvalRequesterCheckpointFixture");
    registry.register_fn(name.clone(), |ctx, input| {
        Box::pin(async move {
            ctx.step("checkpoint", input, |_step, input| async move {
                let session: HarnessSession = serde_json::from_value(input).unwrap();
                Ok(serde_json::to_value(create_durable_session_state(&session)).unwrap())
            })
            .await
        })
    });
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("approval-requester.sqlite");
    let store = Arc::new(SqliteStore::open(&database).await.unwrap());
    let engine = Engine::new(
        Arc::clone(&store) as Arc<dyn WorldStore>,
        registry,
        EngineConfig::for_deployment("approval-requester-fixture"),
    );
    let run = engine
        .start(
            &name,
            serde_json::to_value(session).unwrap(),
            StartOptions::default(),
        )
        .await
        .unwrap();
    let run_id = run.run_id().to_owned();
    engine.drive(&run_id).await.unwrap();
    assert_eq!(run.status().await.unwrap(), RunStatus::Completed);
    drop(run);
    drop(engine);
    store.pool().close().await;
    drop(store);

    let reopened = Arc::new(SqliteStore::open(&database).await.unwrap());
    let recovered = Engine::new(
        Arc::clone(&reopened) as Arc<dyn WorldStore>,
        WorkflowRegistry::new(),
        EngineConfig::for_deployment("approval-requester-fixture"),
    );
    let checkpoint = recovered.get_run(&run_id).return_value().await.unwrap();
    let steps = reopened.list_steps(&run_id).await.unwrap();
    assert_eq!(steps.len(), 1);
    assert_eq!(steps[0].step_name, "checkpoint");
    assert_eq!(steps[0].output.as_ref(), Some(&checkpoint));
    let state: DurableSessionState = serde_json::from_value(checkpoint).unwrap();
    let durable = read_durable_session(&state).unwrap();
    let hydrated = hydrate_durable_session(&durable, &turn_agent(), None).unwrap();
    drop(recovered);
    reopened.pool().close().await;
    hydrated
}

#[tokio::test]
async fn original_requester_reaches_policy_after_real_park_and_sqlite_engine_reopen() {
    let execute_calls = Arc::new(AtomicUsize::new(0));
    let observations = Arc::new(Mutex::new(Vec::new()));
    let first_harness = harness(&execute_calls, &observations, &actor("alice"));
    let session = create_session(
        &CreateSessionInput {
            continuation_token: "requester-continuation".into(),
            session_id: "requester-session".into(),
            ..Default::default()
        },
        &turn_agent(),
    )
    .unwrap();
    let parked = adam_context::scoped(
        context(&session.session_id, "alice", "originating-turn"),
        first_harness.run_step(
            session,
            Some(StepInput {
                message: Some(UserContent::text("Publish the change.")),
                ..Default::default()
            }),
        ),
    )
    .await
    .unwrap();
    assert!(parked.next.is_park(), "{:?}", parked.next);
    assert_eq!(execute_calls.load(Ordering::SeqCst), 0);
    let batches = get_pending_input_batches(parked.session.state.as_ref());
    assert_eq!(batches.len(), 1);
    let request = &batches[0].requests[0];
    assert_eq!(request.action.call_id, "call-publish");
    let request_id = request.request_id.clone();
    let input = StepInput {
        attributed_input_responses: Some(vec![AttributedInputResponse {
            source_delivery_id: None,
            auth: Some(actor("bob")),
            response: InputResponse {
                request_id: request_id.clone(),
                option_id: Some("approve".into()),
                text: None,
            },
        }]),
        ..Default::default()
    };
    let candidate = adam_context::scoped(
        context(&parked.session.session_id, "bob", "responding-turn"),
        first_harness.run_step(parked.session, Some(input)),
    )
    .await
    .unwrap();
    assert!(candidate.next.is_continue(), "{:?}", candidate.next);
    assert!(observations.lock().unwrap().is_empty());
    assert_eq!(execute_calls.load(Ordering::SeqCst), 0);
    drop(first_harness);

    let restored = checkpoint_and_reopen(candidate.session).await;
    assert_eq!(restored.session_id, "requester-session");
    assert_eq!(restored.continuation_token, "requester-continuation");
    assert_eq!(
        restored.state_value(PENDING_INPUT_BATCHES_KEY).unwrap()[0]["requester"],
        json!(actor("alice"))
    );
    let resumed_harness = harness(&execute_calls, &observations, &actor("alice"));
    let resumed = adam_context::scoped(
        context(&restored.session_id, "carol", "later-turn"),
        resumed_harness.run_step(restored, None),
    )
    .await
    .unwrap();
    assert_eq!(execute_calls.load(Ordering::SeqCst), 1);
    let completed = if resumed.next.is_continue() {
        adam_context::scoped(
            context(&resumed.session.session_id, "carol", "later-turn"),
            resumed_harness.run_step(resumed.session, None),
        )
        .await
        .unwrap()
    } else {
        resumed
    };
    assert!(completed.next.is_park(), "{:?}", completed.next);
    assert_eq!(execute_calls.load(Ordering::SeqCst), 1);
    assert!(
        serde_json::to_string(&completed.session.history)
            .unwrap()
            .contains("PUBLISHED_ONCE")
    );
    let observations = observations.lock().unwrap();
    assert_eq!(observations.len(), 1);
    assert_eq!(observations[0].requester, Some(actor("alice")));
    assert_eq!(observations[0].responder, actor("bob"));
    assert_eq!(observations[0].initiator, Some(actor("session-owner")));
    assert_eq!(observations[0].request_id, request_id);
    assert_eq!(observations[0].call_id, "call-publish");
    let audit = get_approval_audit_state(completed.session.state.as_ref());
    assert_eq!(audit.settlements.len(), 1);
    assert_eq!(audit.settlements[0].request_id, request_id);
    assert_eq!(audit.settlements[0].actor.principal_id, "bob");
}
