//! Group A: actual tool-loop authority and mixed-park recovery through Engine SQLite.
//! Uses the existing durable-session checkpoint/hydration API, not a live provider or ingress.

#[path = "approval_group_a_sqlite/connection_approver.rs"]
mod connection_approver;
#[path = "approval_group_a_sqlite/requester.rs"]
mod requester;
#[path = "approval_group_a_sqlite/schema.rs"]
mod schema;
#[path = "approval_group_a_sqlite/unavailable.rs"]
mod unavailable;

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
use adam_harness::approval_delivery_coordinator::{
    ApprovalDeliveryKind, coordinate_approval_delivery,
};
use adam_harness::coordination::get_pending_coordination_batch;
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

fn context(
    session: &str,
    caller: Option<SessionAuthContext>,
    turn: &str,
) -> adam_context::SharedContext {
    let mut context = adam_context::ContextContainer::default();
    context.set(&AUTH_KEY, caller.clone());
    context.set_virtual_context(
        &SESSION_KEY,
        Session {
            auth: SessionAuth {
                current: caller,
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

type PolicyObservation = (
    Option<SessionAuthContext>,
    SessionAuthContext,
    Option<SessionAuthContext>,
    String,
    String,
);
type ParkedFixture = (
    HarnessSession,
    Arc<AtomicUsize>,
    Arc<Mutex<Vec<PolicyObservation>>>,
);

fn harness(
    execute_calls: &Arc<AtomicUsize>,
    observations: &Arc<Mutex<Vec<PolicyObservation>>>,
    policy: bool,
    mixed_workflow: bool,
) -> ToolLoopHarness {
    let model = Arc::new(MockModel::respond(move |request: MockModelRequest| {
        if request
            .tool_results
            .iter()
            .any(|result| result.name == "publish")
        {
            return MockModelResponse::from("TURN_FINISHED");
        }
        let mut calls = vec![MockModelToolCall {
            name: "publish".into(),
            input: Some(json!({})),
            id: Some("call-publish".into()),
        }];
        if mixed_workflow {
            calls.push(MockModelToolCall {
                name: "workflow".into(),
                input: Some(json!({})),
                id: Some("call-workflow".into()),
            });
        }
        MockModelResponse {
            text: None,
            tool_calls: calls,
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
    let expected = actor("alice");
    tool.approval = Some(if policy {
        Approval::Configured {
            request: Approval::always().request_policy().clone(),
            response: Some(Arc::new(move |ctx| {
                assert_eq!(ctx.request.principal, Some(expected.clone()));
                assert_eq!(ctx.responder, actor("bob"));
                assert_eq!(ctx.session.initiator, Some(actor("session-owner")));
                assert_eq!(ctx.request.call_id, "call-publish");
                observed.lock().unwrap().push((
                    ctx.request.principal,
                    ctx.responder,
                    ctx.session.initiator,
                    ctx.request.call_id,
                    ctx.request.request_id,
                ));
                Box::pin(async { Ok(ApprovalResponseDecision::Allowed) })
            })),
        }
    } else {
        Approval::always()
    });
    let mut tools = HarnessToolMap::from_iter([("publish".into(), tool)]);
    if mixed_workflow {
        let mut workflow =
            HarnessToolDefinition::new("workflow", "Independent workflow", Default::default());
        workflow.workflow_id = Some("workflow//group-a//independent".into());
        tools.insert("workflow".into(), workflow);
    }
    ToolLoopHarness::new(ToolLoopHarnessConfig::new(
        RunMode::Conversation,
        tools,
        resolve,
    ))
}

async fn checkpoint_and_reopen(session: HarnessSession) -> HarnessSession {
    let registry = WorkflowRegistry::new();
    let name = workflow_id("adam", "approvalGroupACheckpointFixture");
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
    let database = directory.path().join("approval-group-a.sqlite");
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

async fn park(caller: Option<SessionAuthContext>, policy: bool, mixed: bool) -> ParkedFixture {
    let executions = Arc::new(AtomicUsize::new(0));
    let observations = Arc::new(Mutex::new(Vec::new()));
    let harness = harness(&executions, &observations, policy, mixed);
    let session = create_session(
        &CreateSessionInput {
            continuation_token: "group-a-continuation".into(),
            session_id: "group-a-session".into(),
            ..Default::default()
        },
        &turn_agent(),
    )
    .unwrap();
    let parked = adam_context::scoped(
        context(&session.session_id, caller, "origin"),
        harness.run_step(
            session,
            Some(StepInput {
                message: Some(UserContent::text("Publish the change after approval.")),
                ..Default::default()
            }),
        ),
    )
    .await
    .unwrap();
    assert!(parked.next.is_park(), "{:?}", parked.next);
    assert_eq!(executions.load(Ordering::SeqCst), 0);
    assert!(observations.lock().unwrap().is_empty());
    (parked.session, executions, observations)
}

fn answer(request: &str, auth: Option<SessionAuthContext>, option: &str) -> StepInput {
    StepInput {
        attributed_input_responses: Some(vec![AttributedInputResponse {
            source_delivery_id: None,
            auth,
            response: InputResponse {
                request_id: request.into(),
                option_id: Some(option.into()),
                text: None,
            },
        }]),
        ..Default::default()
    }
}

#[tokio::test]
async fn sqlite_recovered_direct_approval_rejects_another_caller_before_tool_execution() {
    let (parked, executions, observations) = park(Some(actor("alice")), false, false).await;
    let request = get_pending_input_batches(parked.state.as_ref())[0].requests[0].clone();
    let restored = checkpoint_and_reopen(parked).await;
    assert_eq!(
        restored.state_value(PENDING_INPUT_BATCHES_KEY).unwrap()[0]["requester"],
        json!(actor("alice"))
    );
    let resumed = harness(&executions, &observations, false, false);
    let refused = adam_context::scoped(
        context(&restored.session_id, Some(actor("bob")), "bob-turn"),
        resumed.run_step(
            restored,
            Some(answer(&request.request_id, Some(actor("bob")), "approve")),
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        executions.load(Ordering::SeqCst),
        0,
        "Bob must not execute Alice's direct approval"
    );
    assert!(
        get_approval_audit_state(refused.session.state.as_ref())
            .settlements
            .is_empty()
    );
    assert_eq!(
        get_pending_input_batches(refused.session.state.as_ref())[0].requests[0].request_id,
        request.request_id
    );
    let cancelled = adam_context::scoped(
        context(
            &refused.session.session_id,
            Some(actor("alice")),
            "alice-turn",
        ),
        resumed.run_step(
            refused.session,
            Some(answer(&request.request_id, Some(actor("alice")), "cancel")),
        ),
    )
    .await
    .unwrap();
    assert_eq!(executions.load(Ordering::SeqCst), 0);
    let audit = get_approval_audit_state(cancelled.session.state.as_ref());
    assert_eq!(audit.settlements.len(), 1);
    assert_eq!(audit.settlements[0].actor.principal_id, "alice");
}

#[tokio::test]
async fn sqlite_recovered_unattributed_request_accepts_explicit_null_with_anonymous_audit() {
    let (parked, executions, observations) = park(None, false, false).await;
    let request = get_pending_input_batches(parked.state.as_ref())[0].requests[0].clone();
    let restored = checkpoint_and_reopen(parked).await;
    let resumed = harness(&executions, &observations, false, false);
    let answered = adam_context::scoped(
        context(
            &restored.session_id,
            Some(actor("later-caller")),
            "later-turn",
        ),
        resumed.run_step(restored, Some(answer(&request.request_id, None, "approve"))),
    )
    .await
    .unwrap();
    assert_eq!(
        executions.load(Ordering::SeqCst),
        1,
        "an unattributed original needs no identity match"
    );
    let audit = get_approval_audit_state(answered.session.state.as_ref());
    assert_eq!(audit.settlements.len(), 1);
    assert_eq!(audit.settlements[0].actor.authenticator, "none");
    assert_eq!(audit.settlements[0].actor.principal_id, "anonymous");
    assert_eq!(audit.settlements[0].actor.principal_type, "anonymous");
    assert!(
        observations.lock().unwrap().is_empty(),
        "there is no response authorizer"
    );
}

#[tokio::test]
async fn mixed_workflow_park_retains_policy_ids_and_current_policy_after_sqlite_reopen() {
    for option in ["approve", "cancel"] {
        let (parked, executions, _original_policy) = park(Some(actor("alice")), true, true).await;
        let coordination = get_pending_coordination_batch(parked.state.as_ref()).unwrap();
        assert_eq!(coordination.tasks.len(), 1);
        assert_eq!(coordination.tasks[0].call_id, "call-workflow");
        let restored = checkpoint_and_reopen(parked).await;
        let batch = &get_pending_input_batches(restored.state.as_ref())[0];
        let request = batch.requests[0].clone();
        assert_eq!(
            batch.response_auth_required_request_ids,
            Some(vec![request.request_id.clone()]),
            "mixed parks must preserve the same authorizer gate as ordinary parks"
        );
        let observed = Arc::new(Mutex::new(Vec::new()));
        let saved = Arc::clone(&observed);
        let mut tool = HarnessToolDefinition::new("publish", "Publish change", Default::default());
        tool.approval = Some(Approval::Configured {
            request: Approval::always().request_policy().clone(),
            response: Some(Arc::new(move |ctx| {
                saved.lock().unwrap().push((
                    ctx.request.principal,
                    ctx.responder,
                    ctx.response.decision,
                ));
                Box::pin(async {
                    Ok(ApprovalResponseDecision::Rejected {
                        reason: "Current policy rejected this responder.".into(),
                    })
                })
            })),
        });
        let tools = HarnessToolMap::from_iter([("publish".into(), tool)]);
        let ingested = adam_context::scoped(
            context(&restored.session_id, Some(actor("bob")), "response-turn"),
            coordinate_approval_delivery(
                100,
                &restored,
                Some(&answer(&request.request_id, Some(actor("bob")), option)),
                &tools,
            ),
        )
        .await
        .unwrap();
        assert_eq!(ingested.kind, ApprovalDeliveryKind::ContinueCoordination);
        assert!(observed.lock().unwrap().is_empty());
        let recovered_candidate = checkpoint_and_reopen(ingested.session).await;
        let refused = adam_context::scoped(
            context(
                &recovered_candidate.session_id,
                Some(actor("later-caller")),
                "later-turn",
            ),
            coordinate_approval_delivery(101, &recovered_candidate, None, &tools),
        )
        .await
        .unwrap();
        assert_eq!(observed.lock().unwrap().len(), 1);
        assert_eq!(observed.lock().unwrap()[0].0, Some(actor("alice")));
        assert_eq!(observed.lock().unwrap()[0].1, actor("bob"));
        assert!(
            get_approval_audit_state(refused.session.state.as_ref())
                .settlements
                .is_empty()
        );
        assert_eq!(
            get_pending_input_batches(refused.session.state.as_ref())[0].requests[0].request_id,
            request.request_id
        );
        assert_eq!(executions.load(Ordering::SeqCst), 0);
        // This is the mixed approval gate, not Group C workflow dispatch qualification.
    }
}

#[tokio::test]
async fn sqlite_duplicate_control_authorizes_and_executes_once_with_the_first_answer_note() {
    let (parked, executions, observations) = park(Some(actor("alice")), true, false).await;
    let request = get_pending_input_batches(parked.state.as_ref())[0].requests[0].clone();
    let first_harness = harness(&executions, &observations, true, false);
    let mut original = answer(&request.request_id, Some(actor("bob")), "approve");
    original.attributed_input_responses.as_mut().unwrap()[0]
        .response
        .text = Some("first note".into());
    let candidate = adam_context::scoped(
        context(&parked.session_id, Some(actor("bob")), "first-answer"),
        first_harness.run_step(parked, Some(original)),
    )
    .await
    .unwrap();
    assert_eq!(executions.load(Ordering::SeqCst), 0);
    assert!(observations.lock().unwrap().is_empty());
    drop(first_harness);
    let recovered = checkpoint_and_reopen(candidate.session).await;
    let second_harness = harness(&executions, &observations, true, false);
    let mut duplicate = answer(&request.request_id, Some(actor("bob")), "approve");
    duplicate.attributed_input_responses.as_mut().unwrap()[0]
        .response
        .text = Some("replace the note".into());
    let resumed = adam_context::scoped(
        context(
            &recovered.session_id,
            Some(actor("later-caller")),
            "duplicate-answer",
        ),
        second_harness.run_step(recovered, Some(duplicate)),
    )
    .await
    .unwrap();
    assert_eq!(executions.load(Ordering::SeqCst), 1);
    assert_eq!(
        observations.lock().unwrap().as_slice(),
        &[(
            Some(actor("alice")),
            actor("bob"),
            Some(actor("session-owner")),
            request.action.call_id.clone(),
            request.request_id.clone(),
        )]
    );
    let audit = get_approval_audit_state(resumed.session.state.as_ref());
    assert_eq!(audit.settlements.len(), 1);
    assert_eq!(audit.settlements[0].text.as_deref(), Some("first note"));
    assert!(
        serde_json::to_value(&audit.candidate_history)
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .all(|entry| entry.get("text").is_none())
    );
}

#[tokio::test]
async fn plain_answer_null_auth_seed_uses_original_session_identity_and_executes_after_recovery() {
    let (parked, executions, observations) = park(Some(actor("alice")), false, false).await;
    let request = get_pending_input_batches(parked.state.as_ref())[0].requests[0].clone();
    let restored = checkpoint_and_reopen(parked).await;
    let resumed = harness(&executions, &observations, false, false);
    let auth_context = context(&restored.session_id, Some(actor("alice")), "plain-answer");
    // This is an unwrapped adapter answer. Null AuthKey leaves the verified current
    // session principal available; it is different from an attributed null response.
    auth_context.lock().set(&AUTH_KEY, None);
    let answered = adam_context::scoped(
        auth_context,
        resumed.run_step(
            restored,
            Some(StepInput {
                input_responses: Some(vec![InputResponse {
                    request_id: request.request_id.clone(),
                    option_id: Some("approve".into()),
                    text: None,
                }]),
                ..Default::default()
            }),
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        executions.load(Ordering::SeqCst),
        1,
        "a plain answer must use verified Session.current when AuthKey is null"
    );
    let audit = get_approval_audit_state(answered.session.state.as_ref());
    assert_eq!(audit.settlements.len(), 1);
    assert_eq!(audit.settlements[0].request_id, request.request_id);
    assert_eq!(audit.settlements[0].actor.authenticator, "verified-fixture");
    assert_eq!(
        audit.settlements[0].actor.issuer.as_deref(),
        Some("https://issuer.test")
    );
    assert_eq!(audit.settlements[0].actor.principal_id, "alice");
    assert_eq!(audit.settlements[0].actor.principal_type, "user");
    assert!(observations.lock().unwrap().is_empty());
}

#[tokio::test]
async fn plain_answer_explicit_anonymous_auth_never_borrows_authenticated_session_identity() {
    let (parked, executions, observations) = park(Some(actor("alice")), false, false).await;
    let request = get_pending_input_batches(parked.state.as_ref())[0].requests[0].clone();
    let restored = checkpoint_and_reopen(parked).await;
    let resumed = harness(&executions, &observations, false, false);
    let auth_context = context(
        &restored.session_id,
        Some(actor("alice")),
        "anonymous-answer",
    );
    let anonymous = serde_json::from_value(json!({
        "attributes": {}, "authenticator": "none", "issuer": null,
        "principalId": "anonymous", "principalType": "anonymous", "subject": null
    }))
    .unwrap();
    auth_context.lock().set(&AUTH_KEY, Some(anonymous));
    let refused = adam_context::scoped(
        auth_context,
        resumed.run_step(
            restored,
            Some(StepInput {
                input_responses: Some(vec![InputResponse {
                    request_id: request.request_id.clone(),
                    option_id: Some("approve".into()),
                    text: None,
                }]),
                ..Default::default()
            }),
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        executions.load(Ordering::SeqCst),
        0,
        "an explicit anonymous AuthKey must not borrow Session.current authority"
    );
    assert!(
        get_approval_audit_state(refused.session.state.as_ref())
            .settlements
            .is_empty()
    );
    let batch = &get_pending_input_batches(refused.session.state.as_ref())[0];
    assert_eq!(batch.requests[0].request_id, request.request_id);
    assert_eq!(batch.requester, Some(actor("alice")));
    assert!(observations.lock().unwrap().is_empty());
}
