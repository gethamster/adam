//! Native #3983 workflow approval and streaming regression contracts.
//! The model is mocked; admission, reports, SQLite and cancellation use native APIs.

#[path = "support/drive_limit.rs"]
mod drive_limit;
#[path = "support/mod.rs"]
mod support;

#[path = "deferred_workflow_approval_3983/fixture.rs"]
mod fixture;
use fixture::*;

#[path = "deferred_workflow_approval_3983/requester.rs"]
mod requester;

#[path = "deferred_workflow_approval_3983/native_runtime.rs"]
mod native_runtime;

#[path = "deferred_workflow_approval_3983/dead_writer.rs"]
mod dead_writer;

use std::sync::{Arc, Mutex};

use adam_compiler::manifest::CompiledRuntimeModelReference;
use adam_context::keys::{AUTH_KEY, SESSION_ID_KEY, SESSION_KEY, Session};
use adam_definitions::agent::ModelRouting;
use adam_definitions::approval::{Approval, ApprovalStatus};
use adam_definitions::tool::{ToolOutcome, WorkflowToolExecuteFn};
use adam_harness::coordination::get_pending_coordination_batch;
use adam_harness::pending_input_batches::get_pending_input_batches;
use adam_harness::turn_tag_state::{TokenUsageTotals, TurnUsageState, set_turn_usage_state};
use adam_harness::types::StepResult;
use adam_harness::{
    HarnessSession, HarnessToolDefinition, HarnessToolMap, ResolveModelFn, StepInput,
    ToolLoopHarness, ToolLoopHarnessConfig,
};
use adam_model::{FinishReason, LanguageModel, ModelRequest, ModelStream, ModelStreamPart};
use adam_protocol::{
    InputResponse, JsonObject, JsonValue, RunMode, RuntimeActionResult, SessionAuth,
    SessionAuthContext, SessionCapabilities, SessionTurn, StreamEventBody, UserContent,
    WorkflowToolRunMessage,
};
use adam_runtime::bootstrap::{RuntimeTurnAgent, RuntimeTurnAgentModel};
use adam_runtime::turn::PreparedRuntimeTool;
use adam_runtime::workspace::WorkspaceRuntimeSpec;
use adam_session::child_session_runtime::RootOnlyChildSessionRuntime;
use adam_session::coordination_dispatch_step::dispatch_coordination;
use adam_session::durable_session_store::{
    DurableSessionState, create_durable_session_state, read_durable_session,
};
use adam_session::session::state_cursor::SessionStateCursor;
use adam_session::session::turn_step::TurnStepDependencies;
use adam_session::session::{CreateSessionInput, create_session, hydrate_durable_session};
use adam_session::session_inbox::SessionInbox;
use adam_session::tools::registry::register_workflow;
use adam_session::tools::workflow::owner_inbox::workflow_tool_run_outcome_to_tool_result;
use adam_session::tools::workflow::start::workflow_tool_run_workflow_id;
use adam_session::tools::workflow::workflow_tool_run_workflow;
use adam_workflow::{
    Engine, EngineConfig, EventData, HookOptions, RunStatus, SqliteStore, StartOptions,
    WorkflowError, WorkflowRegistry, WorldStore, load_all_events,
};
use serde_json::json;

#[tokio::test]
async fn pending_workflow_survives_sqlite_reopen_without_native_admission_or_body_effect() {
    let mut f = Fixture::new("pending", &[("deploy", Some(Approval::always()))], false).await;
    f.begin().await;
    let pending = get_pending_input_batches(f.session.state.as_ref());
    assert_eq!(
        pending
            .iter()
            .map(|batch| batch.requests.len())
            .sum::<usize>(),
        1
    );
    f.reopen().await;
    // Use the REAL owner dispatcher even on the pending session. This demonstrates the
    // security boundary, instead of stopping at a pending-batch shape assertion.
    f.dispatch().await;
    f.zero("deploy").await;
    assert!(results(&f.session, "deploy").is_empty());
    assert!(!f.events.lock().unwrap().iter().any(|e| matches!(
        e,
        StreamEventBody::ActionPartial(_) | StreamEventBody::ActionResult(_)
    )));
}

#[tokio::test]
async fn explicit_cancel_and_deny_never_admit_a_workflow_and_persist_one_denial() {
    for decision in ["cancel", "deny"] {
        let mut f = Fixture::new(decision, &[("deploy", Some(Approval::always()))], false).await;
        f.begin().await;
        f.reopen().await;
        f.step(Some(f.answer(&[("deploy", decision)]))).await;
        f.dispatch().await;
        f.zero("deploy").await;
        let outcomes = results(&f.session, "deploy");
        assert_eq!(outcomes.len(), 1);
        assert_eq!(outcomes[0]["output"]["type"], "execution-denied");
        assert!(get_pending_input_batches(f.session.state.as_ref()).is_empty());
    }
}

#[tokio::test]
async fn policy_denial_never_admits_and_already_resulted_provider_call_never_duplicates() {
    let denied = Approval::Policy(Arc::new(|_| {
        Box::pin(async {
            Ok(ApprovalStatus::Denied {
                reason: Some("Deployment is forbidden.".into()),
            })
        })
    }));
    for provider in [false, true] {
        let mut f = Fixture::new(
            if provider { "provider" } else { "policy" },
            &[("deploy", if provider { None } else { Some(denied.clone()) })],
            provider,
        )
        .await;
        f.begin().await;
        f.dispatch().await;
        f.zero("deploy").await;
        assert_eq!(results(&f.session, "deploy").len(), 1);
        assert!(get_pending_input_batches(f.session.state.as_ref()).is_empty());
    }
}

#[tokio::test]
async fn approval_starts_exactly_one_real_workflow_and_duplicate_answer_does_not_replay_it() {
    let mut f = Fixture::new("approved", &[("deploy", Some(Approval::always()))], false).await;
    f.begin().await;
    f.reopen().await;
    let answer = f.answer(&[("deploy", "approve")]);
    let origin = get_pending_input_batches(f.session.state.as_ref())[0]
        .event
        .clone()
        .unwrap();
    let calls_before = f.model.prompts.lock().unwrap().len();
    let resume_events_start = f.events.lock().unwrap().len();
    f.step(Some(answer.clone())).await;
    assert!(
        get_pending_input_batches(f.session.state.as_ref())
            .iter()
            .flat_map(|batch| &batch.requests)
            .all(|request| request.action.tool_name != "deploy"),
        "the original deploy approval must be resolved before owner dispatch"
    );
    assert!(
        f.events.lock().unwrap().iter().any(|event| match event {
            StreamEventBody::InputResolved(data) =>
                data.resolutions.iter().any(|resolution| resolution.outcome
                    == adam_protocol::InputResolutionOutcome::Approved),
            _ => false,
        }),
        "an accepted approval is required, not just an existing coordination batch"
    );
    assert_eq!(
        f.world.bodies("deploy"),
        0,
        "owner dispatch has not run yet"
    );
    let batch = get_pending_coordination_batch(f.session.state.as_ref()).expect("approved task");
    assert_eq!(
        batch
            .tasks
            .iter()
            .map(|task| task.call_id.as_str())
            .collect::<Vec<_>>(),
        ["call-deploy"]
    );
    assert_eq!(batch.event.turn_id, origin.turn_id);
    assert_eq!(
        f.model.prompts.lock().unwrap().len(),
        calls_before,
        "dispatch must not ask model to repeat tool call"
    );
    f.dispatch().await;
    assert_eq!(f.world.admissions("deploy").await, 1);
    assert_eq!(f.world.bodies("deploy"), 1);
    let runs = f
        .world
        .store
        .list_runs(adam_workflow::ListRunsParams {
            workflow_name: Some(workflow_tool_run_workflow_id()),
            limit: 10,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(runs.data.len(), 1);
    let input = &runs.data[0].input;
    assert_eq!(input["callId"], "call-deploy");
    assert_eq!(input["input"], json!({"service":"deploy"}));
    assert_eq!(input["session"]["turn"]["id"], origin.turn_id);
    assert_eq!(
        input["session"]["auth"]["current"],
        serde_json::to_value(actor()).unwrap()
    );
    assert_eq!(
        input["session"]["auth"]["initiator"],
        serde_json::to_value(actor()).unwrap()
    );
    f.reopen().await;
    f.complete().await;
    {
        let events = f.events.lock().unwrap();
        let resumed = &events[resume_events_start..];
        // An approval wait stays inside its owning turn: the answer resumes that turn, which
        // owns workflow dispatch and completion, rather than opening a new one.
        assert!(
            !resumed
                .iter()
                .any(|event| matches!(event, StreamEventBody::TurnStarted(_))),
            "the approved call runs in the turn that held its approval"
        );
        let steps: Vec<_> = resumed
            .iter()
            .filter_map(|event| match event {
                StreamEventBody::StepStarted(data) => Some((data.turn_id.clone(), data.step_index)),
                _ => None,
            })
            .collect();
        // The owning turn keeps counting after its approval step 0.
        assert_eq!(
            steps,
            vec![(origin.turn_id.clone(), 1), (origin.turn_id.clone(), 2)]
        );
        let completed: Vec<_> = resumed
            .iter()
            .filter_map(|event| match event {
                StreamEventBody::TurnCompleted(data) => Some(data.turn_id.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(completed, vec![origin.turn_id.clone()]);
    }
    assert_eq!(results(&f.session, "deploy").len(), 1);
    f.step(Some(answer)).await;
    f.dispatch().await;
    assert_eq!(f.world.admissions("deploy").await, 1);
    assert_eq!(f.world.bodies("deploy"), 1);
    assert_eq!(results(&f.session, "deploy").len(), 1);
}

#[tokio::test]
async fn ungated_sibling_runs_first_then_only_the_approved_workflow_starts() {
    let mut f = Fixture::new(
        "siblings",
        &[
            ("deploy", Some(Approval::always())),
            ("archive", Some(Approval::always())),
            ("status", None),
        ],
        false,
    )
    .await;
    f.begin().await;
    f.dispatch().await;
    f.zero("deploy").await;
    f.zero("archive").await;
    assert_eq!(f.world.bodies("status"), 1);
    f.complete().await;
    f.step(Some(
        f.answer(&[("deploy", "approve"), ("archive", "cancel")]),
    ))
    .await;
    f.dispatch().await;
    assert_eq!(f.world.bodies("deploy"), 1);
    f.zero("archive").await;
    f.complete().await;
    for name in ["deploy", "archive", "status"] {
        assert_eq!(results(&f.session, name).len(), 1);
    }
    assert_eq!(*f.world.effects.lock().unwrap(), ["status", "deploy"]);
}

#[tokio::test]
async fn queued_message_waits_for_real_completion_and_does_not_erase_runtime_results() {
    let mut f = Fixture::new("queued", &[("deploy", Some(Approval::always()))], false).await;
    f.begin().await;
    let mut answer = f.answer(&[("deploy", "approve")]);
    answer.message = Some(UserContent::text("Tell Alice after deployment."));
    f.step(Some(answer)).await;
    f.reopen().await;
    f.dispatch().await;
    let completed = f.complete().await;
    assert_eq!(results(&f.session, "deploy").len(), 1);
    assert!(
        !serde_json::to_string(f.model.prompts.lock().unwrap().last().unwrap())
            .unwrap()
            .contains("Tell Alice after deployment.")
    );
    assert!(completed.next.is_continue());
    f.step(None).await;
    assert_eq!(
        serde_json::to_string(&f.session.history)
            .unwrap()
            .matches("Tell Alice after deployment.")
            .count(),
        1
    );
    assert_eq!(f.world.bodies("deploy"), 1);
}

#[tokio::test]
async fn approved_workflow_starts_at_budget_boundary_but_the_next_model_call_stays_gated() {
    let mut f = Fixture::new("budget", &[("deploy", Some(Approval::always()))], false).await;
    f.begin().await;
    let totals = TokenUsageTotals {
        input_tokens: 40_000_000,
        ..Default::default()
    };
    f.session = set_turn_usage_state(
        &f.session,
        &TurnUsageState {
            turn: totals,
            session: totals,
            turn_id: "turn_0".into(),
            ..Default::default()
        },
    );
    let calls_before = f.model.prompts.lock().unwrap().len();
    f.step(Some(f.answer(&[("deploy", "approve")]))).await;
    f.dispatch().await;
    assert_eq!(f.world.bodies("deploy"), 1);
    assert_eq!(f.model.prompts.lock().unwrap().len(), calls_before);
    f.complete().await;
    assert_eq!(results(&f.session, "deploy").len(), 1);
    let request = get_pending_input_batches(f.session.state.as_ref())
        .into_iter()
        .flat_map(|batch| batch.requests)
        .find(|request| request.kind == adam_protocol::InputRequestKind::SessionLimit)
        .expect("next model call must be budget-gated");
    assert_eq!(f.model.prompts.lock().unwrap().len(), calls_before);
    f.step(Some(StepInput {
        input_responses: Some(vec![InputResponse {
            request_id: request.request_id,
            option_id: Some("continue".into()),
            text: None,
        }]),
        ..Default::default()
    }))
    .await;
    assert_eq!(f.model.prompts.lock().unwrap().len(), calls_before + 1);
    f.dispatch().await;
    assert_eq!(f.world.bodies("deploy"), 1);
}

#[tokio::test]
async fn actual_resume_instructions_and_a_later_pending_batch_do_not_hide_approved_work() {
    let mut f = Fixture::new(
        "instructions",
        &[
            ("deploy", Some(Approval::always())),
            ("archive", Some(Approval::always())),
        ],
        false,
    )
    .await;
    *f.model.first.lock().unwrap() =
        Some(vec![call("deploy", false), finish(FinishReason::ToolCalls)]);
    f.begin().await;
    *f.model.first.lock().unwrap() = Some(vec![
        call("archive", false),
        finish(FinishReason::ToolCalls),
    ]);
    // This scenario intentionally joins the existing approval wait instead of steering it.
    f.approval_wait_message_policy = adam_harness::types::ApprovalWaitMessagePolicy::Join;
    f.step(Some(message("Also prepare the archive separately.")))
        .await;
    let batches = get_pending_input_batches(f.session.state.as_ref());
    assert_eq!(
        batches.len(),
        2,
        "both batches must be produced by the real harness"
    );
    let request = batches
        .iter()
        .flat_map(|batch| &batch.requests)
        .find(|request| request.action.tool_name == "deploy")
        .unwrap();
    let answer = StepInput {
        input_responses: Some(vec![InputResponse {
            request_id: request.request_id.clone(),
            option_id: Some("approve".into()),
            text: None,
        }]),
        ..Default::default()
    };
    f.instructions = true;
    let calls_before_resume = f.model.prompts.lock().unwrap().len();
    let steps_before_resume = f
        .events
        .lock()
        .unwrap()
        .iter()
        .filter(|event| matches!(event, StreamEventBody::StepStarted(_)))
        .count();
    let resumed = f.step(Some(answer)).await;
    assert_eq!(
        resumed.model_calls(),
        0,
        "accepted work drains before preparation"
    );
    assert!(
        resumed.next.is_park(),
        "the later archive approval remains open"
    );
    let dispatch = get_pending_coordination_batch(f.session.state.as_ref())
        .expect("approved deploy must be ready despite the later pending archive");
    assert_eq!(
        dispatch
            .tasks
            .iter()
            .map(|task| task.call_id.as_str())
            .collect::<Vec<_>>(),
        ["call-deploy"],
    );
    assert_eq!(f.model.prompts.lock().unwrap().len(), calls_before_resume);
    assert_eq!(
        f.events
            .lock()
            .unwrap()
            .iter()
            .filter(|event| matches!(event, StreamEventBody::StepStarted(_)))
            .count(),
        steps_before_resume,
        "draining accepted work must not emit a phantom model step"
    );
    assert!(
        !serde_json::to_string(&f.session.history)
            .unwrap()
            .contains("Keep Alice informed."),
        "ordinary instructions must wait until the post-workflow model preparation"
    );
    f.dispatch().await;
    assert_eq!(f.world.bodies("deploy"), 1);
    f.zero("archive").await;
    let model_calls_before_completion = f.model.prompts.lock().unwrap().len();
    let completed = f.complete().await;
    assert_eq!(
        completed.model_calls(),
        1,
        "workflow completion prepares one ordinary model call"
    );
    assert_eq!(results(&f.session, "deploy").len(), 1);
    assert!(
        get_pending_input_batches(f.session.state.as_ref())
            .iter()
            .flat_map(|batch| &batch.requests)
            .any(|request| request.action.tool_name == "archive")
    );
    assert!(
        serde_json::to_string(&f.session.history)
            .unwrap()
            .contains("Keep Alice informed.")
    );
    let prompts = f.model.prompts.lock().unwrap();
    assert_eq!(
        prompts.len(),
        model_calls_before_completion + 1,
        "the observed prompt belongs to a new post-workflow model invocation"
    );
    let completion_prompt = prompts
        .last()
        .expect("workflow completion reaches the model");
    assert!(
        serde_json::to_string(completion_prompt)
            .unwrap()
            .contains("Keep Alice informed."),
        "the actual post-workflow model prompt must include the dynamic turn instruction"
    );
}

#[tokio::test]
async fn cold_workflow_completion_keeps_approval_tail_and_restores_the_original_local_sibling() {
    let mut f = Fixture::new(
        "cold-tail",
        &[
            ("deploy", Some(Approval::always())),
            ("notify", Some(Approval::always())),
        ],
        false,
    )
    .await;
    let executed_frames = Arc::new(Mutex::new(Vec::new()));
    let prepared = dynamic_notify_with_execution_frames(&mut f, executed_frames.clone());
    f.begin().await;
    let origin = get_pending_input_batches(f.session.state.as_ref())[0]
        .event
        .clone()
        .unwrap();
    f.step(Some(
        f.answer(&[("deploy", "approve"), ("notify", "approve")]),
    ))
    .await;
    assert_eq!(f.world.bodies("notify"), 0);
    f.dispatch().await;
    assert_eq!(f.world.bodies("deploy"), 1);
    adam_context::durable_callbacks::clear_durable_dynamic_callbacks(&f.session.session_id, None);
    let before_cold_restore = prepared.lock().unwrap().len();
    assert!(
        executed_frames.lock().unwrap().is_empty(),
        "the callback has not executed before workflow completion"
    );
    f.reopen().await;
    // After actual native completion, the approved local sibling must execute from its
    // original frame despite a new context and empty process-local callback registration.
    let completed = f.complete().await;
    assert_eq!(
        completed.model_calls(),
        0,
        "the accepted sibling drains first"
    );
    assert!(completed.next.is_continue());
    let continued = f.step(None).await;
    assert_eq!(continued.model_calls(), 1);
    assert_eq!(f.world.bodies("notify"), 1);
    let executed = executed_frames.lock().unwrap().clone();
    assert_eq!(
        executed.len(),
        1,
        "the restored callback itself observes exactly one frame"
    );
    assert_eq!(
        executed[0]["preparedEvent"],
        json!({
            "turnId":origin.turn_id,"sequence":origin.sequence,"stepIndex":origin.step_index
        })
    );
    assert_eq!(executed[0]["sessionId"], f.session.session_id);
    assert_eq!(executed[0]["callId"], "call-notify");

    assert_eq!(
        f.world.admissions("notify").await,
        0,
        "notify is local, not another workflow"
    );
    for name in ["deploy", "notify"] {
        assert_eq!(results(&f.session, name).len(), 1);
    }
    let prompts = f.model.prompts.lock().unwrap();
    let completed_prompt = prompts.last().unwrap();
    assert!(
        serde_json::to_string(completed_prompt)
            .unwrap()
            .contains("Alice notified")
    );
    assert!(
        prepared.lock().unwrap()[before_cold_restore..].contains(&origin.turn_id),
        "cold callback restore must use the original approval frame"
    );
    assert_eq!(
        f.events
            .lock()
            .unwrap()
            .iter()
            .filter(|event| matches!(event, StreamEventBody::InputResolved(_)))
            .count(),
        1
    );
    adam_context::durable_callbacks::clear_durable_dynamic_callbacks(&f.session.session_id, None);
}

#[tokio::test]
async fn cancelling_approved_coordination_answers_workflow_and_local_sibling_without_execution() {
    let mut f = Fixture::new(
        "cancel-tail",
        &[
            ("deploy", Some(Approval::always())),
            ("notify", Some(Approval::always())),
        ],
        false,
    )
    .await;
    let _prepared = dynamic_notify(&mut f);
    f.begin().await;
    f.step(Some(
        f.answer(&[("deploy", "approve"), ("notify", "approve")]),
    ))
    .await;
    assert!(get_pending_coordination_batch(f.session.state.as_ref()).is_some());
    assert_eq!(f.world.bodies("notify"), 0);
    let settled = adam_session::settle_cancelled_turn_step::settle_cancelled_turn(
        &cancellation_context().await,
        &create_durable_session_state(&f.session),
        &adam_workflow::RunWritable::new(f.world.store.clone(), "owner-sink".into(), None),
    )
    .await
    .unwrap();
    let state = settled
        .transition
        .session_state
        .expect("cancelled checkpoint");
    f.session = hydrate_durable_session(
        &read_durable_session(&state).unwrap(),
        &turn_agent(&f.names),
        None,
    )
    .unwrap();
    assert!(get_pending_coordination_batch(f.session.state.as_ref()).is_none());
    for name in ["deploy", "notify"] {
        let outcomes = results(&f.session, name);
        assert_eq!(
            outcomes.len(),
            1,
            "cancelled approved call must not disappear"
        );
        assert!(
            outcomes[0]["output"]
                .to_string()
                .to_lowercase()
                .contains("cancel")
        );
        f.zero(name).await;
    }
    f.reopen().await;
    f.step(Some(message("Alice cancelled. Summarize status.")))
        .await;
    f.dispatch().await;
    for name in ["deploy", "notify"] {
        f.zero(name).await;
    }
    adam_context::durable_callbacks::clear_durable_dynamic_callbacks(&f.session.session_id, None);
}

#[tokio::test]
async fn another_actor_cannot_unlock_workflow_approval_after_sqlite_recovery() {
    let mut f = Fixture::new("actor", &[("deploy", Some(Approval::always()))], false).await;
    f.begin().await;
    f.reopen().await;
    let original = get_pending_input_batches(f.session.state.as_ref());
    let response = f
        .answer(&[("deploy", "approve")])
        .input_responses
        .unwrap()
        .remove(0);
    let mut bob = actor();
    bob.principal_id = "bob".into();
    f.step(Some(StepInput {
        attributed_input_responses: Some(vec![adam_protocol::AttributedInputResponse {
            source_delivery_id: None,
            auth: Some(bob),
            response,
        }]),
        ..Default::default()
    }))
    .await;
    f.dispatch().await;
    f.zero("deploy").await;
    assert_eq!(
        get_pending_input_batches(f.session.state.as_ref()),
        original,
        "refused responder must not replace or settle the original request"
    );
    f.step(Some(f.answer(&[("deploy", "approve")]))).await;
    f.dispatch().await;
    assert_eq!(f.world.admissions("deploy").await, 1);
    assert_eq!(f.world.bodies("deploy"), 1);
}

#[tokio::test]
async fn current_workflow_response_policy_denial_keeps_the_same_request_until_allowed() {
    use adam_definitions::approval::ApprovalResponseDecision;
    let calls = Arc::new(Mutex::new(Vec::new()));
    let policy = |allowed: bool| {
        let calls = calls.clone();
        Approval::Configured {
            request: Approval::always().request_policy().clone(),
            response: Some(Arc::new(move |ctx| {
                assert_eq!(ctx.request.principal, Some(actor()));
                assert_eq!(ctx.responder, actor());
                assert_eq!(ctx.request.call_id, "call-deploy");
                calls.lock().unwrap().push((
                    ctx.request.request_id,
                    ctx.request.call_id,
                    ctx.request.principal,
                    ctx.responder,
                    allowed,
                ));
                Box::pin(async move {
                    Ok(if allowed {
                        ApprovalResponseDecision::Allowed
                    } else {
                        ApprovalResponseDecision::Rejected {
                            reason: "Release policy refused.".into(),
                        }
                    })
                })
            })),
        }
    };
    let mut f = Fixture::new("current-policy", &[("deploy", Some(policy(false)))], false).await;
    f.begin().await;
    f.reopen().await;
    let original = get_pending_input_batches(f.session.state.as_ref());
    let request = original[0].requests[0].clone();
    let response = || StepInput {
        attributed_input_responses: Some(vec![adam_protocol::AttributedInputResponse {
            source_delivery_id: None,
            auth: Some(actor()),
            response: InputResponse {
                request_id: request.request_id.clone(),
                option_id: Some("approve".into()),
                text: Some("Alice authorizes this call.".into()),
            },
        }]),
        ..Default::default()
    };
    let model_calls_before_refusal = f.model.prompts.lock().unwrap().len();
    let mut refused = f.step(Some(response())).await;
    assert!(
        refused.next.is_continue(),
        "candidate must commit before authorizing"
    );
    assert!(
        calls.lock().unwrap().is_empty(),
        "commit cannot execute the authorizer"
    );
    f.reopen().await;
    for _ in 0..2 {
        if !refused.next.is_continue() {
            break;
        }
        refused = f.step(None).await;
    }
    assert!(
        refused.next.is_park(),
        "refusal must settle within two native continuations"
    );
    {
        let observed = calls.lock().unwrap();
        assert_eq!(observed.len(), 1);
        assert!(
            !observed[0].4,
            "the false policy must actually run before replacement"
        );
    }
    let audit =
        adam_harness::approval_candidates::get_approval_audit_state(f.session.state.as_ref());
    assert!(audit.active_candidates.is_empty());
    assert!(
        audit
            .candidate_history
            .iter()
            .any(|candidate| candidate.request_id == request.request_id
                && candidate.completed_at.is_some()
                && candidate.status
                    == adam_harness::approval_candidates::ApprovalCandidateStatus::Rejected),
        "the false policy must reach a persisted terminal rejection"
    );
    f.dispatch().await;
    assert_eq!(
        f.model.prompts.lock().unwrap().len(),
        model_calls_before_refusal,
        "refused workflow approval must not run another model call"
    );
    f.zero("deploy").await;
    assert_eq!(
        get_pending_input_batches(f.session.state.as_ref()),
        original
    );
    assert!(!f.events.lock().unwrap().iter().any(|event| matches!(event,
        StreamEventBody::InputResolved(data) if data.resolutions.iter().any(|resolution|
            resolution.outcome == adam_protocol::InputResolutionOutcome::Approved))));
    // Replace the CURRENT response policy without replacing the original request or actor.
    f.tools.get_mut("deploy").unwrap().approval = Some(policy(true));
    f.reopen().await;
    let mut allowed = f.step(Some(response())).await;
    assert!(
        allowed.next.is_continue(),
        "the next response also commits before authorizing"
    );
    assert_eq!(
        calls.lock().unwrap().len(),
        1,
        "the true candidate must commit first"
    );
    f.reopen().await;
    for _ in 0..2 {
        if !allowed.next.is_continue() {
            break;
        }
        allowed = f.step(None).await;
    }
    assert!(
        allowed.next.is_park(),
        "approved workflow must park for real owner dispatch"
    );
    {
        let observed = calls.lock().unwrap();
        assert_eq!(observed.len(), 2);
        assert!(
            observed[1].4,
            "the current true policy must actually authorize"
        );
    }
    assert!(get_pending_input_batches(f.session.state.as_ref()).is_empty());
    assert!(f.events.lock().unwrap().iter().any(|event| matches!(event,
        StreamEventBody::InputResolved(data) if data.resolutions.iter().any(|resolution|
            resolution.request_id == request.request_id &&
            resolution.outcome == adam_protocol::InputResolutionOutcome::Approved))));
    f.dispatch().await;
    assert_eq!(f.world.admissions("deploy").await, 1);
    assert_eq!(f.world.bodies("deploy"), 1);
    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].0, request.request_id);
    assert_eq!(calls[1].0, request.request_id);
    assert_eq!(
        (&calls[0].1, &calls[0].2, &calls[0].3),
        (&calls[1].1, &calls[1].2, &calls[1].3)
    );
    assert_eq!((calls[0].4, calls[1].4), (false, true));
}

/// A provider may not complete a client-side call that is still waiting for approval: since
/// provider call identities are kept per session, a later response that reports a result for
/// `call-deploy` without introducing it is refused as a failed model call and retried. The
/// approval then runs the workflow exactly once, with its own result.
#[tokio::test]
async fn provider_result_for_a_pending_approval_call_is_refused_and_approval_runs_it_once() {
    let mut f = Fixture::new(
        "approved-provider-result",
        &[("deploy", Some(Approval::always()))],
        false,
    )
    .await;
    f.begin().await;
    let original = get_pending_input_batches(f.session.state.as_ref());
    let request = original[0].requests[0].clone();
    assert_eq!(request.action.call_id, "call-deploy");
    let receipt = json!({"source":"provider-broker", "status":"already completed"});
    *f.model.first.lock().unwrap() = Some(vec![
        ModelStreamPart::ToolResult {
            tool_call_id: request.action.call_id.clone(),
            tool_name: request.action.tool_name.clone(),
            result: receipt.clone(),
            is_error: false,
        },
        finish(FinishReason::Stop),
    ]);
    // This scenario intentionally joins the existing approval wait instead of steering it.
    f.approval_wait_message_policy = adam_harness::types::ApprovalWaitMessagePolicy::Join;
    let calls_before = f.model.prompts.lock().unwrap().len();
    f.step(Some(message(
        "Record the provider completion while review remains pending.",
    )))
    .await;
    assert_eq!(
        f.model.prompts.lock().unwrap().len(),
        calls_before + 2,
        "the refused provider response is retried once"
    );
    assert_eq!(
        get_pending_input_batches(f.session.state.as_ref()),
        original
    );
    assert!(
        results(&f.session, "deploy").is_empty(),
        "a provider cannot settle a call that awaits approval"
    );
    f.reopen().await;
    f.step(Some(f.answer(&[("deploy", "approve")]))).await;
    assert!(f.events.lock().unwrap().iter().any(|event| matches!(event,
        StreamEventBody::InputResolved(data) if data.resolutions.iter().any(|resolution|
            resolution.request_id == request.request_id &&
            resolution.outcome == adam_protocol::InputResolutionOutcome::Approved))));
    f.dispatch().await;
    assert_eq!(f.world.admissions("deploy").await, 1);
    assert_eq!(f.world.bodies("deploy"), 1);
    f.complete().await;
    let outcomes = results(&f.session, "deploy");
    assert_eq!(outcomes.len(), 1, "terminal outcomes: {outcomes:#?}");
    assert_ne!(outcomes[0]["output"]["value"], receipt);
}
