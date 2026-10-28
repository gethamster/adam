//! Eve #3762: a terminal response finishes its delivery while its request stays answerable.

use super::*;
use crate::approval_candidates::{
    ApprovalCandidateStatus, get_approval_audit_state,
    mark_approval_candidate_authorization_required,
};
use crate::authorization::{
    AuthorizationChallenge, get_pending_authorization, set_pending_authorization,
};
use adam_definitions::approval::ApprovalResponseDecision;

#[tokio::test(start_paused = true)]
async fn refused_response_returns_to_waiting_without_starting_a_turn() {
    for (policy, decision) in ["rejected", "error", "timeout"]
        .into_iter()
        .flat_map(|policy| ["approve", "cancel"].map(|decision| (policy, decision)))
    {
        let mut f = Fixture::new(&format!("eve-3762-terminal-{policy}-{decision}"), true);
        f.gate(&["gateA"]).await;
        let request_id = f.pending()[0].request_id.clone();
        let calls_before = f.model.calls();
        let policy_calls = StdArc::new(PlMutex::new(0));
        let called = policy_calls.clone();
        let allowed = StdArc::new(PlMutex::new(false));
        let allow_policy = allowed.clone();
        let mut config = f.harness.config().clone();
        config.tools.get_mut("gateA").unwrap().approval = Some(Approval::Configured {
            request: Approval::always().request_policy().clone(),
            response: Some(Arc::new(move |_| {
                *called.lock() += 1;
                let allowed = *allow_policy.lock();
                Box::pin(async move {
                    if allowed {
                        return Ok(ApprovalResponseDecision::Allowed);
                    }
                    match policy {
                        "rejected" => Ok(ApprovalResponseDecision::Rejected {
                            reason: "Wrong responder".into(),
                        }),
                        "error" => Err("Authorizer unavailable".into()),
                        _ => futures::future::pending().await,
                    }
                })
            })),
        });
        f.harness = ToolLoopHarness::new(config);
        f.collector.clear();
        let response = f.response("gateA", "approve");
        let refused = f
            .drive_as(Some(response.clone()), Some(actor("wrong")))
            .await;
        assert!(refused.next.is_park(), "terminal {policy} must park idle");
        assert_eq!(*policy_calls.lock(), 1, "{policy} runs one current policy");
        assert_eq!(
            f.model.calls(),
            calls_before,
            "{policy} starts no model call"
        );
        assert!(f.executions.lock().is_empty(), "{policy} runs no tool");
        assert_eq!(f.pending()[0].request_id, request_id);
        let audit = get_approval_audit_state(f.session.state.as_ref());
        assert!(audit.active_candidates.is_empty());
        assert!(audit.settlements.is_empty());
        assert_eq!(audit.candidate_history.len(), 1);
        assert_eq!(
            audit.candidate_history[0].status,
            if policy == "rejected" {
                ApprovalCandidateStatus::Rejected
            } else {
                ApprovalCandidateStatus::Failed
            },
        );
        let lifecycle: Vec<_> = f
            .collector
            .types()
            .into_iter()
            .filter(|kind| {
                matches!(
                    *kind,
                    "approval.candidate"
                        | "session.waiting"
                        | "turn.started"
                        | "input.resolved"
                        | "approval.settled"
                        | "action.result"
                )
            })
            .collect();
        assert_eq!(
            lifecycle,
            vec![
                "approval.candidate",
                "approval.candidate",
                "session.waiting"
            ],
            "{policy} must finish the response without accepting the answer",
        );
        f.collector.clear();
        f.drive(None).await;
        assert_eq!(
            *policy_calls.lock(),
            1,
            "an idle pass cannot reauthorize {policy}"
        );
        assert!(
            !f.collector.types().contains(&"session.waiting"),
            "an idle pass cannot repeat the terminal boundary"
        );
        // A fresh response must consult policy again, not reuse the terminal candidate.
        let first_candidate = audit.candidate_history[0].candidate_id.clone();
        f.collector.clear();
        f.drive_as(Some(response), Some(actor("wrong"))).await;
        assert_eq!(
            *policy_calls.lock(),
            2,
            "a retry reaches the current policy"
        );
        let retried = get_approval_audit_state(f.session.state.as_ref());
        assert_eq!(retried.candidate_history.len(), 2);
        assert_ne!(retried.candidate_history[1].candidate_id, first_candidate);
        assert!(retried.settlements.is_empty());
        assert_eq!(f.pending()[0].request_id, request_id);
        assert_eq!(f.model.calls(), calls_before);
        assert!(f.executions.lock().is_empty());
        assert_eq!(events_of(&f.collector, "session.waiting").len(), 1);
        assert!(events_of(&f.collector, "turn.started").is_empty());
        assert!(events_of(&f.collector, "input.resolved").is_empty());
        assert!(events_of(&f.collector, "approval.settled").is_empty());
        assert!(events_of(&f.collector, "action.result").is_empty());

        // The existing Fixture round-trips durable session JSON at every boundary.
        // Recreate the harness too; this is not an OS-process or SQLite restart claim.
        let saved = serde_json::to_value(&f.session).unwrap();
        f.session = serde_json::from_value(saved.clone()).unwrap();
        f.harness = ToolLoopHarness::new(f.harness.config().clone());
        assert_eq!(serde_json::to_value(&f.session).unwrap(), saved);
        *allowed.lock() = true;
        f.collector.clear();
        f.answer("The final response completed.");
        let final_response = f.response("gateA", decision);
        let finished = f
            .drive_as(Some(final_response), Some(actor("allowed")))
            .await;
        assert_answer(&finished, "The final response completed.");
        assert_eq!(*policy_calls.lock(), 3);
        assert!(f.pending().is_empty());
        let settled = get_approval_audit_state(f.session.state.as_ref());
        assert_eq!(settled.settlements.len(), 1);
        assert_eq!(settled.settlements[0].request_id, request_id);
        assert_eq!(
            settled.settlements[0].outcome,
            if decision == "approve" {
                crate::approval_candidates::ApprovalSettlementOutcome::Allowed
            } else {
                crate::approval_candidates::ApprovalSettlementOutcome::Cancelled
            }
        );
        assert_eq!(
            *f.executions.lock(),
            if decision == "approve" {
                vec!["gateA".to_string()]
            } else {
                Vec::new()
            }
        );
        assert_eq!(events_of(&f.collector, "approval.settled").len(), 1);
        assert_eq!(events_of(&f.collector, "input.resolved").len(), 1);
        assert_eq!(events_of(&f.collector, "session.waiting").len(), 1);
    }
}

async fn sign_in_candidate(expired: bool, other_attempt: bool) -> Fixture {
    let mut f = Fixture::new(&format!("eve-3762-signin-{expired}-{other_attempt}"), true);
    f.gate(&["gateA"]).await;
    let response = f.response("gateA", "approve");
    let ingested = f.step_as(Some(response), Some(actor("wrong"))).await;
    assert!(
        ingested.next.is_continue(),
        "candidate ingestion must commit before policy"
    );
    assert!(f.authorizations.lock().is_empty());
    let candidate = get_approval_audit_state(f.session.state.as_ref()).active_candidates[0].clone();
    let now = f.harness.config().clock.now_ms();
    let challenge: AuthorizationChallenge = serde_json::from_value(json!({
        "attemptId":"expired-attempt", "candidateId":candidate.candidate_id,
        "principal":{"type":"user","id":"alice"},
        "name":"shared-connection", "challenge":{"url":"https://idp.example/authorize"},
        "hookUrl":"https://agent.example/callback/expired-attempt"
    }))
    .unwrap();
    let state = mark_approval_candidate_authorization_required(
        vec![challenge.clone()],
        &candidate.candidate_id,
        Some(if expired { now } else { now + 60_000 }),
        f.session.state.as_ref(),
    );
    let mut challenges = vec![challenge];
    if other_attempt {
        challenges.push(serde_json::from_value(json!({
            "attemptId":"live-attempt", "candidateId":"another-candidate", "name":"shared-connection",
            "principal":{"type":"user","id":"bob"},
            "challenge":{"url":"https://idp.example/authorize"},
            "hookUrl":"https://agent.example/callback/live-attempt"
        })).unwrap());
    }
    f.session = f
        .session
        .with_state(Some(set_pending_authorization(state.as_ref(), &challenges)));
    f.session = serde_json::from_value(serde_json::to_value(&f.session).unwrap()).unwrap();
    f.collector.clear();
    f
}

#[tokio::test]
async fn live_sign_in_candidate_stays_parked_without_a_waiting_boundary() {
    let mut f = sign_in_candidate(false, false).await;
    let calls_before = f.model.calls();
    assert!(f.drive(None).await.next.is_park());
    assert_eq!(f.model.calls(), calls_before);
    assert!(f.authorizations.lock().is_empty());
    assert!(f.executions.lock().is_empty());
    assert!(get_pending_authorization(f.session.state.as_ref()).is_some());
    assert!(!f.collector.types().contains(&"session.waiting"));
    assert!(!f.collector.types().contains(&"turn.started"));
    assert!(!f.collector.types().contains(&"authorization.completed"));
}

#[tokio::test]
async fn expired_sign_in_completes_its_exact_attempt_before_returning_to_waiting() {
    let mut f = sign_in_candidate(true, false).await;
    assert!(f.drive(None).await.next.is_park());
    assert!(f.authorizations.lock().is_empty());
    assert!(f.executions.lock().is_empty());
    assert!(
        get_pending_authorization(f.session.state.as_ref()).is_none(),
        "expiry must clear attemptId rather than just connection name"
    );
    let events = f.collector.events.lock().clone();
    let completions: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            StreamEventBody::AuthorizationCompleted(data) => Some(data),
            _ => None,
        })
        .collect();
    assert_eq!(completions.len(), 1);
    assert_eq!(
        completions[0].attempt_id.as_deref(),
        Some("expired-attempt")
    );
    assert_eq!(completions[0].name, "shared-connection");
    assert_eq!(
        completions[0].outcome,
        adam_protocol::message::AuthorizationOutcome::Failed
    );
    let lifecycle: Vec<_> = events
        .iter()
        .map(StreamEventBody::event_type)
        .filter(|kind| {
            matches!(
                *kind,
                "authorization.completed"
                    | "approval.candidate"
                    | "session.waiting"
                    | "turn.started"
            )
        })
        .collect();
    assert_eq!(
        lifecycle,
        vec![
            "authorization.completed",
            "approval.candidate",
            "session.waiting"
        ]
    );
    assert_eq!(f.pending().len(), 1);
}

#[tokio::test]
async fn expiring_one_sign_in_keeps_another_attempt_on_the_same_connection() {
    let mut f = sign_in_candidate(true, true).await;
    f.drive(None).await;
    let remaining = get_pending_authorization(f.session.state.as_ref()).unwrap();
    assert_eq!(
        remaining.challenges.len(),
        1,
        "only the expired attempt may clear"
    );
    assert_eq!(
        remaining.challenges[0].attempt_id.as_deref(),
        Some("live-attempt")
    );
    assert!(
        !f.collector.types().contains(&"session.waiting"),
        "another live authorization still owns the park"
    );
    assert!(f.authorizations.lock().is_empty());
    assert!(f.executions.lock().is_empty());
}

struct PendingBackgroundExecutor(runtime::AdmissionExecutor);

impl crate::background_tools::BackgroundToolExecutor for PendingBackgroundExecutor {
    fn has_pending_tasks(&self) -> bool {
        true
    }
    fn execute(
        &self,
        batch: crate::background_tools::BackgroundToolCallBatch,
        definition: crate::background_tools::BackgroundExecutableTool,
        options: crate::execute_tool::ToolExecuteOptions,
        input: JsonValue,
    ) -> adam_definitions::BoxFuture<'_, Result<JsonValue, adam_definitions::tool::ToolError>> {
        crate::background_tools::BackgroundToolExecutor::execute(
            &self.0, batch, definition, options, input,
        )
    }
}

async fn drive_with_background(
    f: &mut Fixture,
    mut input: Option<StepInput>,
    executor_pending: bool,
) -> StepResult {
    for _ in 0..10 {
        let emission = get_harness_emission_state(f.session.state.as_ref());
        let session_id = f.session.session_id.clone();
        let executor: Arc<dyn crate::background_tools::BackgroundToolExecutor> = if executor_pending
        {
            Arc::new(PendingBackgroundExecutor(runtime::AdmissionExecutor(
                f.executions.clone(),
            )))
        } else {
            Arc::new(runtime::AdmissionExecutor(f.executions.clone()))
        };
        let ctx = context_with(|ctx| {
            ctx.set(&adam_context::keys::AUTH_KEY, Some(actor("wrong")));
            ctx.set(&adam_context::keys::SESSION_ID_KEY, session_id.clone());
            ctx.set(
                &crate::background_tools::BACKGROUND_TOOL_EXECUTOR_KEY,
                executor,
            );
            ctx.set(
                &adam_context::keys::SESSION_KEY,
                adam_context::keys::Session {
                    auth: adam_protocol::SessionAuth {
                        current: Some(actor("wrong")),
                        initiator: None,
                    },
                    parent: None,
                    session_id,
                    turn: adam_protocol::SessionTurn {
                        id: active_turn_id(&emission),
                        sequence: emission.sequence,
                    },
                },
            );
        });
        let result = adam_context::scoped(ctx, f.harness.run_step(f.session.clone(), input.take()))
            .await
            .unwrap();
        f.session = serde_json::from_value(serde_json::to_value(&result.session).unwrap()).unwrap();
        if !result.next.is_continue() {
            return result;
        }
    }
    panic!("Background refusal did not settle within ten owning steps");
}

#[tokio::test]
async fn refusal_finishes_while_unrelated_background_work_remains_pending() {
    for executor_pending in [false, true] {
        let mut f = Fixture::new(&format!("eve3762-background-{executor_pending}"), true);
        f.gate(&["gateA"]).await;
        if !executor_pending {
            f.session = super::super::record_background_task(f.session.clone(), "unrelated-report");
        }
        let pending_before = serde_json::to_value(f.pending()).unwrap();
        let background_before =
            adam_tasks::get_background_workflow_tool_runs(f.session.state.as_ref()).unwrap();
        f.answer("The report is still running.");
        f.collector.clear();
        let ordinary_model_before = f.model.calls();
        let ordinary = drive_with_background(
            &mut f,
            Some(user_input("What is the report status?")),
            executor_pending,
        )
        .await;
        assert_answer(&ordinary, "The report is still running.");
        assert_eq!(f.model.calls(), ordinary_model_before + 1);
        assert_eq!(events_of(&f.collector, "session.waiting").len(), 1);
        let model_before = f.model.calls();
        f.collector.clear();
        let response = f.response("gateA", "approve");
        let result = drive_with_background(&mut f, Some(response), executor_pending).await;
        assert!(result.next.is_park());
        assert_eq!(f.model.calls(), model_before);
        assert!(f.executions.lock().is_empty());
        assert_eq!(serde_json::to_value(f.pending()).unwrap(), pending_before);
        assert_eq!(
            adam_tasks::get_background_workflow_tool_runs(f.session.state.as_ref()).unwrap(),
            background_before
        );
        let lifecycle: Vec<_> = f
            .collector
            .types()
            .into_iter()
            .filter(|kind| {
                matches!(
                    *kind,
                    "approval.candidate"
                        | "session.waiting"
                        | "turn.started"
                        | "input.resolved"
                        | "approval.settled"
                        | "action.result"
                )
            })
            .collect();
        assert_eq!(
            lifecycle,
            vec![
                "approval.candidate",
                "approval.candidate",
                "session.waiting"
            ]
        );
        assert_eq!(f.authorizations.lock().len(), 1);
    }
}

struct ResponseExpiryClock(StdArc<std::sync::atomic::AtomicU64>);

impl crate::types::HarnessClock for ResponseExpiryClock {
    fn now_ms(&self) -> u64 {
        self.0.load(std::sync::atomic::Ordering::SeqCst)
    }
    fn sleep(&self, ms: u64) -> adam_definitions::BoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep(std::time::Duration::from_millis(ms)))
    }
    fn random_unit(&self) -> f64 {
        0.5
    }
}

#[tokio::test]
async fn expired_response_candidate_retries_the_same_request_after_checkpoint_reload() {
    for decision in ["approve", "cancel"] {
        let mut f = Fixture::new(&format!("eve3762-expired-retry-{decision}"), true);
        let now = StdArc::new(std::sync::atomic::AtomicU64::new(
            f.harness.config().clock.now_ms(),
        ));
        let mut config = f.harness.config().clone();
        config.clock = Arc::new(ResponseExpiryClock(now.clone()));
        f.harness = ToolLoopHarness::new(config);
        f.gate(&["gateA"]).await;
        let original = serde_json::to_value(f.pending()).unwrap();
        let response = f.response("gateA", "approve");
        let model_before = f.model.calls();
        f.collector.clear();
        assert!(
            f.step_as(Some(response), Some(actor("wrong")))
                .await
                .next
                .is_continue()
        );
        let active =
            get_approval_audit_state(f.session.state.as_ref()).active_candidates[0].clone();
        assert!(
            f.authorizations.lock().is_empty(),
            "ingestion commits before policy"
        );
        now.store(active.expires_at + 1, std::sync::atomic::Ordering::SeqCst);
        assert!(f.drive(None).await.next.is_park());
        let audit = get_approval_audit_state(f.session.state.as_ref());
        assert_eq!(audit.candidate_history.len(), 1);
        assert_eq!(
            audit.candidate_history[0].status,
            ApprovalCandidateStatus::TimedOut
        );
        assert_eq!(audit.candidate_history[0].candidate_id, active.candidate_id);
        assert!(audit.settlements.is_empty());
        assert!(
            f.authorizations.lock().is_empty(),
            "expired candidate cannot run policy"
        );
        assert_eq!(f.model.calls(), model_before);
        assert!(f.executions.lock().is_empty());
        assert_eq!(serde_json::to_value(f.pending()).unwrap(), original);
        assert_eq!(events_of(&f.collector, "session.waiting").len(), 1);
        assert!(events_of(&f.collector, "turn.started").is_empty());
        assert!(events_of(&f.collector, "approval.settled").is_empty());
        assert!(events_of(&f.collector, "input.resolved").is_empty());
        let checkpoint = serde_json::to_value(&f.session).unwrap();
        f.session = serde_json::from_value(checkpoint.clone()).unwrap();
        f.harness = ToolLoopHarness::new(f.harness.config().clone());
        assert_eq!(serde_json::to_value(&f.session).unwrap(), checkpoint);
        f.collector.clear();
        f.answer("Expired response was retried.");
        let response = f.response("gateA", decision);
        let result = f.drive_as(Some(response), Some(actor("allowed"))).await;
        assert_answer(&result, "Expired response was retried.");
        let audit = get_approval_audit_state(f.session.state.as_ref());
        assert_eq!(audit.settlements.len(), 1);
        assert_eq!(
            audit.settlements[0].request_id,
            original[0]["requestId"].as_str().unwrap()
        );
        assert_eq!(
            audit.settlements[0].outcome,
            if decision == "approve" {
                crate::approval_candidates::ApprovalSettlementOutcome::Allowed
            } else {
                crate::approval_candidates::ApprovalSettlementOutcome::Cancelled
            }
        );
        assert_eq!(f.authorizations.lock().len(), 1);
        assert_eq!(
            *f.executions.lock(),
            if decision == "approve" {
                vec!["gateA".to_string()]
            } else {
                Vec::new()
            }
        );
        assert!(f.pending().is_empty());
        assert_eq!(events_of(&f.collector, "approval.settled").len(), 1);
        assert_eq!(events_of(&f.collector, "input.resolved").len(), 1);
    }
}
