use super::*;
use crate::BoxFuture;
use crate::approval::{Approval, approval_evaluation};
use crate::context::{SessionAuth, SessionContext, SessionInfo};
use crate::sandbox::RuntimeSandboxSession;
use crate::skill::SkillHandle;
use adam_protocol::{SessionAuthContext, SessionTurn};
use serde_json::json;

struct Session(SessionInfo);
impl SessionContext for Session {
    fn session(&self) -> &SessionInfo {
        &self.0
    }
    fn get_sandbox(&self) -> BoxFuture<'_, Result<Arc<dyn RuntimeSandboxSession>, BoxError>> {
        Box::pin(async { Err("no sandbox in approval evaluation test".into()) })
    }
    fn get_skill(&self, _: &str) -> Result<Box<dyn SkillHandle>, BoxError> {
        Err("no skill in approval evaluation test".into())
    }
}

fn context(caller: &str, resource: &str) -> ApprovalContext {
    ApprovalContext {
        session: Arc::new(Session(SessionInfo {
            id: "session".into(),
            auth: SessionAuth {
                current: Some(SessionAuthContext {
                    attributes: Default::default(),
                    authenticator: "oidc".into(),
                    issuer: Some("https://issuer.test".into()),
                    principal_id: caller.into(),
                    principal_type: "user".into(),
                    subject: None,
                }),
                initiator: None,
            },
            turn: SessionTurn {
                id: "turn".into(),
                sequence: 1,
            },
            parent: None,
        })),
        abort: Default::default(),
        approved_tools: Default::default(),
        evaluation: None,
        call_id: "call".into(),
        tool_input: Some(json!({"resource":resource})),
        tool_name: "connection_execute".into(),
    }
}

fn scoped_policy() -> ApprovalPolicy {
    Arc::new(|mut context| {
        Box::pin(async move {
            // A framework connection wrapper delegates to the policy for the resolved tool.
            context.tool_name = "issues__delete".into();
            context.evaluation = approval_evaluation(&context);
            let evaluation = context.evaluation.as_ref().unwrap();
            let key = context.tool_input.as_ref().unwrap()["resource"]
                .as_str()
                .unwrap();
            let remembered = evaluation.read(key);
            Ok(
                if !remembered.pending
                    && remembered
                        .entry
                        .is_some_and(|entry| entry.outcome == RememberedApprovalOutcome::Accepted)
                {
                    ApprovalStatus::Approved { reason: None }
                } else {
                    evaluation.ask(RememberRequest {
                        key: key.into(),
                        state: Some(json!({"target":key})),
                    })
                },
            )
        })
    })
}

#[test]
fn consent_is_scoped_to_resolved_tool_requester_and_resource() {
    futures::executor::block_on(async {
        let policy = scoped_policy();
        let first = evaluate_approval(
            &policy,
            context("alice", "one"),
            ApprovalMemory::default(),
            false,
        )
        .await
        .unwrap();
        assert_eq!(first.status, ApprovalStatus::UserApproval);
        let remember = first.remember.unwrap();
        assert!(remember.key.contains("issues__delete"));
        assert!(!remember.key.contains("connection_execute"));
        let mut memory = ApprovalMemory::default();
        memory.remembered.insert(
            remember.key.clone(),
            RememberedApproval {
                request_id: "approval-1".into(),
                outcome: RememberedApprovalOutcome::Accepted,
                state: remember.state.clone(),
            },
        );
        assert_eq!(
            evaluate_approval(&policy, context("alice", "one"), memory.clone(), false)
                .await
                .unwrap()
                .status,
            ApprovalStatus::Approved { reason: None }
        );
        for context in [context("bob", "one"), context("alice", "two")] {
            assert_eq!(
                evaluate_approval(&policy, context, memory.clone(), false)
                    .await
                    .unwrap()
                    .status,
                ApprovalStatus::UserApproval
            );
        }
        let other_tool: ApprovalPolicy = Arc::new(|context| {
            Box::pin(async move {
                let read = approval_evaluation(&context).unwrap().read("one");
                assert!(read.entry.is_none());
                Ok(ApprovalStatus::UserApproval)
            })
        });
        evaluate_approval(&other_tool, context("alice", "one"), memory.clone(), false)
            .await
            .unwrap();
        memory.pending.insert(remember.key);
        let pending = evaluate_approval(&policy, context("alice", "one"), memory, false)
            .await
            .unwrap();
        assert_eq!(pending.status, ApprovalStatus::UserApproval);
        assert_eq!(
            pending.remember.unwrap().state,
            Some(json!({"target":"one"}))
        );
    });
}

#[test]
fn only_the_exact_issued_and_returned_request_is_remembered() {
    futures::executor::block_on(async {
        let cached = Arc::new(Mutex::new(None));
        let cache = cached.clone();
        let policy: ApprovalPolicy = Arc::new(move |context| {
            let cache = cache.clone();
            Box::pin(async move {
                let mut cached = cache.lock().unwrap();
                if let Some(previous) = cached.clone() {
                    return Ok(previous);
                }
                let asked = approval_evaluation(&context).unwrap().ask(RememberRequest {
                    key: "scope".into(),
                    state: None,
                });
                *cached = Some(asked.clone());
                Ok(asked)
            })
        });
        assert!(
            evaluate_approval(
                &policy,
                context("alice", "one"),
                ApprovalMemory::default(),
                false
            )
            .await
            .unwrap()
            .remember
            .is_some()
        );
        assert!(
            evaluate_approval(
                &policy,
                context("alice", "one"),
                ApprovalMemory::default(),
                false
            )
            .await
            .unwrap()
            .remember
            .is_none()
        );
        let discards: ApprovalPolicy = Arc::new(|context| {
            Box::pin(async move {
                let _discarded = approval_evaluation(&context).unwrap().ask(RememberRequest {
                    key: "scope".into(),
                    state: None,
                });
                Ok(ApprovalStatus::UserApproval)
            })
        });
        assert!(
            evaluate_approval(
                &discards,
                context("alice", "one"),
                ApprovalMemory::default(),
                false
            )
            .await
            .unwrap()
            .remember
            .is_none()
        );
        let recheck = evaluate_approval(
            &scoped_policy(),
            context("alice", "one"),
            ApprovalMemory::default(),
            true,
        )
        .await
        .unwrap();
        assert_eq!(recheck.status, ApprovalStatus::NotApplicable);
        assert!(recheck.remember.is_none());
        let issued = cached.lock().unwrap().clone().unwrap();
        assert!(serde_json::to_value(issued).is_err());
        assert!(
            ApprovalStatus::from_loose(&json!({"type":"user-approval-with-memory","key":"scope"}))
                .is_none()
        );
    });
}

#[test]
fn once_ignores_legacy_name_grants_without_evaluation_provenance() {
    futures::executor::block_on(async {
        let approval = Approval::once();
        let mut context = context("alice", "one");
        context.approved_tools.insert(context.tool_name.clone());
        assert_eq!(
            approval.request_policy()(context).await.unwrap(),
            ApprovalStatus::UserApproval
        );
    });
}

#[test]
fn recheck_does_not_issue_consent_for_a_changed_key_or_bypass_an_independent_initial_prompt() {
    futures::executor::block_on(async {
        let policy = scoped_policy();
        let original = evaluate_approval(
            &policy,
            context("alice", "one"),
            ApprovalMemory::default(),
            false,
        )
        .await
        .unwrap()
        .remember
        .unwrap();
        let mut memory = ApprovalMemory::default();
        memory.remembered.insert(
            original.key.clone(),
            RememberedApproval {
                outcome: RememberedApprovalOutcome::Accepted,
                request_id: "accepted-original-call".into(),
                state: None,
            },
        );
        memory.pending.insert(original.key);
        // The already accepted original call may continue, but issues no new remembered grant.
        let recheck = evaluate_approval(&policy, context("alice", "one"), memory.clone(), true)
            .await
            .unwrap();
        assert_eq!(recheck.status, ApprovalStatus::NotApplicable);
        assert!(recheck.remember.is_none());
        assert_eq!(
            evaluate_approval(&policy, context("alice", "one"), memory.clone(), false)
                .await
                .unwrap()
                .status,
            ApprovalStatus::UserApproval
        );
        let changed = evaluate_approval(&policy, context("alice", "two"), memory.clone(), true)
            .await
            .unwrap();
        assert!(changed.remember.is_none());
        assert_eq!(
            evaluate_approval(&policy, context("alice", "two"), memory, false)
                .await
                .unwrap()
                .status,
            ApprovalStatus::UserApproval
        );
    });
}

#[test]
fn agent_and_entry_composition_keeps_only_the_winning_ask_and_response_authorizer() {
    use crate::approval::{ApprovalResponseDecision, ApprovalResponsePolicy, with_agent_approval};
    futures::executor::block_on(async {
        let ask = |key: &'static str| -> ApprovalPolicy {
            Arc::new(move |context| {
                Box::pin(async move {
                    Ok(approval_evaluation(&context).unwrap().ask(RememberRequest {
                        key: key.into(),
                        state: None,
                    }))
                })
            })
        };
        let response: ApprovalResponsePolicy =
            Arc::new(|_| Box::pin(async { Ok(ApprovalResponseDecision::Allowed) }));
        let root = ask("root");
        for own_asks in [false, true] {
            let own = Approval::Configured {
                request: if own_asks {
                    ask("entry")
                } else {
                    Approval::never().request_policy().clone()
                },
                response: Some(response.clone()),
            };
            let composed = with_agent_approval(Some(&root), Some(&own)).unwrap();
            assert!(Arc::ptr_eq(composed.response_policy().unwrap(), &response));
            let evaluated = evaluate_approval(
                composed.request_policy(),
                context("alice", "resource"),
                ApprovalMemory::default(),
                false,
            )
            .await
            .unwrap();
            assert_eq!(evaluated.status, ApprovalStatus::UserApproval);
            let remembered = evaluated.remember.unwrap();
            assert!(
                remembered.key.ends_with(if own_asks {
                    ",\"entry\"]"
                } else {
                    ",\"root\"]"
                }),
                "{}",
                remembered.key
            );
        }
        let deny: ApprovalPolicy = Arc::new(|_| {
            Box::pin(async {
                Ok(ApprovalStatus::Denied {
                    reason: Some("agent denied".into()),
                })
            })
        });
        let unreachable = Approval::Policy(Arc::new(|_| {
            panic!("entry policy must not run after an agent denial")
        }));
        let composed = with_agent_approval(Some(&deny), Some(&unreachable)).unwrap();
        assert_eq!(
            composed.request_policy()(context("alice", "resource"))
                .await
                .unwrap(),
            ApprovalStatus::Denied {
                reason: Some("agent denied".into())
            }
        );
        let composed = with_agent_approval(
            Some(&Approval::never().request_policy().clone()),
            Some(&Approval::always()),
        )
        .unwrap();
        assert_eq!(
            composed.request_policy()(context("alice", "resource"))
                .await
                .unwrap(),
            ApprovalStatus::UserApproval
        );
    });
}
