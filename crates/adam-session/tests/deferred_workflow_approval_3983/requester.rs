//! Durable workflow requester authority and fresh dispatch policy after another caller answers.
use super::*;
use adam_definitions::approval::ApprovalResponseDecision;
use adam_protocol::{AttributedInputResponse, SessionAuthContext};
use std::sync::atomic::{AtomicBool, Ordering};

fn bob() -> SessionAuthContext {
    let mut auth = actor();
    auth.principal_id = "bob".into();
    auth
}
async fn step_as_bob(f: &mut Fixture, input: Option<StepInput>) {
    let context = context(&f.session.session_id);
    {
        use adam_context::ContextReaderExt;
        let mut context = context.lock();
        context.set(&AUTH_KEY, Some(bob()));
        let mut session = context.get(&SESSION_KEY).unwrap().clone();
        session.auth.current = Some(bob());
        context.set_virtual_context(&SESSION_KEY, session);
    }
    let config = f.config(context.clone());
    let harness = ToolLoopHarness::new(config);
    let mut result =
        adam_context::scoped(context.clone(), harness.run_step(f.session.clone(), input))
            .await
            .unwrap();
    for _ in 0..8 {
        if !result.next.is_continue() {
            f.session = result.session;
            return;
        }
        result = adam_context::scoped(context.clone(), harness.run_step(result.session, None))
            .await
            .unwrap();
    }
    panic!("bounded Bob workflow drive");
}
fn answer_as_bob(f: &Fixture) -> StepInput {
    StepInput {
        attributed_input_responses: Some(
            f.answer(&[("deploy", "approve"), ("sibling", "approve")])
                .input_responses
                .unwrap()
                .into_iter()
                .map(|response| AttributedInputResponse {
                    auth: Some(bob()),
                    source_delivery_id: None,
                    response,
                })
                .collect(),
        ),
        ..Default::default()
    }
}
#[tokio::test]
async fn approved_workflow_cold_admission_uses_requester_and_current_request_policy_before_any_dispatch()
 {
    for deny in [false, true] {
        let changed = Arc::new(AtomicBool::new(false));
        let observations = Arc::new(Mutex::new(Vec::new()));
        let mut f = Fixture::new(
            if deny {
                "requester-denied"
            } else {
                "requester-allowed"
            },
            &[("deploy", None), ("sibling", None)],
            false,
        )
        .await;
        for name in ["deploy", "sibling"] {
            let changed = changed.clone();
            let observations = observations.clone();
            f.tools.get_mut(name).unwrap().approval = Some(Approval::Configured {
                request: Arc::new(move |ctx| {
                    let changed = changed.clone();
                    let observations = observations.clone();
                    Box::pin(async move {
                        if adam_context::approval_recheck::is_approval_recheck() {
                            observations.lock().unwrap().push((
                                name.to_string(),
                                ctx.session.session().auth.current.clone(),
                                ctx.session.session().turn.clone(),
                            ));
                            if deny && name == "deploy" && changed.load(Ordering::SeqCst) {
                                return Ok(ApprovalStatus::Denied {
                                    reason: Some("Deployment policy changed".into()),
                                });
                            }
                        }
                        Ok(ApprovalStatus::UserApproval)
                    })
                }),
                response: Some(Arc::new(|ctx| {
                    assert_eq!(ctx.request.principal, Some(actor()));
                    assert_eq!(ctx.responder, bob());
                    Box::pin(async { Ok(ApprovalResponseDecision::Allowed) })
                })),
            });
            let effects = f.world.effects.clone();
            let workflow = f.tools[name].workflow_id.clone().unwrap();
            register_workflow(
                workflow,
                Arc::new(move |_, ctx| {
                    let effects = effects.clone();
                    Box::pin(async move {
                        assert_eq!(ctx.session().auth.current, Some(actor()));
                        effects.lock().unwrap().push(name.into());
                        Ok(ToolOutcome::Value(
                            json!({"requester":ctx.session().auth.current}),
                        ))
                    })
                }),
            );
        }
        f.begin().await;
        let origin = get_pending_input_batches(f.session.state.as_ref())[0]
            .event
            .clone()
            .unwrap();
        f.reopen().await;
        changed.store(true, Ordering::SeqCst);
        let answer = answer_as_bob(&f);
        step_as_bob(&mut f, Some(answer)).await;
        assert!(
            get_pending_input_batches(f.session.state.as_ref()).is_empty(),
            "pending={:?} audit={:?}",
            get_pending_input_batches(f.session.state.as_ref())
                .iter()
                .flat_map(|b| b.requests.iter().map(|r| &r.request_id))
                .collect::<Vec<_>>(),
            adam_harness::approval_candidates::get_approval_audit_state(f.session.state.as_ref())
        );
        let seen = observations.lock().unwrap().clone();
        assert_eq!(seen.len(), 2);
        assert!(seen.iter().all(|(_, auth, turn)| *auth == Some(actor())
            && turn.id == origin.turn_id
            && turn.sequence == origin.sequence));
        f.reopen().await; // Retained requester must also survive the approval-to-admission checkpoint.
        // Feed a deliberately foreign durable receiver into the actual native dispatcher.
        let mut serialized =
            adam_context::serialize_context(&context(&f.session.session_id).lock()).unwrap();
        serialized.insert(AUTH_KEY.name().into(), json!(bob()));
        let state=f.world.run("workflow//3983-fixture//dispatch",json!({"state":create_durable_session_state(&f.session),"context":serialized,"owner":f.world.owner})).await;
        let state: DurableSessionState = serde_json::from_value(state).unwrap();
        f.session = hydrate_durable_session(
            &read_durable_session(&state).unwrap(),
            &turn_agent(&f.names),
            None,
        )
        .unwrap();
        assert_eq!(f.world.admissions("deploy").await, usize::from(!deny));
        assert_eq!(f.world.bodies("deploy"), usize::from(!deny));
        assert_eq!(f.world.admissions("sibling").await, 1);
        assert_eq!(f.world.bodies("sibling"), 1);
        let result = f.world.outcomes().await;
        step_as_bob(
            &mut f,
            Some(StepInput {
                runtime_action_results: Some(result),
                ..Default::default()
            }),
        )
        .await;
        for _ in 0..3 {
            step_as_bob(&mut f, None).await;
        }
        assert_eq!(results(&f.session, "deploy").len(), 1);
        assert_eq!(results(&f.session, "sibling").len(), 1);
        if deny {
            assert_eq!(
                results(&f.session, "deploy")[0]["output"]["type"],
                "execution-denied"
            );
        }
        step_as_bob(&mut f, Some(message("Healthy Bob input"))).await;
        assert_eq!(f.world.bodies("sibling"), 1);
    }
}
