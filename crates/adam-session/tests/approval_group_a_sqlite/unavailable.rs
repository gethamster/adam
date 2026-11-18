//! Definite unavailability withdraws only its call; failed catalog restoration remains retryable.
use super::*;
use adam_context::ContextReaderExt;
use adam_harness::approval_candidates::ApprovalCandidateStatus;
use adam_protocol::{ModelMessage, ToolContentPart};
use serde_json::Value;

type Effects = Arc<Mutex<Vec<String>>>;
type Events = Arc<Mutex<Vec<Value>>>;

fn configured(effects: &Effects, events: &Events, policy: bool) -> ToolLoopHarnessConfig {
    let model = Arc::new(MockModel::respond(|request: MockModelRequest| {
        if !request.tool_results.is_empty() {
            assert_eq!(
                request.tool_results.len(),
                2,
                "both sibling calls settle before model continuation"
            );
            let valid = request
                .tool_results
                .iter()
                .find(|result| result.id == "call-valid")
                .unwrap();
            assert!(!valid.is_error);
            assert_eq!(valid.output, json!({"executed":"valid"}));
            let removed = request
                .tool_results
                .iter()
                .find(|result| result.id == "call-removed")
                .unwrap();
            if removed.is_error {
                assert!(
                    removed.output.to_string().contains("no longer available"),
                    "provider continuation sees the unavailable result"
                );
            } else {
                assert_eq!(removed.output, json!({"executed":"removed"}));
            }
            return MockModelResponse::from("Both calls settled.");
        }
        MockModelResponse {
            text: None,
            usage: None,
            tool_calls: ["removed", "valid"]
                .into_iter()
                .map(|name| MockModelToolCall {
                    name: name.into(),
                    input: Some(json!({})),
                    id: Some(format!("call-{name}")),
                })
                .collect(),
        }
    }));
    let resolve: ResolveModelFn = Arc::new(move |_, _| {
        let model = model.clone() as adam_model::SharedModel;
        Box::pin(async move { Ok(model) })
    });
    let mut tools = HarnessToolMap::new();
    for name in ["removed", "valid"] {
        let mut tool = HarnessToolDefinition::new(name, name, Default::default());
        tool.approval = Some(if policy {
            Approval::Configured {
                request: Approval::always().request_policy().clone(),
                response: Some(Arc::new(|_| {
                    Box::pin(async { Ok(ApprovalResponseDecision::Allowed) })
                })),
            }
        } else {
            Approval::always()
        });
        let effects = effects.clone();
        tool.execute = Some(HarnessToolDefinition::execute_fn(move |_, _| {
            let effects = effects.clone();
            async move {
                effects.lock().unwrap().push(name.into());
                Ok(ToolOutcome::Value(json!({"executed":name})))
            }
        }));
        tools.insert(name.into(), tool);
    }
    let mut config = ToolLoopHarnessConfig::new(RunMode::Conversation, tools, resolve);
    let events = events.clone();
    config.handle_event = Some(Arc::new(move |event, _| {
        let events = events.clone();
        Box::pin(async move {
            events
                .lock()
                .unwrap()
                .push(serde_json::to_value(event).unwrap());
            Ok(())
        })
    }));
    config
}

async fn step(
    harness: &ToolLoopHarness,
    session: HarnessSession,
    input: Option<StepInput>,
    caller: &str,
) -> adam_harness::StepResult {
    adam_context::scoped(
        context(&session.session_id, Some(actor(caller)), "approval-origin"),
        harness.run_step(session, input),
    )
    .await
    .unwrap()
}
async fn drive(
    harness: &ToolLoopHarness,
    session: HarnessSession,
    input: Option<StepInput>,
    caller: &str,
) -> HarnessSession {
    let mut result = step(harness, session, input, caller).await;
    for _ in 0..10 {
        if !result.next.is_continue() {
            return result.session;
        }
        result = step(harness, result.session, None, caller).await;
    }
    panic!("approval settlement failed to reach a durable boundary");
}
async fn parked(config: &ToolLoopHarnessConfig) -> HarnessSession {
    let session = create_session(
        &CreateSessionInput {
            continuation_token: "unavailable-approval".into(),
            session_id: "unavailable-approval".into(),
            ..Default::default()
        },
        &turn_agent(),
    )
    .unwrap();
    let session = drive(
        &ToolLoopHarness::new(config.clone()),
        session,
        Some(StepInput {
            message: Some("Prepare both actions".into()),
            ..Default::default()
        }),
        "alice",
    )
    .await;
    assert_eq!(requests(&session).len(), 2);
    checkpoint_and_reopen(session).await
}
fn requests(session: &HarnessSession) -> Vec<adam_protocol::InputRequest> {
    get_pending_input_batches(session.state.as_ref())
        .into_iter()
        .flat_map(|batch| batch.requests)
        .collect()
}
fn answers(session: &HarnessSession, names: &[&str], caller: &str) -> StepInput {
    StepInput {
        attributed_input_responses: Some(
            names
                .iter()
                .map(|name| {
                    let request = requests(session)
                        .into_iter()
                        .find(|request| request.action.tool_name == *name)
                        .unwrap();
                    AttributedInputResponse {
                        source_delivery_id: None,
                        auth: Some(actor(caller)),
                        response: InputResponse {
                            request_id: request.request_id,
                            option_id: Some("approve".into()),
                            text: None,
                        },
                    }
                })
                .collect(),
        ),
        ..Default::default()
    }
}
fn results<'a>(
    session: &'a HarnessSession,
    call_id: &str,
) -> Vec<&'a adam_protocol::ToolResultOutput> {
    session
        .history
        .iter()
        .filter_map(|message| match message {
            ModelMessage::Tool { content, .. } => Some(content),
            _ => None,
        })
        .flatten()
        .filter_map(|part| match part {
            ToolContentPart::ToolResult {
                tool_call_id,
                output,
                ..
            } if tool_call_id == call_id => Some(output),
            _ => None,
        })
        .collect()
}
fn unavailable_events(events: &Events) -> usize {
    events
        .lock()
        .unwrap()
        .iter()
        .filter(|event| {
            event["type"] == "action.result" && event.to_string().contains("TOOL_UNAVAILABLE")
        })
        .count()
}

#[tokio::test]
async fn unavailable_approval_withdraws_one_request_and_competitors_then_runs_sibling_after_sqlite_reopen()
 {
    let effects = Effects::default();
    let events = Events::default();
    let config = configured(&effects, &events, true);
    let session = parked(&config).await;
    let mut input = answers(&session, &["removed"], "alice");
    let stale_answer = input.clone();
    input.attributed_input_responses.as_mut().unwrap().extend(
        answers(&session, &["removed"], "bob")
            .attributed_input_responses
            .unwrap(),
    );
    let candidate = step(
        &ToolLoopHarness::new(config.clone()),
        session,
        Some(input),
        "alice",
    )
    .await;
    assert_eq!(
        get_approval_audit_state(candidate.session.state.as_ref())
            .active_candidates
            .len(),
        2
    );
    // A competing response owns a sign-in attempt. Unavailability must retire that attempt too.
    let competitor =
        get_approval_audit_state(candidate.session.state.as_ref()).active_candidates[1].clone();
    let challenge: adam_definitions::authorization::AuthorizationChallenge = serde_json::from_value(json!({
        "attemptId":"gone-attempt","candidateId":competitor.candidate_id,"name":"gone-connection",
        "principal":{"type":"user","id":"bob"},"challenge":{"url":"https://fixture.invalid/authorize"},
        "hookUrl":"https://fixture.invalid/callback"
    })).unwrap();
    let state = adam_harness::approval_candidates::mark_approval_candidate_authorization_required(
        vec![challenge.clone()],
        &competitor.candidate_id,
        None,
        candidate.session.state.as_ref(),
    );
    let session = candidate.session.with_state(Some(
        adam_harness::authorization::set_pending_authorization(state.as_ref(), &[challenge]),
    ));
    let session = checkpoint_and_reopen(session).await;
    let expected_origin = get_pending_input_batches(session.state.as_ref())[0]
        .event
        .clone()
        .unwrap();
    let restored_origins = Arc::new(Mutex::new(Vec::new()));
    let observed_origins = restored_origins.clone();
    let mut removed = config.clone();
    removed.tools.remove("removed");
    removed.resolve_step_dynamic_tools = Some(Arc::new(move |input| {
        let origins = observed_origins.clone();
        Box::pin(async move {
            origins.lock().unwrap().push((
                input.event.turn_id,
                input.ctx.lock().get(&AUTH_KEY).cloned().flatten(),
            ));
            Ok(())
        })
    }));
    let harness = ToolLoopHarness::new(removed);
    let session = drive(&harness, session, None, "alice").await;
    assert_eq!(
        requests(&session)
            .iter()
            .map(|request| request.action.tool_name.as_str())
            .collect::<Vec<_>>(),
        ["valid"]
    );
    assert!(effects.lock().unwrap().is_empty());
    assert_eq!(unavailable_events(&events), 1);
    assert_eq!(
        restored_origins.lock().unwrap()[0],
        (expected_origin.turn_id, Some(actor("alice"))),
        "definite absence comes from the requester's origin, not a response catalog"
    );
    assert!(
        adam_harness::authorization::get_pending_authorization(session.state.as_ref()).is_none()
    );
    assert_eq!(
        events
            .lock()
            .unwrap()
            .iter()
            .filter(|event| event["type"] == "authorization.completed"
                && event["data"]["attemptId"] == "gone-attempt")
            .count(),
        1
    );
    let audit = get_approval_audit_state(session.state.as_ref());
    assert!(audit.active_candidates.is_empty());
    assert!(
        audit.settlements.is_empty(),
        "withdrawal is not human consent"
    );
    assert_eq!(
        audit
            .candidate_history
            .iter()
            .map(|candidate| candidate.status)
            .collect::<Vec<_>>(),
        [
            ApprovalCandidateStatus::Failed,
            ApprovalCandidateStatus::Stale
        ]
    );
    let session = checkpoint_and_reopen(session).await;
    let input = answers(&session, &["valid"], "alice");
    let session = drive(&harness, session, Some(input), "alice").await;
    assert!(requests(&session).is_empty());
    assert_eq!(effects.lock().unwrap().as_slice(), ["valid"]);
    let failed = results(&session, "call-removed");
    assert_eq!(failed.len(), 1);
    assert!(
        serde_json::to_string(failed[0])
            .unwrap()
            .contains("no longer available")
    );
    assert_eq!(results(&session, "call-valid").len(), 1);
    let session = checkpoint_and_reopen(session).await;
    let session = drive(
        &harness,
        session,
        Some(StepInput {
            message: Some("Next message".into()),
            ..Default::default()
        }),
        "alice",
    )
    .await;
    let session = drive(&harness, session, Some(stale_answer), "alice").await;
    assert_eq!(results(&session, "call-removed").len(), 1);
    assert_eq!(unavailable_events(&events), 1);
    assert_eq!(effects.lock().unwrap().as_slice(), ["valid"]);
}

#[tokio::test]
async fn foreign_empty_catalog_and_transient_resolver_failure_do_not_withdraw_requester_tools() {
    for foreign in [true, false] {
        let effects = Effects::default();
        let events = Events::default();
        let original = configured(&effects, &events, true);
        let session = parked(&original).await;
        let mut unavailable = original.clone();
        let caller = if foreign { "bob" } else { "alice" };
        if foreign {
            unavailable.tools.clear();
            unavailable.resolve_step_dynamic_tools = Some(Arc::new(|input| {
                Box::pin(async move {
                    assert_eq!(
                        input.ctx.lock().get(&AUTH_KEY).cloned().flatten(),
                        Some(actor("bob"))
                    );
                    Ok(())
                })
            }));
        } else {
            unavailable.resolve_step_dynamic_tools = Some(Arc::new(|_| {
                Box::pin(async {
                    Err(adam_harness::HarnessError::message(
                        "temporary resolver infrastructure failure",
                    ))
                })
            }));
        }
        let input = answers(&session, &["removed"], caller);
        let session = drive(
            &ToolLoopHarness::new(unavailable),
            session,
            Some(input),
            caller,
        )
        .await;
        assert_eq!(
            requests(&session).len(),
            2,
            "absence in an unrelated or failed catalog is not authoritative"
        );
        assert_eq!(unavailable_events(&events), 0);
        assert!(effects.lock().unwrap().is_empty());
        let session = checkpoint_and_reopen(session).await;
        let input = answers(&session, &["removed", "valid"], "alice");
        let session = drive(
            &ToolLoopHarness::new(original),
            session,
            Some(input),
            "alice",
        )
        .await;
        assert!(requests(&session).is_empty());
        let mut executed = effects.lock().unwrap().clone();
        executed.sort();
        assert_eq!(executed, ["removed", "valid"]);
        assert_eq!(unavailable_events(&events), 0);
    }
}

#[tokio::test]
async fn unavailable_approved_resume_always_reports_missing_definition_or_executor_once() {
    for missing_definition in [true, false] {
        let effects = Effects::default();
        let events = Events::default();
        let config = configured(&effects, &events, false);
        let session = parked(&config).await;
        let mut absent = config.clone();
        if missing_definition {
            absent.tools.remove("removed");
        } else {
            absent.tools.get_mut("removed").unwrap().execute = None;
        }
        let input = answers(&session, &["removed", "valid"], "alice");
        let session = drive(&ToolLoopHarness::new(absent), session, Some(input), "alice").await;
        assert!(requests(&session).is_empty());
        assert_eq!(effects.lock().unwrap().as_slice(), ["valid"]);
        assert_eq!(results(&session, "call-removed").len(), 1);
        assert!(
            serde_json::to_string(results(&session, "call-removed")[0])
                .unwrap()
                .contains("no longer available")
        );
        assert_eq!(results(&session, "call-valid").len(), 1);
        assert_eq!(
            events
                .lock()
                .unwrap()
                .iter()
                .filter(|event| event["type"] == "action.result"
                    && event["data"]["result"]["callId"] == "call-removed")
                .count(),
            1
        );
    }
}

struct PendingNativeCompletion;
impl adam_harness::inline_completion::InlineCompletionJournal for PendingNativeCompletion {
    fn begin(
        &self,
        _: adam_harness::inline_completion::InlineCompletionCall,
    ) -> adam_definitions::BoxFuture<
        '_,
        adam_harness::HarnessResult<Arc<dyn adam_definitions::tool::ToolCompletionLease>>,
    > {
        Box::pin(async {
            Err(adam_harness::HarnessError::boundary_hook(
                adam_harness::HarnessError::message("native completion unresolved"),
            ))
        })
    }
    fn check_admission(&self) -> adam_definitions::BoxFuture<'_, adam_harness::HarnessResult<()>> {
        Box::pin(async {
            Err(adam_harness::HarnessError::boundary_hook(
                adam_harness::HarnessError::message("native completion unresolved"),
            ))
        })
    }
}

#[tokio::test]
async fn unavailable_settlement_preserves_native_completion_and_cancellation_boundaries() {
    for case in [
        "journal",
        "resolver-boundary",
        "resolver-cancel",
        "resolver-invalid",
        "policy-boundary",
        "policy-cancel",
    ] {
        let effects = Effects::default();
        let events = Events::default();
        let original = configured(&effects, &events, true);
        let session = parked(&original).await;
        let input = answers(&session, &["removed"], "alice");
        let session = step(
            &ToolLoopHarness::new(original.clone()),
            session,
            Some(input),
            "alice",
        )
        .await
        .session;
        let session = checkpoint_and_reopen(session).await;
        let mut blocked = original;
        let ctx = context(&session.session_id, Some(actor("alice")), "approval-origin");
        if case == "journal" {
            blocked.tools.remove("removed");
            ctx.lock().set_virtual_context(
                &adam_harness::inline_completion::INLINE_COMPLETION_JOURNAL_KEY,
                Arc::new(PendingNativeCompletion)
                    as Arc<dyn adam_harness::inline_completion::InlineCompletionJournal>,
            );
        } else if case.starts_with("resolver") {
            blocked.resolve_step_dynamic_tools = Some(Arc::new(move |_| {
                Box::pin(async move {
                    Err(if case.ends_with("cancel") {
                        adam_harness::HarnessError::turn_cancelled()
                    } else if case.ends_with("invalid") {
                        adam_harness::HarnessError::type_error("invalid retained Inline definition")
                    } else {
                        adam_harness::HarnessError::boundary_hook(
                            adam_harness::HarnessError::message("native recovery unavailable"),
                        )
                    })
                })
            }));
        } else {
            blocked.tools.get_mut("removed").unwrap().approval = Some(Approval::Configured {
                request: Approval::always().request_policy().clone(),
                response: Some(Arc::new(move |_| {
                    Box::pin(async move {
                        let cause = if case.ends_with("cancel") {
                            adam_harness::HarnessError::turn_cancelled()
                        } else {
                            adam_harness::HarnessError::boundary_hook(
                                adam_harness::HarnessError::message(
                                    "native policy boundary unavailable",
                                ),
                            )
                        };
                        let wrapped =
                            adam_harness::HarnessError::Shape(adam_harness::error::ErrorShape {
                                message: "outer policy context".into(),
                                cause: Some(Box::new(cause)),
                                ..Default::default()
                            });
                        Err(Box::new(wrapped) as adam_definitions::BoxError)
                    })
                })),
            });
        }
        let result = adam_context::scoped(
            ctx,
            ToolLoopHarness::new(blocked).run_step(session.clone(), None),
        )
        .await;
        let error = result.expect_err("control boundary must escape ordinary approval settlement");
        if case.ends_with("cancel") {
            assert!(adam_harness::turn_cancellation::is_turn_cancellation(
                &error
            ));
        } else if case.ends_with("invalid") {
            assert!(matches!(error, adam_harness::HarnessError::Type(_)));
        } else {
            assert!(adam_harness::error::find_boundary_hook(&error).is_some());
        }
        assert_eq!(requests(&session).len(), 2);
        assert!(effects.lock().unwrap().is_empty());
        assert_eq!(unavailable_events(&events), 0);
    }
}
