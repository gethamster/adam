//! Eve #3928: response policies see the parked requester and verified responder separately.

use std::sync::{Arc, Mutex};

use adam_context::keys::{AUTH_KEY, SESSION_KEY, Session};
use adam_definitions::approval::{Approval, ApprovalResponseDecision};
use adam_harness::approval_candidates::get_approval_audit_state;
use adam_harness::approval_delivery_coordinator::coordinate_approval_delivery;
use adam_harness::execute_tool::HarnessToolDefinition;
use adam_harness::pending_input_batches::{
    PENDING_INPUT_BATCHES_KEY, append_pending_input_batch, pending_input_requester,
};
use adam_harness::types::{HarnessSession, HarnessToolMap};
use adam_protocol::{
    AttributedInputResponse, InputRequest, InputResponse, SessionAuth, SessionAuthContext,
    SessionTurn, StepInput,
};
use serde_json::json;

fn actor(id: &str) -> SessionAuthContext {
    serde_json::from_value(json!({
        "attributes": {"tenant": "policy-fixture", "roles": ["member", id]},
        "authenticator": "verified-fixture", "issuer": "https://issuer.test",
        "principalId": id, "principalType": "user", "subject": format!("subject-{id}")
    }))
    .unwrap()
}

fn request(id: &str) -> InputRequest {
    serde_json::from_value(json!({
        "action": {"callId": format!("call-{id}"), "input": {"request": id},
                   "kind": "tool-call", "toolName": "publish"},
        "allowFreeform": false, "display": "confirmation", "kind": "tool-approval",
        "options": [{"id": "approve", "label": "Approve"}],
        "prompt": "Approve publication", "requestId": id
    }))
    .unwrap()
}

fn park(session: &HarnessSession, id: &str, caller: Option<SessionAuthContext>) -> HarnessSession {
    let mut context = adam_context::ContextContainer::default();
    context.set(&AUTH_KEY, caller);
    adam_context::with_context(&adam_context::share(context), || {
        append_pending_input_batch(
            session,
            None,
            None,
            vec![request(id)],
            Some(vec![id.into()]),
            Vec::new(),
        )
    })
}

fn answer(id: &str, responder: &str) -> AttributedInputResponse {
    AttributedInputResponse {
        source_delivery_id: None,
        auth: Some(actor(responder)),
        response: InputResponse {
            request_id: id.into(),
            option_id: Some("approve".into()),
            text: None,
        },
    }
}

async fn authorize_after_recovery(
    session: &HarnessSession,
    responses: Vec<AttributedInputResponse>,
    tools: &HarnessToolMap,
) -> HarnessSession {
    let input = StepInput {
        attributed_input_responses: Some(responses),
        ..Default::default()
    };
    let ingested = coordinate_approval_delivery(1, session, Some(&input), tools)
        .await
        .unwrap();
    let cold: HarnessSession =
        serde_json::from_slice(&serde_json::to_vec(&ingested.session).unwrap()).unwrap();
    let mut context = adam_context::ContextContainer::default();
    context.set(&AUTH_KEY, Some(actor("later-caller")));
    context.set_virtual_context(
        &SESSION_KEY,
        Session {
            auth: SessionAuth {
                current: Some(actor("later-caller")),
                initiator: Some(actor("session-owner")),
            },
            parent: None,
            session_id: cold.session_id.clone(),
            turn: SessionTurn {
                id: "later-turn".into(),
                sequence: 2,
            },
        },
    );
    adam_context::scoped(
        adam_context::share(context),
        coordinate_approval_delivery(2, &cold, None, tools),
    )
    .await
    .unwrap()
    .session
}

#[tokio::test]
async fn policy_reads_the_original_principal_of_each_batch_not_the_later_caller() {
    let observed = Arc::new(Mutex::new(Vec::new()));
    let saved = Arc::clone(&observed);
    let mut tool = HarnessToolDefinition::new("publish", "Publish a change", Default::default());
    tool.approval = Some(Approval::Configured {
        request: Approval::always().request_policy().clone(),
        response: Some(Arc::new(move |ctx| {
            assert_eq!(ctx.session.initiator, Some(actor("session-owner")));
            assert_eq!(ctx.session.turn.id, "later-turn");
            assert_eq!(
                ctx.request.call_id,
                format!("call-{}", ctx.request.request_id)
            );
            assert_eq!(ctx.request.tool_name, "publish");
            saved.lock().unwrap().push((
                ctx.request.request_id,
                ctx.request.principal,
                ctx.responder,
            ));
            Box::pin(async { Ok(ApprovalResponseDecision::Allowed) })
        })),
    });
    let tools = HarnessToolMap::from_iter([("publish".into(), tool)]);
    let initial = HarnessSession {
        session_id: "requester-per-batch".into(),
        ..Default::default()
    };
    let first = park(&initial, "alice-request", Some(actor("alice")));
    let both = park(&first, "bob-request", Some(actor("bob")));
    let settled = authorize_after_recovery(
        &both,
        vec![
            answer("alice-request", "carol"),
            answer("bob-request", "dave"),
        ],
        &tools,
    )
    .await;

    assert_eq!(
        *observed.lock().unwrap(),
        vec![
            ("alice-request".into(), Some(actor("alice")), actor("carol")),
            ("bob-request".into(), Some(actor("bob")), actor("dave")),
        ]
    );
    assert_eq!(
        get_approval_audit_state(settled.state.as_ref())
            .settlements
            .len(),
        2
    );
}

#[tokio::test]
async fn policy_receives_no_principal_for_anonymous_unauthenticated_or_legacy_requests() {
    for kind in ["anonymous", "unauthenticated", "legacy"] {
        let observed = Arc::new(Mutex::new(Vec::new()));
        let saved = Arc::clone(&observed);
        let mut tool =
            HarnessToolDefinition::new("publish", "Publish a change", Default::default());
        tool.approval = Some(Approval::Configured {
            request: Approval::always().request_policy().clone(),
            response: Some(Arc::new(move |ctx| {
                saved
                    .lock()
                    .unwrap()
                    .push((ctx.request.principal, ctx.responder));
                Box::pin(async { Ok(ApprovalResponseDecision::Allowed) })
            })),
        });
        let tools = HarnessToolMap::from_iter([("publish".into(), tool)]);
        let session = HarnessSession {
            session_id: format!("requester-{kind}"),
            ..Default::default()
        };
        let pending = if kind == "legacy" {
            session.with_state_entry(
                PENDING_INPUT_BATCHES_KEY,
                json!([{
                    "requests": [request("request")], "responseMessages": [],
                    "responseAuthRequiredRequestIds": ["request"]
                }]),
            )
        } else {
            let auth = (kind == "anonymous").then(|| {
                serde_json::from_value(json!({
                    "attributes": {}, "authenticator": "none",
                    "principalId": "anonymous", "principalType": "anonymous"
                }))
                .unwrap()
            });
            park(&session, "request", auth)
        };
        let settled =
            authorize_after_recovery(&pending, vec![answer("request", "bob")], &tools).await;

        assert_eq!(
            *observed.lock().unwrap(),
            vec![(None, actor("bob"))],
            "{kind}"
        );
        assert_eq!(
            get_approval_audit_state(settled.state.as_ref())
                .settlements
                .len(),
            1
        );
    }
}

#[test]
fn requester_lookup_does_not_substitute_ambient_auth_for_an_unknown_or_legacy_request() {
    let legacy = HarnessSession::default().with_state_entry(
        PENDING_INPUT_BATCHES_KEY,
        json!([{"requests": [request("legacy")], "responseMessages": []}]),
    );
    let mut context = adam_context::ContextContainer::default();
    context.set(&AUTH_KEY, Some(actor("later-caller")));
    adam_context::with_context(&adam_context::share(context), || {
        assert_eq!(pending_input_requester(None, "unknown"), None);
        assert_eq!(
            pending_input_requester(legacy.state.as_ref(), "unknown"),
            None
        );
        assert_eq!(
            pending_input_requester(legacy.state.as_ref(), "legacy"),
            None
        );
    });
}

#[tokio::test(start_paused = true)]
async fn bounded_policy_timeout_keeps_the_original_request_pending_and_unsettled() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&calls);
    let mut tool = HarnessToolDefinition::new("publish", "Publish", Default::default());
    tool.approval = Some(Approval::Configured {
        request: Approval::always().request_policy().clone(),
        response: Some(Arc::new(move |ctx| {
            assert_eq!(ctx.request.principal, Some(actor("alice")));
            assert_eq!(ctx.responder, actor("bob"));
            seen.fetch_add(1, Ordering::SeqCst);
            Box::pin(std::future::pending())
        })),
    });
    let tools = HarnessToolMap::from_iter([("publish".into(), tool)]);
    let parked = park(&HarnessSession::default(), "timeout", Some(actor("alice")));
    let started = tokio::time::Instant::now();
    let finished = authorize_after_recovery(&parked, vec![answer("timeout", "bob")], &tools).await;
    assert!(started.elapsed() >= std::time::Duration::from_secs(10));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let audit = get_approval_audit_state(finished.state.as_ref());
    assert!(audit.active_candidates.is_empty());
    assert!(audit.settlements.is_empty());
    assert_eq!(audit.candidate_history.len(), 1);
    assert_eq!(
        audit.candidate_history[0].status,
        adam_harness::approval_candidates::ApprovalCandidateStatus::Failed
    );
    assert_eq!(
        pending_input_requester(finished.state.as_ref(), "timeout"),
        Some(actor("alice"))
    );
}

#[tokio::test]
async fn authorization_challenge_recovery_preserves_requester_responder_and_decision() {
    use adam_definitions::connection::{
        ConnectionAuthError, TokenResult, ToolAuthOptions, ToolAuthProvider,
    };
    use adam_harness::approval_candidates::ApprovalCandidateStatus;
    use adam_harness::approval_delivery_coordinator::ApprovalDeliveryKind;
    use adam_harness::authorization::{
        AuthorizationSignal, NamedAuthorizationResult, PENDING_AUTHORIZATION_RESULT_KEY,
        get_authorization_result,
    };
    use adam_harness::tool_auth::{
        TOOL_AUTHORIZATION_FACTORY_KEY, ToolAuthorization, ToolAuthorizationFactory,
    };

    struct RequiredCapability;
    impl ToolAuthorization for RequiredCapability {
        fn get_token(
            &self,
            _: ToolAuthProvider,
            _: Option<ToolAuthOptions>,
        ) -> adam_definitions::BoxFuture<'_, Result<TokenResult, ConnectionAuthError>> {
            Box::pin(async { Err(ConnectionAuthError::required("approval-provider")) })
        }
        fn require_auth(
            &self,
            _: ToolAuthProvider,
            _: Option<ToolAuthOptions>,
        ) -> ConnectionAuthError {
            ConnectionAuthError::required("approval-provider")
        }
        fn handle_error<'a>(
            &'a self,
            error: &adam_definitions::BoxError,
        ) -> adam_definitions::BoxFuture<'a, Option<AuthorizationSignal>> {
            let required = matches!(
                error.downcast_ref::<ConnectionAuthError>(),
                Some(ConnectionAuthError::Required(_))
            );
            Box::pin(async move {
                required.then(|| serde_json::from_value(json!({"challenges": [
                    {"name":"early", "hookUrl":"https://callback.test/early", "challenge":{"expiresAt":"1970-01-01T00:00:03Z"}},
                    {"name":"late", "hookUrl":"https://callback.test/late", "challenge":{"expiresAt":"1970-01-01T00:00:05Z"}},
                    {"name":"unbounded", "hookUrl":"https://callback.test/unbounded", "challenge":{}}
                ]})).unwrap())
            })
        }
    }
    type AuthorizationBindings = Arc<Mutex<Vec<(String, Option<SessionAuthContext>)>>>;
    struct RequiredFactory(AuthorizationBindings);
    impl ToolAuthorizationFactory for RequiredFactory {
        fn create(
            &self,
            scope: &str,
            responder: Option<SessionAuthContext>,
        ) -> Arc<dyn ToolAuthorization> {
            self.0.lock().unwrap().push((scope.into(), responder));
            Arc::new(RequiredCapability)
        }
        fn handle_authorization_error(
            &self,
            _: &adam_definitions::BoxError,
        ) -> adam_definitions::BoxFuture<'_, Option<AuthorizationSignal>> {
            panic!("the responder-bound capability must map its own Required error")
        }
    }
    fn context(
        factory: Arc<dyn ToolAuthorizationFactory>,
        completed: bool,
    ) -> adam_context::SharedContext {
        let mut ctx = adam_context::ContextContainer::default();
        ctx.set(&AUTH_KEY, Some(actor("later-caller")));
        ctx.set_virtual_context(
            &SESSION_KEY,
            Session {
                auth: SessionAuth {
                    current: Some(actor("later-caller")),
                    initiator: Some(actor("owner")),
                },
                parent: None,
                session_id: "challenge".into(),
                turn: SessionTurn {
                    id: "later".into(),
                    sequence: 2,
                },
            },
        );
        ctx.set(&TOOL_AUTHORIZATION_FACTORY_KEY, factory);
        if completed {
            let callbacks: Vec<NamedAuthorizationResult> = ["early", "late", "unbounded"].into_iter().map(|name| serde_json::from_value(json!({
                "name":name, "hookUrl":format!("https://callback.test/{name}"), "callback":{"method":"GET", "params":{"code":"fixture"}}
            })).unwrap()).collect();
            ctx.set(&PENDING_AUTHORIZATION_RESULT_KEY, callbacks);
        }
        adam_context::share(ctx)
    }
    for decision in ["approve", "cancel"] {
        let observed = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&observed);
        let mut tool = HarnessToolDefinition::new("publish", "Publish", Default::default());
        tool.approval = Some(Approval::Configured {
            request: Approval::always().request_policy().clone(),
            response: Some(Arc::new(move |ctx| {
                seen.lock().unwrap().push((
                    ctx.request.principal,
                    ctx.responder,
                    ctx.response.decision,
                ));
                Box::pin(async {
                    if ["early", "late", "unbounded"]
                        .iter()
                        .all(|name| get_authorization_result(Some(name)).is_some())
                    {
                        Ok(ApprovalResponseDecision::Allowed)
                    } else {
                        Err::<ApprovalResponseDecision, adam_definitions::BoxError>(Box::new(
                            ConnectionAuthError::required("approval-provider"),
                        ))
                    }
                })
            })),
        });
        let tools = HarnessToolMap::from_iter([("publish".into(), tool)]);
        let parked = park(
            &HarnessSession::default(),
            "challenge",
            Some(actor("alice")),
        );
        let mut response = answer("challenge", "bob");
        response.response.option_id = Some(decision.into());
        let ingested = coordinate_approval_delivery(
            1,
            &parked,
            Some(&StepInput {
                attributed_input_responses: Some(vec![response]),
                ..Default::default()
            }),
            &tools,
        )
        .await
        .unwrap();
        let bindings = Arc::new(Mutex::new(Vec::new()));
        let factory: Arc<dyn ToolAuthorizationFactory> =
            Arc::new(RequiredFactory(Arc::clone(&bindings)));
        let committed = adam_context::scoped(
            context(Arc::clone(&factory), false),
            coordinate_approval_delivery(2, &ingested.session, None, &tools),
        )
        .await
        .unwrap();
        assert_eq!(committed.kind, ApprovalDeliveryKind::ContinueCoordination);
        assert!(committed.challenges.is_empty());
        let audit = get_approval_audit_state(committed.session.state.as_ref());
        assert_eq!(audit.active_candidates.len(), 1);
        let candidate = &audit.active_candidates[0];
        assert_eq!(
            candidate.status,
            ApprovalCandidateStatus::AuthorizationRequired
        );
        assert_eq!(candidate.expires_at, 3000);
        assert!(audit.settlements.is_empty());
        let cold: HarnessSession =
            serde_json::from_slice(&serde_json::to_vec(&committed.session).unwrap()).unwrap();
        // The state transition commits before private challenge delivery. A recovered
        // coordinator pass publishes the saved challenge without re-running the policy.
        let requested = adam_context::scoped(
            context(Arc::clone(&factory), false),
            coordinate_approval_delivery(3, &cold, None, &tools),
        )
        .await
        .unwrap();
        assert_eq!(requested.kind, ApprovalDeliveryKind::AuthorizationRequired);
        assert_eq!(requested.challenges.len(), 3);
        assert!(
            requested
                .challenges
                .iter()
                .all(|c| c.candidate_id.as_ref() == Some(&candidate.candidate_id))
        );
        let waiting = adam_context::scoped(
            context(Arc::clone(&factory), false),
            coordinate_approval_delivery(4, &requested.session, None, &tools),
        )
        .await
        .unwrap();
        assert_eq!(
            observed.lock().unwrap().len(),
            1,
            "no callback must not rerun the saved policy"
        );
        assert!(
            get_approval_audit_state(waiting.session.state.as_ref())
                .settlements
                .is_empty()
        );
        let finished = adam_context::scoped(
            context(factory, true),
            coordinate_approval_delivery(5, &waiting.session, None, &tools),
        )
        .await
        .unwrap();
        let expected_decision = if decision == "approve" {
            adam_definitions::approval::ApprovalResponseKind::Approve
        } else {
            adam_definitions::approval::ApprovalResponseKind::Cancel
        };
        assert_eq!(
            *observed.lock().unwrap(),
            vec![(Some(actor("alice")), actor("bob"), expected_decision); 2]
        );
        assert_eq!(bindings.lock().unwrap().len(), 2);
        assert!(
            bindings
                .lock()
                .unwrap()
                .iter()
                .all(|(scope, responder)| scope == &candidate.candidate_id
                    && responder == &Some(actor("bob")))
        );
        let settled = get_approval_audit_state(finished.session.state.as_ref());
        assert_eq!(settled.settlements.len(), 1);
        assert_eq!(settled.settlements[0].actor.principal_id, "bob");
        assert_eq!(
            finished.step_input.unwrap().input_responses.unwrap()[0]
                .option_id
                .as_deref(),
            Some(decision)
        );
    }
}
