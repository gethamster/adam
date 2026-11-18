use super::*;

#[path = "connection_approval_memory_tests.rs"]
mod memory_tests;

fn policy_context(
    input: JsonValue,
    approved_tools: std::collections::HashSet<String>,
) -> adam_definitions::approval::ApprovalContext {
    adam_definitions::approval::ApprovalContext {
        session: call_context(),
        abort: adam_definitions::context::CancelToken::new(),
        approved_tools,
        evaluation: None,
        call_id: "parent-call".into(),
        tool_input: Some(input),
        tool_name: "connection_execute".into(),
    }
}
#[tokio::test]
async fn approvals_use_collision_free_target_keys_and_recheck_the_original_instance() {
    use adam_definitions::approval::ApprovalStatus;
    let mut registry = Registry::new(&["a", "a__b"], false);
    Arc::get_mut(&mut registry).unwrap().approval = Some(Approval::once());
    within(registry.clone(), async {
        let DynamicToolResult::Map(tools) = resolve_connection_tools().await.unwrap() else {
            panic!("tools expected")
        };
        let tool = &tools["connection_execute"];
        let key = tool
            .approval_key
            .as_ref()
            .expect("fixed execute must derive a target key");
        let one = json!({"connection":"a","tool":"b__c","input":{"id":1}});
        let two = json!({"connection":"a__b","tool":"c"});
        assert_ne!(key(&one), key(&two));
        assert_eq!(key(&one), "[\"a\",\"b__c\"]");
        let policy = tool
            .approval
            .as_ref()
            .expect("delegate connection approval")
            .request_policy();
        assert_eq!(
            policy(policy_context(
                one.clone(),
                std::collections::HashSet::from(["a__b__c".into()])
            ))
            .await
            .unwrap(),
            ApprovalStatus::UserApproval
        );
        assert_eq!(
            policy(policy_context(
                one.clone(),
                std::collections::HashSet::from([key(&one)])
            ))
            .await
            .unwrap(),
            ApprovalStatus::UserApproval
        );
        *registry.version.lock() = 2;
        adam_context::approval_recheck::with_approval_recheck(policy(policy_context(
            one,
            std::collections::HashSet::new(),
        )))
        .await
        .unwrap();
        let error = execute(json!({"connection":"a","tool":"b__c"}))
            .await
            .err()
            .expect("changed instance must fail");
        assert!(error.to_string().contains("changed"));
        assert!(registry.executed.lock().is_empty());
    })
    .await;
}

struct ResponderAuth;
impl adam_definitions::approval::ApprovalResponseAuth for ResponderAuth {
    fn get_token(
        &self,
        _: adam_definitions::connection::ToolAuthProvider,
        _: Option<adam_definitions::connection::ToolAuthOptions>,
    ) -> BoxFuture<'_, Result<adam_definitions::connection::TokenResult, ConnectionAuthError>> {
        Box::pin(async { Err(ConnectionAuthError::required("no-auth")) })
    }
    fn require_auth(
        &self,
        _: adam_definitions::connection::ToolAuthProvider,
        _: Option<adam_definitions::connection::ToolAuthOptions>,
    ) -> ConnectionAuthError {
        ConnectionAuthError::required("no-auth")
    }
}
fn response_context(input: JsonValue) -> adam_definitions::approval::ApprovalResponseContext {
    use adam_definitions::approval::*;
    ApprovalResponseContext {
        auth: Arc::new(ResponderAuth),
        request: ApprovalRequest {
            call_id: "parent-call".into(),
            request_id: "request-1".into(),
            principal: Some(requester()),
            tool_input: Some(input),
            tool_name: "connection_execute".into(),
        },
        response: ApprovalResponse {
            decision: ApprovalResponseKind::Approve,
        },
        responder: adam_protocol::SessionAuthContext {
            attributes: Default::default(),
            authenticator: "oidc".into(),
            issuer: Some("https://issuer.test".into()),
            principal_id: "responder".into(),
            principal_type: "user".into(),
            subject: None,
        },
        session: ApprovalResponseSession {
            id: "session".into(),
            initiator: None,
            parent: None,
            turn: adam_protocol::SessionTurn {
                id: "turn".into(),
                sequence: 0,
            },
        },
    }
}

fn requester() -> adam_protocol::SessionAuthContext {
    serde_json::from_value(json!({
        "attributes": {"workspace": "original-workspace"},
        "authenticator": "oidc", "issuer": "https://original-issuer.test",
        "principalId": "requester", "principalType": "user"
    }))
    .unwrap()
}

#[tokio::test]
async fn authorization_pause_preserves_the_approved_instance_across_cold_rechecks() {
    use adam_definitions::approval::{ApprovalResponseDecision, ApprovalStatus};

    for during_listing in [true, false] {
        for changed_instance in [false, true] {
            let mut registry = Registry::new(&["issues"], during_listing);
            let initial = Arc::get_mut(&mut registry).unwrap();
            initial.approval = Some(Approval::Configured {
                request: Approval::always().request_policy().clone(),
                response: Some(Arc::new(|_| {
                    Box::pin(async { Ok(ApprovalResponseDecision::Allowed) })
                })),
            });
            if !during_listing {
                initial.failure = Some("auth");
            }
            let input = json!({"connection":"issues","tool":"list_issues"});
            let snapshot = within(registry, async {
                response_policy_presence_park(input.clone(), "parent-call").await;
                assert!(matches!(
                    execute(input.clone()).await.unwrap(),
                    ToolOutcome::Authorization(_)
                ));
                let snapshot = adam_context::serialize_context(
                    &adam_context::current_context().unwrap().lock(),
                )
                .unwrap();
                assert_eq!(
                    snapshot["eve.connectionApprovalPins"]["parent-call"]["responsePolicyRequired"],
                    true
                );
                snapshot
            })
            .await;

            let current = response_policy_presence_registry("issues", true);
            if changed_instance {
                *current.version.lock() = 2;
            }
            let mut restored = adam_context::deserialize_context(snapshot).await.unwrap();
            restored.set_virtual_context(
                &CONNECTION_REGISTRY_KEY,
                current.clone() as Arc<dyn ConnectionRegistryAccess>,
            );
            scoped(share(restored), async {
                let DynamicToolResult::Map(tools) = resolve_connection_tools().await.unwrap()
                else {
                    panic!("tools expected")
                };
                let approval = tools["connection_execute"].approval.as_ref().unwrap();
                assert_eq!(
                    adam_context::approval_recheck::with_approval_recheck((approval
                        .request_policy())(
                        policy_context(input.clone(), Default::default())
                    ),)
                    .await
                    .unwrap(),
                    ApprovalStatus::UserApproval
                );
                let decision =
                    (approval.response_policy().unwrap())(response_context(input.clone()))
                        .await
                        .unwrap();
                if changed_instance {
                    assert!(matches!(
                        decision,
                        ApprovalResponseDecision::Rejected { .. }
                    ));
                    let Err(error) = execute(input).await else {
                        panic!("a changed connection must not execute")
                    };
                    assert!(error.to_string().contains("changed"));
                    assert!(current.executed.lock().is_empty());
                } else {
                    assert_eq!(decision, ApprovalResponseDecision::Allowed);
                    assert!(matches!(
                        execute(input).await.unwrap(),
                        ToolOutcome::Value(_)
                    ));
                    assert_eq!(current.executed.lock().len(), 1);
                    let snapshot = adam_context::serialize_context(
                        &adam_context::current_context().unwrap().lock(),
                    )
                    .unwrap();
                    assert!(
                        snapshot["eve.connectionApprovalPins"]
                            .get("parent-call")
                            .is_none()
                    );
                }
            })
            .await;
        }
    }
}

#[tokio::test]
async fn automatic_approval_retains_its_instance_when_sign_in_interrupts() {
    use adam_definitions::approval::ApprovalStatus;

    for status in [
        ApprovalStatus::NotApplicable,
        ApprovalStatus::Approved { reason: None },
    ] {
        for changed_instance in [false, true] {
            let mut registry = Registry::new(&["issues"], false);
            let remembered_status = status.clone();
            let approval = Approval::Policy(Arc::new(move |_| {
                let status = remembered_status.clone();
                Box::pin(async move { Ok(status) })
            }));
            let initial = Arc::get_mut(&mut registry).unwrap();
            initial.approval = Some(approval.clone());
            initial.failure = Some("auth");
            let input = json!({"connection":"issues","tool":"list_issues"});
            let snapshot = within(registry, async {
                let DynamicToolResult::Map(tools) = resolve_connection_tools().await.unwrap()
                else {
                    panic!("tools expected")
                };
                let request = tools["connection_execute"]
                    .approval
                    .as_ref()
                    .unwrap()
                    .request_policy();
                assert_eq!(
                    request(policy_context(input.clone(), Default::default()))
                        .await
                        .unwrap(),
                    status
                );
                assert!(matches!(
                    execute(input.clone()).await.unwrap(),
                    ToolOutcome::Authorization(_)
                ));
                adam_context::serialize_context(&adam_context::current_context().unwrap().lock())
                    .unwrap()
            })
            .await;
            let mut current = Registry::new(&["issues"], false);
            Arc::get_mut(&mut current).unwrap().approval = Some(approval);
            if changed_instance {
                *current.version.lock() = 2;
            }
            let mut restored = adam_context::deserialize_context(snapshot).await.unwrap();
            restored.set_virtual_context(
                &CONNECTION_REGISTRY_KEY,
                current.clone() as Arc<dyn ConnectionRegistryAccess>,
            );
            scoped(share(restored), async {
                let DynamicToolResult::Map(tools) = resolve_connection_tools().await.unwrap()
                else {
                    panic!("tools expected")
                };
                let request = tools["connection_execute"]
                    .approval
                    .as_ref()
                    .unwrap()
                    .request_policy();
                assert_eq!(
                    adam_context::approval_recheck::with_approval_recheck(request(policy_context(
                        input.clone(),
                        Default::default()
                    )),)
                    .await
                    .unwrap(),
                    status
                );
                if changed_instance {
                    let Err(error) = execute(input).await else {
                        panic!("changed instance executed")
                    };
                    assert!(error.to_string().contains("changed"));
                    assert!(current.executed.lock().is_empty());
                } else {
                    assert!(matches!(
                        execute(input).await.unwrap(),
                        ToolOutcome::Value(_)
                    ));
                    assert_eq!(current.executed.lock().len(), 1);
                }
            })
            .await;
        }
    }
}

#[tokio::test]
async fn an_ungated_connection_resumes_sign_in_without_an_approval_decision() {
    use adam_definitions::approval::ApprovalStatus;

    let mut registry = Registry::new(&["issues"], true);
    Arc::get_mut(&mut registry).unwrap().approval = Some(Approval::always());
    let input = json!({"connection":"issues","tool":"list_issues"});
    let snapshot = within(registry.clone(), async {
        // A shared connection_execute callback can outlive another entry's policy.
        resolve_connection_tools().await.unwrap();
        *registry.policy_enabled.lock() = false;
        assert!(matches!(
            execute(input.clone()).await.unwrap(),
            ToolOutcome::Authorization(_)
        ));
        adam_context::serialize_context(&adam_context::current_context().unwrap().lock()).unwrap()
    })
    .await;
    let current = Registry::new(&["issues"], false);
    let mut restored = adam_context::deserialize_context(snapshot).await.unwrap();
    restored.set_virtual_context(
        &CONNECTION_REGISTRY_KEY,
        current.clone() as Arc<dyn ConnectionRegistryAccess>,
    );
    scoped(share(restored), async {
        let DynamicToolResult::Map(tools) = resolve_connection_tools().await.unwrap() else {
            panic!("tools expected")
        };
        let request = tools["connection_execute"]
            .approval
            .as_ref()
            .unwrap()
            .request_policy();
        assert_eq!(
            adam_context::approval_recheck::with_approval_recheck(request(policy_context(
                input.clone(),
                Default::default()
            )),)
            .await
            .unwrap(),
            ApprovalStatus::NotApplicable
        );
        assert!(matches!(
            execute(input).await.unwrap(),
            ToolOutcome::Value(_)
        ));
        assert_eq!(current.executed.lock().len(), 1);
    })
    .await;
}

#[tokio::test]
async fn response_policy_rejects_missing_or_changed_pins_and_receives_exact_target_and_responder() {
    use adam_definitions::approval::*;
    let observed = Arc::new(Mutex::new(vec![]));
    let saved = observed.clone();
    let response: ApprovalResponsePolicy = Arc::new(move |ctx| {
        saved.lock().push((
            ctx.request.tool_name,
            ctx.request.tool_input,
            ctx.responder.principal_id,
            ctx.responder.issuer,
            ctx.request.principal,
        ));
        Box::pin(async { Ok(ApprovalResponseDecision::Allowed) })
    });
    let mut registry = Registry::new(&["issues"], false);
    Arc::get_mut(&mut registry).unwrap().approval = Some(Approval::Configured {
        request: Approval::always().request_policy().clone(),
        response: Some(response),
    });
    within(registry.clone(), async {
        let DynamicToolResult::Map(tools) = resolve_connection_tools().await.unwrap() else {
            panic!("tools expected")
        };
        let definition = &tools["connection_execute"];
        let approval = definition.approval.as_ref().unwrap();
        let response = approval.response_policy().unwrap();
        let input = json!({"connection":"issues","tool":"list_issues","input":{"id":7}});
        assert!(matches!(
            response(response_context(input.clone())).await.unwrap(),
            ApprovalResponseDecision::Rejected { .. }
        ));
        assert!(observed.lock().is_empty());
        (approval.request_policy())(policy_context(input.clone(), Default::default()))
            .await
            .unwrap();
        assert_eq!(
            response(response_context(input.clone())).await.unwrap(),
            ApprovalResponseDecision::Allowed
        );
        assert_eq!(
            *observed.lock(),
            vec![(
                "issues__list_issues".into(),
                Some(json!({"id":7})),
                "responder".into(),
                Some("https://issuer.test".into()),
                Some(requester()),
            )]
        );
        *registry.version.lock() = 2;
        assert!(matches!(
            response(response_context(input)).await.unwrap(),
            ApprovalResponseDecision::Rejected { .. }
        ));
        assert_eq!(observed.lock().len(), 1);
        assert!(
            definition
                .durable_callbacks
                .as_ref()
                .unwrap()
                .approval_response
                .is_some()
        );
    })
    .await;
}
#[tokio::test]
async fn evicted_approval_pin_is_rejected_after_native_resume_recheck() {
    let mut registry = Registry::new(&["issues"], false);
    Arc::get_mut(&mut registry).unwrap().approval = Some(Approval::always());
    within(registry.clone(), async {
        let DynamicToolResult::Map(tools) = resolve_connection_tools().await.unwrap() else {
            panic!("tools expected")
        };
        let policy = tools["connection_execute"]
            .approval
            .as_ref()
            .unwrap()
            .request_policy();
        let input = json!({"connection":"issues","tool":"list_issues"});
        policy(policy_context(input.clone(), Default::default()))
            .await
            .unwrap();
        for index in 0..50 {
            let mut ctx = policy_context(input.clone(), Default::default());
            ctx.call_id = format!("other-{index}");
            policy(ctx).await.unwrap();
        }
        adam_context::approval_recheck::with_approval_recheck(policy(policy_context(
            input,
            Default::default(),
        )))
        .await
        .unwrap();
        assert!(
            execute(json!({"connection":"issues","tool":"list_issues"}))
                .await
                .err()
                .unwrap()
                .to_string()
                .contains("changed")
        );
        assert!(registry.executed.lock().is_empty());
    })
    .await;
}
#[tokio::test]
async fn durable_approval_callbacks_use_the_exact_harness_signatures() {
    use adam_definitions::approval::*;
    type Request = Arc<
        dyn Fn(
                adam_protocol::JsonObject,
                ApprovalContext,
            ) -> BoxFuture<'static, Result<ApprovalStatus, BoxError>>
            + Send
            + Sync,
    >;
    type Key = Arc<
        dyn Fn(adam_protocol::JsonObject, &JsonValue) -> Result<String, BoxError> + Send + Sync,
    >;
    let mut registry = Registry::new(&["issues"], false);
    Arc::get_mut(&mut registry).unwrap().approval = Some(Approval::always());
    within(registry, async {
        let DynamicToolResult::Map(tools) = resolve_connection_tools().await.unwrap() else {
            panic!("tools expected")
        };
        let callbacks = tools["connection_execute"]
            .durable_callbacks
            .as_ref()
            .unwrap();
        let key = callbacks
            .approval_key
            .as_ref()
            .unwrap()
            .callback
            .downcast_ref::<Key>()
            .expect("replay key signature");
        let request = callbacks
            .approval_request
            .as_ref()
            .unwrap()
            .callback
            .downcast_ref::<Request>()
            .expect("replay request signature");
        let input = json!({"connection":"issues","tool":"list_issues"});
        assert_eq!(
            key(Default::default(), &input).unwrap(),
            "[\"issues\",\"list_issues\"]"
        );
        assert_eq!(
            request(
                Default::default(),
                policy_context(input, Default::default())
            )
            .await
            .unwrap(),
            ApprovalStatus::UserApproval
        );
    })
    .await;
}

#[tokio::test]
async fn serialized_parked_approval_stays_fenced_after_pin_eviction_and_policy_removal() {
    use adam_definitions::approval::*;
    type Request = Arc<
        dyn Fn(
                adam_protocol::JsonObject,
                ApprovalContext,
            ) -> BoxFuture<'static, Result<ApprovalStatus, BoxError>>
            + Send
            + Sync,
    >;
    let mut registry = Registry::new(&["issues"], false);
    Arc::get_mut(&mut registry).unwrap().approval = Some(Approval::always());
    let saved = within(registry.clone(), async {
        let DynamicToolResult::Map(tools) = resolve_connection_tools().await.unwrap() else {
            panic!("tools expected")
        };
        let policy = tools["connection_execute"]
            .approval
            .as_ref()
            .unwrap()
            .request_policy();
        let input = json!({"connection":"issues","tool":"list_issues"});
        policy(policy_context(input.clone(), Default::default()))
            .await
            .unwrap();
        for index in 0..50 {
            let mut ctx = policy_context(input.clone(), Default::default());
            ctx.call_id = format!("other-{index}");
            policy(ctx).await.unwrap();
        }
        adam_context::serialize_context(&adam_context::current_context().unwrap().lock()).unwrap()
    })
    .await;
    *registry.policy_enabled.lock() = false;
    let bytes = serde_json::to_vec(&saved).unwrap();
    let mut restored = adam_context::deserialize_context(serde_json::from_slice(&bytes).unwrap())
        .await
        .unwrap();
    restored.set_virtual_context(
        &CONNECTION_REGISTRY_KEY,
        registry.clone() as Arc<dyn ConnectionRegistryAccess>,
    );
    scoped(share(restored), async {
        let DynamicToolResult::Map(tools) = resolve_connection_tools().await.unwrap() else {
            panic!("tools expected")
        };
        let callbacks = tools["connection_execute"]
            .durable_callbacks
            .as_ref()
            .unwrap();
        let request = callbacks
            .approval_request
            .as_ref()
            .expect("retain canonical callback after policy removal")
            .callback
            .downcast_ref::<Request>()
            .unwrap();
        let input = json!({"connection":"issues","tool":"list_issues"});
        adam_context::approval_recheck::with_approval_recheck(request(
            Default::default(),
            policy_context(input.clone(), Default::default()),
        ))
        .await
        .unwrap();
        let error = execute(input)
            .await
            .err()
            .expect("evicted historic approval must remain fenced");
        assert!(error.to_string().contains("changed"));
        assert!(registry.executed.lock().is_empty());
    })
    .await;
    within(registry, async {
        let DynamicToolResult::Map(tools) = resolve_connection_tools().await.unwrap() else {
            panic!("tools expected")
        };
        let status = tools["connection_execute"]
            .approval
            .as_ref()
            .expect("native lease callback remains available for agent-wide policies")
            .request_policy()(policy_context(
            json!({"connection":"issues","tool":"list_issues"}),
            Default::default(),
        ))
        .await
        .unwrap();
        assert_eq!(
            status,
            ApprovalStatus::NotApplicable,
            "a fresh unconfigured connection does not require human approval"
        );
    })
    .await;
}

fn response_policy_presence_registry(name: &str, required: bool) -> Arc<Registry> {
    use adam_definitions::approval::*;
    let mut registry = Registry::new(&[name], false);
    Arc::get_mut(&mut registry).unwrap().approval = Some(Approval::Configured {
        request: Approval::always().request_policy().clone(),
        response: required.then(|| {
            Arc::new(|_ctx: ApprovalResponseContext| {
                Box::pin(async { Ok::<_, BoxError>(ApprovalResponseDecision::Allowed) })
                    as BoxFuture<'static, Result<ApprovalResponseDecision, BoxError>>
            }) as ApprovalResponsePolicy
        }),
    });
    registry
}

async fn response_policy_presence_park(input: JsonValue, call_id: &str) {
    let DynamicToolResult::Map(tools) = resolve_connection_tools().await.unwrap() else {
        panic!("tools expected")
    };
    let mut request = policy_context(input, Default::default());
    request.call_id = call_id.into();
    assert_eq!(
        (tools["connection_execute"]
            .approval
            .as_ref()
            .unwrap()
            .request_policy())(request)
        .await
        .unwrap(),
        adam_definitions::approval::ApprovalStatus::UserApproval
    );
}

async fn response_policy_presence_snapshot(
    registry: Arc<Registry>,
    input: JsonValue,
) -> adam_protocol::JsonObject {
    within(registry, async {
        response_policy_presence_park(input, "parent-call").await;
        adam_context::serialize_context(&adam_context::current_context().unwrap().lock()).unwrap()
    })
    .await
}

async fn response_policy_presence_resume(
    snapshot: adam_protocol::JsonObject,
    registry: Arc<Registry>,
    input: JsonValue,
) -> Result<adam_definitions::approval::ApprovalResponseDecision, BoxError> {
    let mut restored = adam_context::deserialize_context(snapshot).await.unwrap();
    restored.set_virtual_context(
        &CONNECTION_REGISTRY_KEY,
        registry as Arc<dyn ConnectionRegistryAccess>,
    );
    scoped(share(restored), async {
        let DynamicToolResult::Map(tools) = resolve_connection_tools().await.unwrap() else {
            panic!("tools expected")
        };
        let response = tools["connection_execute"]
            .approval
            .as_ref()
            .unwrap()
            .response_policy()
            .expect("retain the originally required callback");
        response(response_context(input)).await
    })
    .await
}

fn response_policy_presence_remove_new_field(snapshot: &mut adam_protocol::JsonObject) {
    let pins = snapshot
        .get_mut("eve.connectionApprovalPins")
        .unwrap()
        .as_object_mut()
        .unwrap();
    for pin in pins.values_mut() {
        pin.as_object_mut()
            .unwrap()
            .remove("responsePolicyRequired");
    }
}

#[tokio::test]
async fn response_policy_presence_required_loss_is_retryable_error() {
    let input = json!({"connection":"issues","tool":"list_issues"});
    let snapshot = response_policy_presence_snapshot(
        response_policy_presence_registry("issues", true),
        input.clone(),
    )
    .await;
    assert_eq!(
        snapshot["eve.connectionApprovalCallbackPhases"]["response"],
        true
    );
    let current = response_policy_presence_registry("issues", false);
    let Err(error) = response_policy_presence_resume(snapshot, current.clone(), input).await else {
        panic!("losing a required response policy must not return Allowed");
    };
    assert!(
        error.to_string().contains("response policy") && error.to_string().contains("unavailable")
    );
    assert!(current.executed.lock().is_empty());
}

#[tokio::test]
async fn response_policy_presence_request_only_survives_mixed_context() {
    let protected = response_policy_presence_registry("issues", true);
    let plain = response_policy_presence_registry("notes", false);
    let input = json!({"connection":"notes","tool":"list_issues"});
    let snapshot = within(protected, async {
        response_policy_presence_park(
            json!({"connection":"issues","tool":"list_issues"}),
            "protected-call",
        )
        .await;
        adam_context::current_context()
            .unwrap()
            .lock()
            .set_virtual_context(
                &CONNECTION_REGISTRY_KEY,
                plain.clone() as Arc<dyn ConnectionRegistryAccess>,
            );
        response_policy_presence_park(input.clone(), "parent-call").await;
        adam_context::serialize_context(&adam_context::current_context().unwrap().lock()).unwrap()
    })
    .await;
    assert_eq!(
        snapshot["eve.connectionApprovalCallbackPhases"]["response"],
        true
    );
    assert_eq!(
        response_policy_presence_resume(snapshot, plain.clone(), input)
            .await
            .unwrap(),
        adam_definitions::approval::ApprovalResponseDecision::Allowed
    );
    assert!(
        plain.executed.lock().is_empty(),
        "authorizing never itself executes the tool"
    );
}

#[tokio::test]
async fn response_policy_presence_legacy_required_loss_stays_fenced() {
    let input = json!({"connection":"issues","tool":"list_issues"});
    let mut snapshot = response_policy_presence_snapshot(
        response_policy_presence_registry("issues", true),
        input.clone(),
    )
    .await;
    response_policy_presence_remove_new_field(&mut snapshot);
    let current = response_policy_presence_registry("issues", false);
    let Err(error) = response_policy_presence_resume(snapshot, current.clone(), input).await else {
        panic!("legacy aggregate-required provenance must fail closed");
    };
    assert!(
        error.to_string().contains("response policy") && error.to_string().contains("unavailable")
    );
    assert!(current.executed.lock().is_empty());
}

#[tokio::test]
async fn response_policy_presence_legacy_request_only_keeps_direct_approval() {
    let input = json!({"connection":"notes","tool":"list_issues"});
    let mut snapshot = response_policy_presence_snapshot(
        response_policy_presence_registry("notes", false),
        input.clone(),
    )
    .await;
    response_policy_presence_remove_new_field(&mut snapshot);
    assert_eq!(
        snapshot["eve.connectionApprovalCallbackPhases"]["response"],
        false
    );
    let registry = response_policy_presence_registry("notes", false);
    let mut restored = adam_context::deserialize_context(snapshot).await.unwrap();
    restored.set_virtual_context(
        &CONNECTION_REGISTRY_KEY,
        registry.clone() as Arc<dyn ConnectionRegistryAccess>,
    );
    scoped(share(restored), async {
        let DynamicToolResult::Map(tools) = resolve_connection_tools().await.unwrap() else {
            panic!("tools expected")
        };
        assert!(
            tools["connection_execute"]
                .approval
                .as_ref()
                .unwrap()
                .response_policy()
                .is_none(),
            "an original request-only approval must not acquire a required response callback"
        );
        response_policy_presence_park(input.clone(), "parent-call").await;
        execute(input)
            .await
            .expect("the trusted executor can replay the same pinned request-only call");
        assert_eq!(registry.executed.lock().len(), 1);
    })
    .await;
}

#[tokio::test]
async fn response_policy_presence_recheck_serialization_retains_original_true_and_false() {
    use adam_definitions::approval::ApprovalStatus;

    for required in [true, false] {
        let registry = response_policy_presence_registry("issues", required);
        within(registry.clone(), async {
            let input = json!({"connection":"issues","tool":"list_issues"});
            response_policy_presence_park(input.clone(), "parent-call").await;
            let before =
                adam_context::serialize_context(&adam_context::current_context().unwrap().lock())
                    .unwrap();
            assert_eq!(
                before["eve.connectionApprovalPins"]["parent-call"]["responsePolicyRequired"],
                required
            );
            assert_eq!(
                before["eve.connectionApprovalPins"]["parent-call"]["changed"],
                false
            );

            *registry.version.lock() = 2;
            let DynamicToolResult::Map(tools) = resolve_connection_tools().await.unwrap() else {
                panic!("tools expected")
            };
            let request = tools["connection_execute"]
                .approval
                .as_ref()
                .unwrap()
                .request_policy();
            assert_eq!(
                adam_context::approval_recheck::with_approval_recheck(request(policy_context(
                    input.clone(),
                    Default::default(),
                )))
                .await
                .unwrap(),
                ApprovalStatus::UserApproval
            );
            let after =
                adam_context::serialize_context(&adam_context::current_context().unwrap().lock())
                    .unwrap();
            let pin = &after["eve.connectionApprovalPins"]["parent-call"];
            assert_eq!(pin["responsePolicyRequired"], required);
            assert_eq!(pin["changed"], true);
            assert_eq!(pin["connection"], "issues");
            assert_eq!(pin["tool"], "list_issues");
            assert_ne!(
                pin["instanceId"],
                before["eve.connectionApprovalPins"]["parent-call"]["instanceId"]
            );
            let Err(error) = execute(input).await else {
                panic!("a rechecked changed pin must never execute")
            };
            assert!(error.to_string().contains("changed"));
            assert!(registry.executed.lock().is_empty());
        })
        .await;
    }
}

#[tokio::test]
async fn response_policy_presence_legacy_reconstruction_checks_true_false_and_missing_phases() {
    use adam_definitions::approval::ApprovalResponseDecision;

    // This generic callback reads the reconstructed current context; preparing its code
    // must not reconstruct or overwrite the legacy snapshot's phase provenance.
    let response = within(response_policy_presence_registry("issues", true), async {
        let DynamicToolResult::Map(tools) = resolve_connection_tools().await.unwrap() else {
            panic!("tools expected")
        };
        tools["connection_execute"]
            .approval
            .as_ref()
            .unwrap()
            .response_policy()
            .unwrap()
            .clone()
    })
    .await;

    for legacy_phase in [Some(true), Some(false), None] {
        let input = json!({"connection":"issues","tool":"list_issues"});
        let mut snapshot = response_policy_presence_snapshot(
            response_policy_presence_registry("issues", legacy_phase.unwrap_or(true)),
            input.clone(),
        )
        .await;
        response_policy_presence_remove_new_field(&mut snapshot);
        if let Some(required_phase) = legacy_phase {
            assert_eq!(
                snapshot["eve.connectionApprovalCallbackPhases"]["response"],
                required_phase
            );
        } else {
            assert!(
                snapshot
                    .remove("eve.connectionApprovalCallbackPhases")
                    .is_some()
            );
        }
        assert!(
            snapshot["eve.connectionApprovalPins"]["parent-call"]
                .get("responsePolicyRequired")
                .is_none()
        );
        let expected_phases = snapshot
            .get("eve.connectionApprovalCallbackPhases")
            .cloned();
        let expected_pins = snapshot["eve.connectionApprovalPins"].clone();
        let registry = response_policy_presence_registry("issues", false);
        let mut restored = adam_context::deserialize_context(snapshot).await.unwrap();
        restored.set_virtual_context(
            &CONNECTION_REGISTRY_KEY,
            registry.clone() as Arc<dyn ConnectionRegistryAccess>,
        );
        scoped(share(restored), async {
            let result = response(response_context(input)).await;
            match legacy_phase {
                Some(false) => assert_eq!(result.unwrap(), ApprovalResponseDecision::Allowed),
                Some(true) | None => {
                    let Err(error) = result else {
                        panic!("required or absent legacy provenance must fail closed")
                    };
                    assert!(
                        error.to_string().contains("response policy")
                            && error.to_string().contains("unavailable")
                    );
                }
            }
            let after =
                adam_context::serialize_context(&adam_context::current_context().unwrap().lock())
                    .unwrap();
            assert_eq!(
                after.get("eve.connectionApprovalCallbackPhases"),
                expected_phases.as_ref()
            );
            assert_eq!(after["eve.connectionApprovalPins"], expected_pins);
            assert!(registry.executed.lock().is_empty());
        })
        .await;
    }
}
