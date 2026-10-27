use super::*;

fn policy_context(
    input: JsonValue,
    approved_tools: std::collections::HashSet<String>,
) -> adam_definitions::approval::ApprovalContext {
    adam_definitions::approval::ApprovalContext {
        session: call_context(),
        abort: adam_definitions::context::CancelToken::new(),
        approved_tools,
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
            ApprovalStatus::NotApplicable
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
        assert!(
            tools["connection_execute"].approval.is_none(),
            "a fresh unconfigured tool keeps default approval controls"
        );
    })
    .await;
}
