//! A model call and its parked approval must agree on the static-first tool table.
use super::*;
use crate::dynamic_tools::{
    DurableApprovalRequestCallback, DurableApprovalResponseCallback, DurableExecuteCallback,
};
use adam_context::durable_callbacks::{
    DynamicToolCallbackOwner, DynamicToolCallbackScope, register_durable_dynamic_callback,
};
use adam_context::keys::{AUTH_KEY, SESSION_ID_KEY, STEP_DYNAMIC_TOOL_METADATA_KEY};
use adam_definitions::durable_callbacks::DurableDynamicCallbackPhase;

type Calls = StdArc<PlMutex<Vec<(JsonValue, Option<String>)>>>;

fn actor(name: &str) -> adam_protocol::SessionAuthContext {
    serde_json::from_value(
        json!({"attributes":{},"authenticator":"fixture", "issuer":"fixture",
        "principalId":name,"principalType":"user"}),
    )
    .unwrap()
}

fn dynamic(
    context: &adam_context::SharedContext,
    id: &str,
    calls: &Calls,
    gated: bool,
    response: Option<StdArc<std::sync::atomic::AtomicUsize>>,
) {
    let owner = DynamicToolCallbackOwner {
        evaluation_id: None,
        session_id: id.into(),
        scope: DynamicToolCallbackScope::Step,
        resolver_slug: "dynamic".into(),
        entry_key: "shared".into(),
        name: "shared".into(),
    };
    let observed = calls.clone();
    let execute: DurableExecuteCallback = StdArc::new(move |_, input, ctx| {
        observed.lock().push((
            input,
            ctx.session()
                .auth
                .current
                .as_ref()
                .map(|a| a.principal_id.clone()),
        ));
        Box::pin(async { Ok(ToolOutcome::Value(json!("dynamic-result"))) })
    });
    register_durable_dynamic_callback(
        StdArc::new(execute),
        DurableDynamicCallbackPhase::Execute,
        &owner,
    );
    let approval: DurableApprovalRequestCallback = StdArc::new(|_, _| {
        Box::pin(async { Ok(adam_definitions::approval::ApprovalStatus::UserApproval) })
    });
    register_durable_dynamic_callback(
        StdArc::new(approval),
        DurableDynamicCallbackPhase::ApprovalRequest,
        &owner,
    );
    let mut callbacks = json!({"execute":{"closure":{}}});
    if gated {
        callbacks["approvalRequest"] = json!({"closure":{}});
    }
    if let Some(response) = response {
        let callback: DurableApprovalResponseCallback = StdArc::new(move |_, context| {
            response.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            assert_eq!(
                context.request.tool_input,
                Some(json!({"dynamicArgument":"original"}))
            );
            Box::pin(async { Ok(adam_definitions::approval::ApprovalResponseDecision::Allowed) })
        });
        register_durable_dynamic_callback(
            StdArc::new(callback),
            DurableDynamicCallbackPhase::ApprovalResponse,
            &owner,
        );
        callbacks["approvalResponse"] = json!({"closure":{}});
    }
    context.lock().set(&STEP_DYNAMIC_TOOL_METADATA_KEY,serde_json::from_value(json!([{
        "name":"shared","description":"Dynamic target","resolverSlug":"dynamic","entryKey":"shared",
        "inputSchema":{"type":"object","properties":{"dynamicArgument":{"type":"string"}},"required":["dynamicArgument"],"additionalProperties":false},
        "callbacks":callbacks
    }])).unwrap());
}
fn authored(calls: &Calls, gated: bool) -> HarnessToolDefinition {
    let mut tool = HarnessToolDefinition::new(
        "shared",
        "Authored target",
        object(json!({
            "type":"object","properties":{"staticArgument":{"type":"string"}},
            "required":["staticArgument"],"additionalProperties":false
        })),
    );
    if gated {
        tool.approval = Some(Approval::always());
    }
    let observed = calls.clone();
    tool.execute = Some(HarnessToolDefinition::execute_fn(move |input, _| {
        observed.lock().push((input, None));
        async { Ok(ToolOutcome::Value(json!("static-result"))) }
    }));
    tool
}
fn setup(id: &str) -> (adam_context::SharedContext, HarnessSession) {
    let context = test_context();
    context.lock().set(&SESSION_ID_KEY, id.to_string());
    context.lock().set(&AUTH_KEY, Some(actor("alice")));
    let bound = adam_context::keys::Session {
        auth: adam_protocol::SessionAuth {
            current: Some(actor("alice")),
            initiator: Some(actor("alice")),
        },
        parent: None,
        session_id: id.into(),
        turn: adam_protocol::SessionTurn {
            id: "turn_0".into(),
            sequence: 0,
        },
    };
    context.lock().delete(&adam_context::keys::SESSION_KEY);
    context
        .lock()
        .set_virtual_context(&adam_context::keys::SESSION_KEY, bound);
    let mut session = test_session();
    session.session_id = id.into();
    (context, session)
}

#[tokio::test]
async fn static_tool_precedence_keeps_schema_policy_and_executor_through_cold_approval() {
    let (context, session) = setup("static-tool-precedence-cold");
    let static_calls = Calls::default();
    let dynamic_calls = Calls::default();
    dynamic(&context, &session.session_id, &dynamic_calls, false, None);
    let model = ScriptedModel::new(|request, index| {
        let tools = serde_json::to_string(&request.tools).unwrap();
        assert!(tools.contains("staticArgument"));
        assert!(!tools.contains("dynamicArgument"));
        Ok(if index == 0 {
            vec![
                tool_call("picked-static", "shared", json!({"staticArgument":"yes"})),
                finish(FinishReason::ToolCalls, usage(1, 1)),
            ]
        } else {
            reply("done", FinishReason::Stop)
        })
    });
    let collector = EventCollector::new();
    let config = || {
        scripted_config(
            RunMode::Conversation,
            tool_map(vec![authored(&static_calls, true)]),
            &model,
            &collector,
        )
    };
    let parked = adam_context::scoped(
        context.clone(),
        ToolLoopHarness::new(config()).run_step(session, Some(user_input("Run shared"))),
    )
    .await
    .unwrap();
    assert!(parked.next.is_park());
    assert!(static_calls.lock().is_empty());
    assert!(dynamic_calls.lock().is_empty());
    let batch =
        crate::pending_input_batches::get_pending_input_batches(parked.session.state.as_ref())
            .remove(0);
    assert!(
        batch.turn_tools.is_empty(),
        "a static call must not borrow the shadowed dynamic capture"
    );
    assert_eq!(batch.requester, Some(actor("alice")));
    let bytes = serde_json::to_vec(&parked.session).unwrap();
    let bound = context
        .lock()
        .get(&adam_context::keys::SESSION_KEY)
        .cloned()
        .unwrap();
    let saved = adam_context::serialize_context(&context.lock()).unwrap();
    adam_context::durable_callbacks::clear_durable_dynamic_callbacks(
        &parked.session.session_id,
        None,
    );
    let mut cold = adam_context::deserialize_context(saved).await.unwrap();
    cold.set_virtual_context(&adam_context::keys::SESSION_KEY, bound);
    let cold = adam_context::share(cold);
    let result = adam_context::scoped(
        cold,
        ToolLoopHarness::new(config()).run_step(
            serde_json::from_slice(&bytes).unwrap(),
            Some(respond_to(&batch.requests[0].request_id, "approve")),
        ),
    )
    .await
    .unwrap();
    assert_eq!(static_calls.lock().len(), 1);
    assert!(dynamic_calls.lock().is_empty());
    assert!(
        serde_json::to_string(&result.session.history)
            .unwrap()
            .contains("static-result")
    );
}

#[tokio::test]
async fn static_tool_precedence_preserves_an_older_dynamic_capture_after_a_new_static_selection() {
    let (context, session) = setup("static-tool-precedence-old-dynamic");
    let static_calls = Calls::default();
    let dynamic_calls = Calls::default();
    let response_calls = StdArc::new(std::sync::atomic::AtomicUsize::new(0));
    dynamic(
        &context,
        &session.session_id,
        &dynamic_calls,
        true,
        Some(response_calls.clone()),
    );
    let model = ScriptedModel::new(|request, index| {
        let tools = serde_json::to_string(&request.tools).unwrap();
        assert!(tools.contains(if index == 0 {
            "dynamicArgument"
        } else {
            "staticArgument"
        }));
        Ok(if index == 0 {
            vec![
                tool_call(
                    "picked-dynamic",
                    "shared",
                    json!({"dynamicArgument":"original"}),
                ),
                finish(FinishReason::ToolCalls, usage(1, 1)),
            ]
        } else {
            reply("done", FinishReason::Stop)
        })
    });
    let collector = EventCollector::new();
    let parked = adam_context::scoped(
        context.clone(),
        ToolLoopHarness::new(scripted_config(
            RunMode::Conversation,
            HarnessToolMap::new(),
            &model,
            &collector,
        ))
        .run_step(session, Some(user_input("Run shared"))),
    )
    .await
    .unwrap();
    let original =
        crate::pending_input_batches::get_pending_input_batches(parked.session.state.as_ref())
            .remove(0);
    assert!(original.turn_tools.contains_key("picked-dynamic"));
    assert!(original.requires_response_auth(&original.requests[0].request_id));
    let mut config = scripted_config(
        RunMode::Conversation,
        tool_map(vec![authored(&static_calls, false)]),
        &model,
        &collector,
    );
    config.approval_wait_message_policy = crate::types::ApprovalWaitMessagePolicy::Join;
    let harness = ToolLoopHarness::new(config);
    context.lock().set(&AUTH_KEY, Some(actor("bob")));
    let joined = adam_context::scoped(
        context.clone(),
        harness.run_step(
            parked.session,
            Some(user_input("Show the current tools while review waits")),
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        crate::pending_input_batches::get_pending_input_batches(joined.session.state.as_ref()),
        std::slice::from_ref(&original)
    );
    context.lock().set(&AUTH_KEY, Some(actor("alice")));
    let mut result = adam_context::scoped(
        context.clone(),
        harness.run_step(
            joined.session,
            Some(respond_to(&original.requests[0].request_id, "approve")),
        ),
    )
    .await
    .unwrap();
    // The native actor commits a response candidate before its authorizer runs.
    if result.next.is_continue() {
        result = adam_context::scoped(context, harness.run_step(result.session, None))
            .await
            .unwrap();
    }
    assert!(static_calls.lock().is_empty());
    assert_eq!(response_calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(
        *dynamic_calls.lock(),
        [(json!({"dynamicArgument":"original"}), Some("alice".into()))]
    );
    assert!(
        serde_json::to_string(&result.session.history)
            .unwrap()
            .contains("dynamic-result")
    );
}

#[tokio::test]
async fn static_tool_precedence_still_rejects_reserved_deferred_collisions_before_the_model() {
    let (context, session) = setup("static-tool-precedence-deferred");
    let static_calls = Calls::default();
    let dynamic_calls = Calls::default();
    dynamic(&context, &session.session_id, &dynamic_calls, false, None);
    let mut deferred = authored(&static_calls, false);
    deferred.workflow_id = Some("workflow//static-precedence//target".into());
    let model =
        ScriptedModel::new(|_, _| panic!("reserved collision must fail before model dispatch"));
    let error = adam_context::scoped(
        context,
        ToolLoopHarness::new(scripted_config(
            RunMode::Conversation,
            tool_map(vec![deferred]),
            &model,
            &EventCollector::new(),
        ))
        .run_step(session, Some(user_input("Run shared"))),
    )
    .await
    .unwrap_err();
    assert!(
        error
            .error_message()
            .contains("coordination-visible deferred tool")
    );
    assert_eq!(model.calls(), 0);
    assert!(static_calls.lock().is_empty());
    assert!(dynamic_calls.lock().is_empty());
}
