//! Stored approval arguments are checked against their selected definition before policy or effect.
use super::*;
use adam_definitions::approval::ApprovalStatus;
use adam_protocol::{ModelMessage, ToolContentPart, ToolResultOutput};
use serde_json::Value;
use std::sync::atomic::AtomicBool;

type Calls = Arc<Mutex<Vec<(String, Value)>>>;
fn input(name: &str) -> Value {
    if name == "changed" {
        json!({"count":7,"note":"stored-input-marker"})
    } else {
        json!({"count":7})
    }
}
fn configured(
    effects: &Calls,
    policies: &Calls,
    events: &Arc<Mutex<Vec<Value>>>,
    invalid: Arc<AtomicBool>,
) -> ToolLoopHarnessConfig {
    let model = Arc::new(MockModel::respond(move |request: MockModelRequest| {
        if !request.tool_results.is_empty() {
            assert_eq!(request.tool_results.len(), 2);
            let changed = request
                .tool_results
                .iter()
                .find(|result| result.id == "schema-changed")
                .unwrap();
            assert_eq!(changed.is_error, invalid.load(Ordering::SeqCst));
            if changed.is_error {
                let output = changed.output.to_string();
                assert!(output.contains("approved input is no longer valid"));
                assert!(
                    !output.contains("stored-input-marker"),
                    "validation diagnostics do not copy stored arguments"
                );
            } else {
                assert_eq!(changed.output, input("changed"));
            }
            let valid = request
                .tool_results
                .iter()
                .find(|result| result.id == "schema-valid")
                .unwrap();
            assert!(!valid.is_error);
            assert_eq!(valid.output, input("valid"));
            return MockModelResponse::from("Schema decisions settled.");
        }
        MockModelResponse {
            text: None,
            usage: None,
            tool_calls: ["changed", "valid"]
                .into_iter()
                .map(|name| MockModelToolCall {
                    name: name.into(),
                    input: Some(input(name)),
                    id: Some(format!("schema-{name}")),
                })
                .collect(),
        }
    }));
    let resolve: ResolveModelFn = Arc::new(move |_, _| {
        let model = model.clone() as adam_model::SharedModel;
        Box::pin(async move { Ok(model) })
    });
    let mut tools = HarnessToolMap::new();
    for name in ["changed", "valid"] {
        let mut tool = HarnessToolDefinition::new(
            name,
            name,
            serde_json::from_value(json!({
                "type":"object","properties":{"count":{"type":"integer"}},"required":["count"]
            }))
            .unwrap(),
        );
        let policies = policies.clone();
        tool.approval = Some(Approval::Policy(Arc::new(move |context| {
            let policies = policies.clone();
            Box::pin(async move {
                if adam_context::approval_recheck::is_approval_recheck() {
                    policies
                        .lock()
                        .unwrap()
                        .push((name.into(), context.tool_input.unwrap()));
                    Ok(ApprovalStatus::Approved { reason: None })
                } else {
                    Ok(ApprovalStatus::UserApproval)
                }
            })
        })));
        let effects = effects.clone();
        tool.execute = Some(HarnessToolDefinition::execute_fn(move |value, _| {
            let effects = effects.clone();
            async move {
                effects.lock().unwrap().push((name.into(), value.clone()));
                Ok(ToolOutcome::Value(value))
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
) -> adam_harness::StepResult {
    adam_context::scoped(
        context(&session.session_id, Some(actor("alice")), "schema-owner"),
        harness.run_step(session, input),
    )
    .await
    .unwrap()
}
async fn drive(
    harness: &ToolLoopHarness,
    session: HarnessSession,
    input: Option<StepInput>,
) -> HarnessSession {
    let mut result = step(harness, session, input).await;
    for _ in 0..8 {
        if !result.next.is_continue() {
            return result.session;
        }
        result = step(harness, result.session, None).await;
    }
    panic!("schema approval resume did not reach a durable boundary");
}
async fn park(config: &ToolLoopHarnessConfig) -> HarnessSession {
    let session = create_session(
        &CreateSessionInput {
            session_id: "approval-schema".into(),
            continuation_token: "approval-schema".into(),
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
    )
    .await;
    assert_eq!(
        get_pending_input_batches(session.state.as_ref())[0]
            .requests
            .len(),
        2
    );
    checkpoint_and_reopen(session).await
}
fn approve(session: &HarnessSession) -> StepInput {
    StepInput {
        attributed_input_responses: Some(
            get_pending_input_batches(session.state.as_ref())
                .into_iter()
                .flat_map(|batch| batch.requests)
                .map(|request| AttributedInputResponse {
                    auth: Some(actor("alice")),
                    source_delivery_id: None,
                    response: InputResponse {
                        request_id: request.request_id,
                        option_id: Some("approve".into()),
                        text: None,
                    },
                })
                .collect(),
        ),
        ..Default::default()
    }
}
fn results<'a>(session: &'a HarnessSession, id: &str) -> Vec<&'a ToolResultOutput> {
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
            } if tool_call_id == id => Some(output),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn approved_current_schema_rejects_unchanged_args_before_policy_and_drains_valid_sibling_after_sqlite_reopen()
 {
    for schema in [
        json!({"type":"object","properties":{"count":{"type":"string"}},"required":["count"]}),
        json!({"type":"object","properties":{"count":{"type":"integer"}},"required":["region"]}),
        json!({"type":"object","properties":{"count":{"enum":[9]}}}),
    ] {
        let effects = Calls::default();
        let policies = Calls::default();
        let events = Arc::new(Mutex::new(Vec::new()));
        let invalid = Arc::new(AtomicBool::new(false));
        let original = configured(&effects, &policies, &events, invalid.clone());
        let session = park(&original).await;
        assert!(effects.lock().unwrap().is_empty());
        assert!(policies.lock().unwrap().is_empty());
        let mut current = original;
        current.tools.get_mut("changed").unwrap().input_schema =
            serde_json::from_value(schema).unwrap();
        invalid.store(true, Ordering::SeqCst);
        let response = approve(&session);
        let session = drive(&ToolLoopHarness::new(current), session, Some(response)).await;
        assert!(get_pending_input_batches(session.state.as_ref()).is_empty());
        assert_eq!(
            effects.lock().unwrap().as_slice(),
            [("valid".into(), input("valid"))]
        );
        assert_eq!(
            policies.lock().unwrap().as_slice(),
            [("valid".into(), input("valid"))],
            "invalid stored input never enters a policy callback"
        );
        assert_eq!(results(&session, "schema-changed").len(), 1);
        assert_eq!(results(&session, "schema-valid").len(), 1);
        assert!(
            matches!(results(&session,"schema-changed")[0],ToolResultOutput::ErrorText {value} if value.contains("approved input is no longer valid") && !value.contains("stored-input-marker"))
        );
        let action_results: Vec<_> = events
            .lock()
            .unwrap()
            .iter()
            .filter(|event| {
                event["type"] == "action.result"
                    && event["data"]["result"]["callId"] == "schema-changed"
            })
            .cloned()
            .collect();
        assert_eq!(action_results.len(), 1);
        assert!(
            action_results[0]
                .to_string()
                .contains("approved input is no longer valid")
        );
        let session = checkpoint_and_reopen(session).await;
        assert_eq!(results(&session, "schema-changed").len(), 1);
        assert_eq!(effects.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn approved_compatible_or_unconstrained_schema_keeps_stored_values_without_defaults_or_coercion()
 {
    for schema in [
        json!({}),
        json!({"type":"object","properties":{"count":{"type":"integer"},"region":{"type":"string","default":"must-not-be-inserted"}}}),
    ] {
        let effects = Calls::default();
        let policies = Calls::default();
        let events = Arc::new(Mutex::new(Vec::new()));
        let original = configured(
            &effects,
            &policies,
            &events,
            Arc::new(AtomicBool::new(false)),
        );
        let session = park(&original).await;
        let mut current = original;
        current.tools.get_mut("changed").unwrap().input_schema =
            serde_json::from_value(schema).unwrap();
        let response = approve(&session);
        let session = drive(&ToolLoopHarness::new(current), session, Some(response)).await;
        let mut expected: Vec<(String, Value)> = vec![
            ("changed".into(), input("changed")),
            ("valid".into(), input("valid")),
        ];
        expected.sort_by(|a, b| a.0.cmp(&b.0));
        let mut actual = effects.lock().unwrap().clone();
        actual.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(actual, expected);
        assert_eq!(policies.lock().unwrap().len(), 2);
        assert_eq!(results(&session, "schema-changed").len(), 1);
    }
}
