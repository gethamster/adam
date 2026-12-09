//! Provider call identities are normalized before actual execution, approval and publication.
use super::*;
use adam_definitions::approval::ApprovalResponseDecision;
use adam_protocol::{AttributedInputResponse, SessionAuthContext};
use futures::StreamExt;

type Effects = StdArc<PlMutex<Vec<(String, JsonValue)>>>;

fn record_tool(name: &str, approval: Option<Approval>) -> (HarnessToolDefinition, Effects) {
    let effects: Effects = StdArc::default();
    let observed = effects.clone();
    let mut tool = HarnessToolDefinition::new(
        name,
        "Record the actual call",
        object(json!({"type":"object"})),
    );
    tool.approval = approval;
    tool.execute = Some(HarnessToolDefinition::execute_fn(move |input, options| {
        let effects = observed.clone();
        async move {
            effects
                .lock()
                .push((options.tool_call_id.clone(), input.clone()));
            Ok(ToolOutcome::Value(json!({"completed":input})))
        }
    }));
    (tool, effects)
}

fn streamed(id: &str, value: u64) -> Vec<ModelStreamPart> {
    let input = json!({"value":value});
    vec![
        ModelStreamPart::ToolInputStart {
            id: id.into(),
            tool_name: "record".into(),
            provider_executed: false,
        },
        ModelStreamPart::ToolInputDelta {
            id: id.into(),
            delta: format!("{{\"value\":{value}"),
        },
        ModelStreamPart::ToolInputDelta {
            id: id.into(),
            delta: "}".into(),
        },
        ModelStreamPart::ToolInputEnd { id: id.into() },
        ModelStreamPart::ToolCall {
            tool_call_id: id.into(),
            tool_name: "record".into(),
            input: input.clone(),
            raw_input: format!("{{ \"value\": {value} }}"),
            provider_executed: false,
            invalid: None,
            provider_metadata: Some(object(json!({"fixture":{"opaque":"call-signature"}}))),
        },
    ]
}

fn action_ids(events: &EventCollector) -> Vec<String> {
    events
        .events
        .lock()
        .iter()
        .filter_map(|event| match event {
            StreamEventBody::ActionsRequested(data) => Some(
                data.actions
                    .iter()
                    .map(|action| action.call_id().to_owned())
                    .collect::<Vec<_>>(),
            ),
            _ => None,
        })
        .flatten()
        .collect()
}
fn result_ids(events: &EventCollector) -> Vec<String> {
    events
        .events
        .lock()
        .iter()
        .filter_map(|event| match event {
            StreamEventBody::ActionResult(data) => Some(data.result.call_id().to_owned()),
            _ => None,
        })
        .collect()
}
fn parts(session: &HarnessSession, kind: &str) -> Vec<JsonValue> {
    history_json(session)
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|message| message["content"].as_array())
        .flatten()
        .filter(|part| part["type"] == kind)
        .cloned()
        .collect()
}

/// The original transport carries opaque content and paid Finish metadata through the adapter.
struct CallsModel {
    requests: PlMutex<Vec<ModelRequest>>,
}
impl LanguageModel for CallsModel {
    fn provider(&self) -> &str {
        "eve-mock"
    }
    fn model_id(&self) -> &str {
        "test-model"
    }
    fn is_mock(&self) -> bool {
        true
    }
    fn stream(
        &self,
        request: ModelRequest,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<ModelStream>> {
        let index = {
            let mut requests = self.requests.lock();
            requests.push(request);
            requests.len() - 1
        };
        let mut output = if index == 0 {
            let mut output = vec![
                ModelStreamPart::ResponseMetadata(adam_model::ResponseMetadata {
                    id: Some("unchanged-provider-response".into()),
                    model_id: Some("unchanged-provider-model".into()),
                    timestamp: Some("2026-11-20T00:00:00Z".into()),
                }),
                ModelStreamPart::Custom {
                    kind: "fixture.opaque".into(),
                    provider_metadata: Some(object(json!({"signature":"custom-signature"}))),
                },
                ModelStreamPart::ReasoningStart {
                    id: "reasoning".into(),
                    provider_metadata: Some(object(
                        json!({"anthropic":{"signature":"reasoning-signature"}}),
                    )),
                },
                ModelStreamPart::ReasoningDelta {
                    id: "reasoning".into(),
                    delta: "Keep the signed block.".into(),
                },
                ModelStreamPart::ReasoningEnd {
                    id: "reasoning".into(),
                    provider_metadata: None,
                },
            ];
            output.extend(streamed("repeat", 1));
            output.extend(streamed("repeat", 2));
            output
        } else {
            assert_eq!(index, 1, "only one later provider response is expected");
            vec![tool_call("repeat", "record", json!({"value":3}))]
        };
        output.push(ModelStreamPart::Finish {
            finish_reason: FinishReason::ToolCalls,
            usage: usage(7, 3),
            provider_metadata: Some(object(
                json!({"fixture":{"receipt":"original-transport"},"gateway":{"cost":"0.125"}}),
            )),
        });
        Box::pin(async move {
            Ok(Box::pin(futures::stream::iter(output.into_iter().map(Ok))) as ModelStream)
        })
    }
}

async fn settle(harness: &ToolLoopHarness, mut result: StepResult) -> StepResult {
    for _ in 0..12 {
        if !result.next.is_continue() {
            return result;
        }
        result = harness.run_step(result.session, None).await.unwrap();
    }
    panic!("provider identity fixture did not reach its real boundary");
}

#[tokio::test]
async fn repeated_streamed_and_later_calls_keep_distinct_effects_and_the_original_transport() {
    let model = StdArc::new(CallsModel {
        requests: PlMutex::default(),
    });
    let transport: SharedModel = model.clone();
    let collector = EventCollector::new();
    let (tool, effects) = record_tool("record", None);
    let mut config = ToolLoopHarnessConfig::new(
        RunMode::Conversation,
        tool_map(vec![tool]),
        Arc::new(move |_, _| {
            let model = transport.clone();
            Box::pin(async move { Ok(model) })
        }),
    );
    config.handle_event = Some(collector.emit_fn());
    config.clock = Arc::new(TestClock);
    config.history_projector = Some(Arc::new(|messages, _| {
        messages
            .iter()
            .filter(|message| !serde_json::to_string(message).unwrap().contains("repeat_2"))
            .cloned()
            .collect()
    }));
    let mut session = test_session();
    session.history = messages(json!([
        {"role":"user","kind":"user","content":"Earlier completed work"},
        {"role":"assistant","content":[{"type":"tool-call","toolCallId":"repeat_2","toolName":"record","input":{"value":0}}]},
        {"role":"tool","content":[{"type":"tool-result","toolCallId":"repeat_2","toolName":"record","output":{"type":"text","value":"earlier-result"}}]},
    ])).into();
    let harness = ToolLoopHarness::new(config).with_provider_call_ids(
        crate::provider_call_ids::ProviderCallIds::for_session(&session).unwrap(),
    );
    let mut foreign = session.clone();
    foreign.session_id.push_str("-foreign");
    assert!(harness.run_step(foreign, None).await.is_err());
    assert!(effects.lock().is_empty());
    assert!(model.requests.lock().is_empty());
    let first = harness
        .run_step(session, Some(user_input("Record two distinct inputs")))
        .await
        .unwrap();
    assert!(first.next.is_continue());
    let mut actual = effects.lock().clone();
    actual.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        actual,
        vec![
            ("repeat".into(), json!({"value":1})),
            ("repeat_3".into(), json!({"value":2}))
        ]
    );
    assert_eq!(action_ids(&collector), ["repeat", "repeat_3"]);
    let inputs: Vec<_> = collector
        .events
        .lock()
        .iter()
        .filter_map(|event| match event {
            StreamEventBody::ActionInputAppended(data) => {
                Some((data.call_id.clone(), data.input_text_delta.clone()))
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        inputs,
        vec![
            ("repeat".into(), "{\"value\":1".into()),
            ("repeat".into(), "}".into()),
            ("repeat_3".into(), "{\"value\":2".into()),
            ("repeat_3".into(), "}".into())
        ]
    );
    let calls = parts(&first.session, "tool-call");
    for id in ["repeat", "repeat_3"] {
        let call = calls.iter().find(|part| part["toolCallId"] == id).unwrap();
        assert_eq!(
            call["providerOptions"]["fixture"]["opaque"],
            "call-signature"
        );
    }
    assert!(
        history_json(&first.session)
            .to_string()
            .contains("reasoning-signature")
    );
    let restored: HarnessSession =
        serde_json::from_value(serde_json::to_value(&first.session).unwrap()).unwrap();
    let later = harness.run_step(restored, None).await.unwrap();
    assert!(later.next.is_continue());
    assert_eq!(effects.lock().len(), 3);
    assert!(
        effects
            .lock()
            .contains(&("repeat_4".into(), json!({"value":3})))
    );
    assert_eq!(action_ids(&collector), ["repeat", "repeat_3", "repeat_4"]);
    let mut completed = result_ids(&collector);
    completed.sort();
    assert_eq!(completed, ["repeat", "repeat_3", "repeat_4"]);
    let requests = model.requests.lock();
    assert_eq!(requests.len(), 2);
    assert!(
        !serde_json::to_string(&requests[0].messages)
            .unwrap()
            .contains("repeat_2")
    );
    let second = serde_json::to_string(&requests[1].messages).unwrap();
    assert!(second.contains("repeat_3"));
    assert!(second.contains("reasoning-signature"));
    assert!(second.contains("custom-signature"));
    let totals = crate::turn_tag_state::get_session_token_usage(&later.session);
    assert_eq!((totals.input_tokens, totals.output_tokens), (14, 6));
    assert!(totals.saw_cost);
    assert_eq!(totals.cost_usd, 0.25);
}

#[tokio::test]
async fn provider_results_and_errors_follow_their_current_normalized_call_without_local_execution()
{
    let collector = EventCollector::new();
    let (tool, effects) = record_tool("web_search", None);
    let model = ScriptedModel::new(|_, index| {
        if index > 0 {
            assert_eq!(index, 1);
            return Ok(reply("Provider results consumed", FinishReason::Stop));
        }
        let mut output = Vec::new();
        for (query, result, error) in [
            ("first", json!({"hits":[1,2]}), false),
            ("second", json!({"error":"provider refused"}), true),
        ] {
            output.push(ModelStreamPart::ToolCall {
                tool_call_id: "provider".into(),
                tool_name: "web_search".into(),
                input: json!({"query":query}),
                raw_input: format!("{{\"query\":\"{query}\"}}"),
                provider_executed: true,
                invalid: None,
                provider_metadata: Some(object(json!({"opaque":{"signature":query}}))),
            });
            output.push(ModelStreamPart::ToolResult {
                tool_call_id: "provider".into(),
                tool_name: "web_search".into(),
                result,
                is_error: error,
            });
        }
        output.push(finish(FinishReason::Stop, usage(2, 1)));
        Ok(output)
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![tool]),
        &model,
        &collector,
    ));
    let result = harness
        .run_step(test_session(), Some(user_input("Search twice")))
        .await
        .unwrap();
    let result = settle(&harness, result).await;
    assert_eq!(model.calls(), 2);
    assert!(result.next.is_park());
    assert!(effects.lock().is_empty());
    assert_eq!(action_ids(&collector), ["provider", "provider_2"]);
    assert_eq!(result_ids(&collector), ["provider", "provider_2"]);
    let calls = parts(&result.session, "tool-call");
    assert_eq!(
        calls
            .iter()
            .map(|part| part["toolCallId"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["provider", "provider_2"]
    );
    assert_eq!(calls[0]["input"], json!({"query":"first"}));
    assert_eq!(calls[1]["input"], json!({"query":"second"}));
    let completed = parts(&result.session, "tool-result");
    assert_eq!(completed[0]["toolCallId"], "provider");
    assert_eq!(completed[1]["toolCallId"], "provider_2");
    assert!(completed[0].to_string().contains("hits"));
    assert!(completed[1].to_string().contains("provider refused"));
}

fn actor(id: &str) -> SessionAuthContext {
    serde_json::from_value(
        json!({"authenticator":"fixture","principalId":id,"principalType":"user","attributes":{}}),
    )
    .unwrap()
}
fn responder_context() -> adam_context::SharedContext {
    let context = test_context();
    context
        .lock()
        .set(&adam_context::keys::SESSION_ID_KEY, "sess-test".to_string());
    context
        .lock()
        .set(&adam_context::keys::AUTH_KEY, Some(actor("alice")));
    context.lock().set(
        &adam_context::keys::INITIATOR_AUTH_KEY,
        Some(actor("alice")),
    );
    context.lock().set(
        &adam_context::keys::SESSION_KEY,
        adam_context::keys::Session {
            session_id: "sess-test".into(),
            auth: adam_protocol::SessionAuth {
                current: Some(actor("alice")),
                initiator: Some(actor("alice")),
            },
            parent: None,
            turn: adam_protocol::SessionTurn {
                id: "turn_0".into(),
                sequence: 0,
            },
        },
    );
    context
}
fn answer(requests: &[adam_protocol::InputRequest], principal: &str) -> StepInput {
    StepInput {
        attributed_input_responses: Some(
            requests
                .iter()
                .map(|request| AttributedInputResponse {
                    source_delivery_id: None,
                    auth: Some(actor(principal)),
                    response: InputResponse {
                        request_id: request.request_id.clone(),
                        option_id: Some("approve".into()),
                        text: None,
                    },
                })
                .collect(),
        ),
        ..Default::default()
    }
}
fn pending(session: &HarnessSession) -> Vec<adam_protocol::InputRequest> {
    crate::pending_input_batches::get_pending_input_batches(session.state.as_ref())
        .into_iter()
        .flat_map(|batch| batch.requests)
        .collect()
}

#[tokio::test]
async fn collided_approvals_keep_their_recorded_call_and_responder_through_resume_and_stale_answers()
 {
    let decisions = StdArc::new(PlMutex::new(Vec::new()));
    let checked = decisions.clone();
    let approval = Approval::Configured {
        request: Approval::always().request_policy().clone(),
        response: Some(Arc::new(move |context| {
            checked.lock().push((
                context.responder.principal_id.clone(),
                context.request.call_id.clone(),
            ));
            assert_eq!(
                context.request.principal.as_ref().unwrap().principal_id,
                "alice"
            );
            Box::pin(async move {
                Ok(if context.responder.principal_id == "alice" {
                    ApprovalResponseDecision::Allowed
                } else {
                    ApprovalResponseDecision::Rejected {
                        reason: "The original requester must approve".into(),
                    }
                })
            })
        })),
    };
    let (tool, effects) = record_tool("record", Some(approval));
    let model = ScriptedModel::new(|_, index| {
        Ok(match index {
            0 => vec![
                tool_call("gate", "record", json!({"value":1})),
                tool_call("gate", "record", json!({"value":2})),
                finish(FinishReason::ToolCalls, usage(1, 1)),
            ],
            2 => vec![
                tool_call("gate", "record", json!({"value":3})),
                finish(FinishReason::ToolCalls, usage(1, 1)),
            ],
            1 | 3 => reply("Accepted recorded calls", FinishReason::Stop),
            _ => panic!("Unexpected provider request"),
        })
    });
    let collector = EventCollector::new();
    let context = responder_context();
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![tool]),
        &model,
        &collector,
    ));
    let first = adam_context::scoped(
        context.clone(),
        harness.run_step(test_session(), Some(user_input("Prepare two gated calls"))),
    )
    .await
    .unwrap();
    assert!(first.next.is_park());
    let requests = pending(&first.session);
    assert_eq!(requests.len(), 2);
    assert_eq!(
        requests
            .iter()
            .map(|request| request.action.call_id.as_str())
            .collect::<Vec<_>>(),
        ["gate", "gate_2"]
    );
    assert_ne!(requests[0].request_id, requests[1].request_id);
    assert!(effects.lock().is_empty());
    let refused = adam_context::scoped(
        context.clone(),
        harness.run_step(first.session, Some(answer(&requests, "bob"))),
    )
    .await
    .unwrap();
    let refused = adam_context::scoped(context.clone(), settle(&harness, refused)).await;
    assert!(refused.next.is_park());
    assert_eq!(pending(&refused.session), requests);
    assert!(effects.lock().is_empty());
    assert_eq!(model.calls(), 1);
    let restored: HarnessSession =
        serde_json::from_value(serde_json::to_value(refused.session).unwrap()).unwrap();
    let accepted = adam_context::scoped(
        context.clone(),
        harness.run_step(restored, Some(answer(&requests, "alice"))),
    )
    .await
    .unwrap();
    let accepted = adam_context::scoped(context.clone(), settle(&harness, accepted)).await;
    assert!(accepted.next.is_park());
    assert!(pending(&accepted.session).is_empty());
    assert_eq!(effects.lock().len(), 2);
    let mut ids = effects
        .lock()
        .iter()
        .map(|(id, _)| id.clone())
        .collect::<Vec<_>>();
    ids.sort();
    assert_eq!(ids, ["gate", "gate_2"]);
    assert_eq!(model.calls(), 2);
    let stale = adam_context::scoped(
        context.clone(),
        harness.run_step(accepted.session, Some(answer(&requests, "alice"))),
    )
    .await
    .unwrap();
    let stale = adam_context::scoped(context.clone(), settle(&harness, stale)).await;
    assert!(stale.next.is_park());
    assert_eq!(effects.lock().len(), 2);
    assert!(pending(&stale.session).is_empty());
    assert_eq!(
        model.calls(),
        2,
        "settled native answers cannot become a new request"
    );
    let fresh = adam_context::scoped(
        context.clone(),
        harness.run_step(stale.session, Some(user_input("Request another gate"))),
    )
    .await
    .unwrap();
    let third = pending(&fresh.session);
    assert_eq!(third.len(), 1);
    assert_eq!(third[0].action.call_id, "gate_3");
    assert!(
        !requests
            .iter()
            .any(|request| request.request_id == third[0].request_id)
    );
    let last = adam_context::scoped(
        context.clone(),
        harness.run_step(fresh.session, Some(answer(&third, "alice"))),
    )
    .await
    .unwrap();
    let last = adam_context::scoped(context.clone(), settle(&harness, last)).await;
    assert!(last.next.is_park());
    assert_eq!(effects.lock().len(), 3);
    assert!(
        effects
            .lock()
            .contains(&("gate_3".into(), json!({"value":3})))
    );
    let decided = decisions.lock();
    assert!(decided.contains(&("bob".into(), "gate".into())));
    assert!(decided.contains(&("alice".into(), "gate_2".into())));
    assert_eq!(action_ids(&collector), ["gate", "gate_2", "gate_3"]);
}

#[tokio::test]
async fn overlapping_indistinguishable_input_streams_never_execute_a_guessed_call() {
    let (tool, effects) = record_tool("record", None);
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, _| {
        Ok(vec![
            ModelStreamPart::ToolInputStart {
                id: "ambiguous".into(),
                tool_name: "record".into(),
                provider_executed: false,
            },
            ModelStreamPart::ToolInputStart {
                id: "ambiguous".into(),
                tool_name: "record".into(),
                provider_executed: false,
            },
            tool_call("ambiguous", "record", json!({"value":"must not execute"})),
            finish(FinishReason::ToolCalls, usage(1, 1)),
        ])
    });
    let outcome = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![tool]),
        &model,
        &collector,
    ))
    .run_step(test_session(), Some(user_input("Reject ambiguous routing")))
    .await;
    assert!(effects.lock().is_empty());
    assert_eq!(
        model.calls(),
        crate::model_call_recovery::MODEL_CALL_RECOVERY_MAX_FAILURES as usize + 1
    );
    assert!(!collector.events.lock().iter().any(|event|matches!(event,StreamEventBody::ActionResult(data) if data.status==adam_protocol::ActionResultStatus::Completed)));
    if let Ok(result) = outcome {
        assert!(
            !history_json(&result.session)
                .to_string()
                .contains("must not execute")
        );
    }
}

struct ReferenceSink {
    current_run: String,
    lookup: crate::usage_handoff::ProviderCallLookup,
}
impl crate::usage_handoff::SessionDeliveryDecisionSink for ReferenceSink {
    fn provider_call_owner(&self) -> Option<crate::usage_handoff::ProviderCallOwner> {
        Some(crate::usage_handoff::ProviderCallOwner {
            run_id: self.current_run.clone(),
            step_id: "current".into(),
            attempt: 1,
        })
    }
    fn lookup_provider_call<'a>(
        &'a self,
        _id: &'a str,
        _parent: Option<&'a str>,
        _name: &'a str,
    ) -> futures::future::BoxFuture<
        'a,
        crate::HarnessResult<crate::usage_handoff::ProviderCallLookup>,
    > {
        Box::pin(async { Ok(self.lookup.clone()) })
    }
    fn record(
        &self,
        _input: &crate::types::StepInput,
        _decision: crate::usage_handoff::SessionDeliveryDecision,
    ) -> crate::HarnessResult<()> {
        Ok(())
    }
}

#[tokio::test]
async fn native_reference_validation_preserves_ids_and_refuses_foreign_or_ambiguous_sources() {
    use crate::usage_handoff::{
        ProviderCallDescriptor, ProviderCallLookup, ProviderCallOwner, ProviderCallSource,
        UsageHandoffCapture,
    };
    for case in 0..12 {
        let owner = ProviderCallOwner {
            run_id: if case == 4 { "foreign" } else { "session" }.into(),
            step_id: "original".into(),
            attempt: 1,
        };
        let source = ProviderCallSource {
            request: adam_protocol::RuntimeActionRequest::ToolCall {
                call_id: if case == 8 { "other" } else { "prior" }.into(),
                parent_call_id: (case == 6).then(|| "foreign-parent".into()),
                tool_name: if case == 5 { "other" } else { "provider" }.into(),
                input: object(json!({"original":true})),
            },
            sequence: 0,
            step_index: 0,
            turn_id: "original-turn".into(),
        };
        let descriptor = ProviderCallDescriptor::from_native(source, owner);
        let lookup = match case {
            1 => ProviderCallLookup::Pending(descriptor),
            2 => ProviderCallLookup::Unavailable,
            3 => ProviderCallLookup::Absent,
            _ => ProviderCallLookup::Settled(descriptor),
        };
        let capture = UsageHandoffCapture::new("session")
            .unwrap()
            .with_delivery_decision_sink(StdArc::new(ReferenceSink {
                current_run: if case == 7 { "foreign" } else { "session" }.into(),
                lookup,
            }));
        capture.scope(async {
            let ids = crate::provider_call_ids::ProviderCallIds::new("session", ["prior".into()]).unwrap();
            let part = ModelStreamPart::ToolResult {
                tool_call_id: "prior".into(), tool_name: "provider".into(),
                result: json!({"original":"unchanged"}), is_error: false,
            };
            let introduction = json!({"role":"assistant","content":[{
                "type":"tool-call","toolCallId":"prior","toolName":if case==10 {"different"} else {"provider"},
                "input":{},"providerExecuted":case!=11
            }]});
            let messages = if case == 9 {
                serde_json::from_value(json!([introduction.clone(),introduction])).unwrap()
            } else if case >= 10 {
                serde_json::from_value(json!([introduction])).unwrap()
            } else { vec![] };
            let stream = futures::stream::iter(vec![Ok(part.clone()), Ok(part.clone())]).boxed();
            let output: Vec<_> = ids.normalize_with_history(stream, &messages).collect().await;
            assert_eq!(output[0].is_ok(), case < 2, "case {case}");
            if case < 2 {
                assert_eq!(output[0].as_ref().unwrap(), &part);
                assert!(output[1].is_err(), "one source reference per response");
                let next = futures::stream::iter(vec![Ok(ModelStreamPart::ToolCall {
                    tool_call_id: "prior".into(), tool_name: "provider".into(), input: json!({}),
                    raw_input: "{}".into(), provider_executed: true, invalid: None, provider_metadata: None,
                })]).boxed();
                let next: Vec<_> = ids.normalize(next).collect().await;
                assert!(matches!(&next[0], Ok(ModelStreamPart::ToolCall{tool_call_id,..}) if tool_call_id=="prior_2"));
            } else { assert_eq!(output.len(), 1); }
        }).await;
    }
}
