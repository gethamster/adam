//! `harness/tool-loop.test.ts` stream-ordering cases: tool calls and results the model stream
//! carries (eve's AI SDK executes tools mid-stream, so their results arrive as `tool-result`
//! parts) are published as they stream, in stream order. eve's "multiple assistant groups" case
//! reads the groups from the response messages; adam has only the stream, so the same groups are
//! streamed.

use super::*;

fn weather_call(id: &str, city: &str) -> ModelStreamPart {
    tool_call(id, "get_weather", json!({ "city": city }))
}

fn weather_result(id: &str, condition: &str, temperature: &str) -> ModelStreamPart {
    ModelStreamPart::ToolResult {
        tool_call_id: id.into(),
        tool_name: "get_weather".into(),
        result: json!({ "condition": condition, "temperature": temperature }),
        is_error: false,
    }
}

fn text_block(id: &str, text: &str) -> Vec<ModelStreamPart> {
    vec![
        ModelStreamPart::TextStart {
            id: id.into(),
            provider_metadata: None,
        },
        ModelStreamPart::TextDelta {
            id: id.into(),
            delta: text.into(),
        },
        ModelStreamPart::TextEnd {
            id: id.into(),
            provider_metadata: None,
        },
    ]
}

async fn run_stream(parts: Vec<ModelStreamPart>) -> StdArc<EventCollector> {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(move |_, _| Ok(parts.clone()));
    // eve declares `get_weather` on the session agent only; the stream carries its results.
    let declared = HarnessToolDefinition::new(
        "get_weather",
        "Get weather for one city",
        object(json!({ "type": "object" })),
    );
    let result = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![declared]),
        &model,
        &collector,
    ))
    .run_step(
        test_session(),
        Some(user_input("Get the weather for two cities")),
    )
    .await
    .unwrap();
    assert!(
        result.next.is_park(),
        "{:?} {:?} {:#}",
        result.next,
        collector.compatibility_types(),
        history_json(&result.session)
    );
    collector
}

fn requested_call_ids(collector: &EventCollector) -> Vec<Vec<String>> {
    collector
        .events
        .lock()
        .iter()
        .filter(|event| event.event_type() == "actions.requested")
        .map(|event| {
            serde_json::to_value(event).unwrap()["data"]["actions"]
                .as_array()
                .unwrap()
                .iter()
                .map(|action| action["callId"].as_str().unwrap().to_string())
                .collect()
        })
        .collect()
}

fn result_call_ids(collector: &EventCollector) -> Vec<String> {
    collector
        .events
        .lock()
        .iter()
        .filter(|event| event.event_type() == "action.result")
        .map(|event| {
            serde_json::to_value(event).unwrap()["data"]["result"]["callId"]
                .as_str()
                .unwrap()
                .to_string()
        })
        .collect()
}

#[tokio::test]
async fn emits_each_streamed_tool_call_before_its_later_result() {
    let mut parts = text_block("text-1", "I'll grab those now.");
    parts.extend([
        weather_call("call-1", "New York"),
        weather_result("call-1", "Sunny", "72 F"),
        weather_call("call-2", "Los Angeles"),
        weather_result("call-2", "Cloudy", "68 F"),
    ]);
    parts.extend(text_block(
        "text-2",
        "New York is 72 F and Los Angeles is 68 F.",
    ));
    parts.push(finish(FinishReason::Stop, ModelUsage::default()));

    let collector = run_stream(parts).await;
    assert_eq!(
        collector.compatibility_types(),
        vec![
            "session.started",
            "turn.started",
            "message.received",
            "step.started",
            "message.completed",
            "actions.requested",
            "action.result",
            "actions.requested",
            "action.result",
            "message.completed",
            "step.completed",
            "turn.completed",
            "session.waiting",
        ]
    );
    assert_eq!(
        requested_call_ids(&collector),
        vec![vec!["call-1".to_string()], vec!["call-2".to_string()]]
    );
}

#[tokio::test]
async fn emits_parallel_tool_calls_incrementally_and_preserves_stream_result_order() {
    let mut parts = text_block("text-1", "I'll grab those now.");
    parts.extend([
        weather_call("call-1", "New York"),
        weather_call("call-2", "Los Angeles"),
        weather_result("call-2", "Cloudy", "68 F"),
        weather_result("call-1", "Sunny", "72 F"),
    ]);
    parts.extend(text_block(
        "text-2",
        "New York is 72 F and Los Angeles is 68 F.",
    ));
    parts.push(finish(FinishReason::Stop, ModelUsage::default()));

    let collector = run_stream(parts).await;
    assert_eq!(
        requested_call_ids(&collector),
        vec![vec!["call-1".to_string()], vec!["call-2".to_string()]]
    );
    assert_eq!(result_call_ids(&collector), vec!["call-2", "call-1"]);
}

#[tokio::test]
async fn emits_each_tool_call_as_it_streams_across_multiple_assistant_groups() {
    let mut parts = text_block("text-1", "I'll check New York first.");
    parts.extend([
        weather_call("call-1", "New York"),
        weather_result("call-1", "Sunny", "72 F"),
    ]);
    parts.extend(text_block("text-2", "Now I'll check Los Angeles."));
    parts.extend([
        weather_call("call-2", "Los Angeles"),
        weather_result("call-2", "Cloudy", "68 F"),
    ]);
    parts.extend(text_block(
        "text-3",
        "New York is 72 F and Los Angeles is 68 F.",
    ));
    parts.push(finish(FinishReason::Stop, ModelUsage::default()));

    let collector = run_stream(parts).await;
    assert_eq!(
        collector.compatibility_types(),
        vec![
            "session.started",
            "turn.started",
            "message.received",
            "step.started",
            "message.completed",
            "actions.requested",
            "action.result",
            "message.completed",
            "actions.requested",
            "action.result",
            "message.completed",
            "step.completed",
            "turn.completed",
            "session.waiting",
        ]
    );
    assert_eq!(
        requested_call_ids(&collector),
        vec![vec!["call-1".to_string()], vec!["call-2".to_string()]]
    );
}

#[tokio::test]
async fn preserves_custom_boundaries_between_signed_reasoning_after_serialized_recovery() {
    let model = ScriptedModel::new(|request, index| {
        if index > 0 {
            let expected=request.messages.iter().find_map(|message|match message {ModelMessage::Assistant {content:adam_protocol::AssistantMessageContent::Parts(parts),..} if parts.iter().any(|part|matches!(part,adam_protocol::AssistantContentPart::Custom {kind,..} if kind=="anthropic.fallback"))=>Some(parts),_=>None}).expect("recovered custom history must reach the second model request");
            let wire = serde_json::to_value(expected).unwrap();
            assert_eq!(
                wire.as_array()
                    .unwrap()
                    .iter()
                    .map(|part| part["type"].as_str().unwrap())
                    .collect::<Vec<_>>(),
                vec![
                    "custom",
                    "reasoning",
                    "custom",
                    "reasoning",
                    "custom",
                    "text"
                ]
            );
            assert_eq!(
                wire[1]["providerOptions"]["anthropic"]["signature"],
                "sig-a"
            );
            assert_eq!(wire[2]["kind"], "anthropic.fallback");
            assert_eq!(
                wire[3]["providerOptions"]["anthropic"]["signature"],
                "sig-b"
            );
            assert_eq!(
                wire[4]["providerOptions"]["future"]["opaque"],
                json!([1, null, true])
            );
            return Ok(reply("Recovered", FinishReason::Stop));
        }
        let mut parts = vec![ModelStreamPart::Custom {
            kind: "anthropic.message_start".into(),
            provider_metadata: Some(object(
                json!({"anthropic":{"usage":{"input_tokens":99999999}}}),
            )),
        }];
        for (id, text, signature) in [("a", "first", "sig-a"), ("b", "second", "sig-b")] {
            parts.extend([
                ModelStreamPart::ReasoningStart {
                    id: id.into(),
                    provider_metadata: None,
                },
                ModelStreamPart::ReasoningDelta {
                    id: id.into(),
                    delta: text.into(),
                },
                ModelStreamPart::ReasoningEnd {
                    id: id.into(),
                    provider_metadata: Some(object(json!({"anthropic":{"signature":signature}}))),
                },
            ]);
            if id == "a" {
                parts.push(ModelStreamPart::Custom {kind:"anthropic.fallback".into(),provider_metadata:Some(object(json!({"anthropic":{"type":"fallback","from":{"model":"first"},"to":{"model":"second"}}})))});
            }
        }
        parts.push(ModelStreamPart::Custom {
            kind: "future.opaque".into(),
            provider_metadata: Some(object(json!({"future":{"opaque":[1,null,true]}}))),
        });
        parts.extend(text_block("answer", "Done"));
        parts.push(finish(FinishReason::Stop, usage(7, 3)));
        Ok(parts)
    });
    let collector = EventCollector::new();
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));
    let first = harness
        .run_step(test_session(), Some(user_input("Start")))
        .await
        .unwrap();
    assert_eq!(first.session.compaction.last_known_input_tokens, Some(7));
    let serialized = serde_json::to_value(first.session).unwrap();
    let restored: HarnessSession = serde_json::from_value(serialized.clone()).unwrap();
    assert_eq!(serde_json::to_value(&restored).unwrap(), serialized);
    harness
        .run_step(restored, Some(user_input("Continue")))
        .await
        .unwrap();
    assert_eq!(model.calls(), 2);
    assert!(collector.events.lock().iter().all(|event| !matches!(
        event,
        StreamEventBody::ActionsRequested(_) | StreamEventBody::ActionResult(_)
    )));
}
