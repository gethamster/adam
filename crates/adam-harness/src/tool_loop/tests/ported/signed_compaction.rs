//! vercel/ai#21264: provider metadata survives the durable model-message projection.
use super::*;

#[tokio::test]
async fn signed_compaction_survives_history_serialization_and_next_turn() {
    let collector = EventCollector::new();
    let metadata =
        object(json!({"anthropic":{"type":"compaction","signature":"opaque-signature"}}));
    let expected = metadata.clone();
    let model = ScriptedModel::new(move |_, index| {
        if index > 0 {
            return Ok(reply("Continued.", FinishReason::Stop));
        }
        Ok(vec![
            ModelStreamPart::TextStart {
                id: "compaction".into(),
                provider_metadata: Some(metadata.clone()),
            },
            ModelStreamPart::TextDelta {
                id: "compaction".into(),
                delta: "Summary.".into(),
            },
            ModelStreamPart::TextEnd {
                id: "compaction".into(),
                provider_metadata: None,
            },
            finish(FinishReason::Other, ModelUsage::default()),
        ])
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));
    let result = harness
        .run_step(test_session(), Some(user_input("Summarize")))
        .await
        .unwrap();
    let restored: HarnessSession =
        serde_json::from_value(serde_json::to_value(result.session).unwrap()).unwrap();
    harness
        .run_step(restored, Some(user_input("Continue")))
        .await
        .unwrap();
    let requests = model.requests.lock();
    let content = serde_json::to_value(&requests[1].messages).unwrap();
    let assistant = content
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["role"] == "assistant")
        .unwrap();
    assert_eq!(assistant["content"][0]["text"], "Summary.");
    assert_eq!(assistant["content"][0]["providerOptions"], json!(expected));
}

#[tokio::test]
async fn empty_compaction_does_not_create_an_empty_durable_assistant_block() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, _| {
        let mut parts = vec![
            ModelStreamPart::TextStart {
                id: "empty".into(),
                provider_metadata: Some(object(json!({"anthropic":{"type":"compaction"}}))),
            },
            ModelStreamPart::TextEnd {
                id: "empty".into(),
                provider_metadata: None,
            },
        ];
        parts.extend(reply("Done.", FinishReason::Stop));
        Ok(parts)
    });
    let result = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    ))
    .run_step(test_session(), Some(user_input("hi")))
    .await
    .unwrap();
    let history = history_json(&result.session);
    let assistant = history
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["role"] == "assistant")
        .unwrap();
    assert_eq!(assistant["content"].as_array().unwrap().len(), 1);
    assert_eq!(assistant["content"][0]["text"], "Done.");
}
