use super::*;

fn abandoned(events: &EventCollector) -> Vec<StreamEventBody> {
    events.events.lock().iter().filter(|event| matches!(event,
        StreamEventBody::ActionResult(data) if data.error.as_ref().is_some_and(|error| error.code == "MODEL_CALL_ATTEMPT_ABANDONED")))
        .cloned().collect()
}

#[tokio::test]
async fn partial_input_settles_before_short_retry_and_outer_reissue_without_synthetic_history() {
    for effect in [FailureEffect::None, FailureEffect::Unknown] {
        let collector = EventCollector::new();
        let observed = collector.clone();
        let model = StreamingModel::new(move |_, index| {
            if index == 0 {
                Ok(Box::pin(futures::stream::iter(vec![
                    Ok(ModelStreamPart::ToolInputStart {
                        id: "incomplete".into(),
                        tool_name: "write".into(),
                        provider_executed: false,
                    }),
                    Ok(ModelStreamPart::ToolInputDelta {
                        id: "incomplete".into(),
                        delta: "{\"path\":\"".into(),
                    }),
                    Err(ModelError::call_failed(
                        "reply interrupted",
                        effect,
                        true,
                        None,
                    )),
                ])) as ModelStream)
            } else {
                assert_eq!(
                    abandoned(&observed).len(),
                    1,
                    "settle before calling replacement model"
                );
                Ok(parts_stream(reply("Recovered.", FinishReason::Stop)))
            }
        });
        let mut config = streaming_config(HarnessToolMap::new(), &model, collector.emit_fn());
        config.clock = StdArc::new(RecordingClock::default());
        let result = ToolLoopHarness::new(config)
            .run_step(test_session(), Some(user_input("Write once.")))
            .await
            .unwrap();
        assert!(result.next.is_park());
        assert_eq!(model.calls(), 2);
        assert_eq!(abandoned(&collector).len(), 1);
        for index in 0..2 {
            assert!(!model.prompt(index).contains("MODEL_CALL_ATTEMPT_ABANDONED"));
            assert!(!model.prompt(index).contains("without a confirmed outcome"));
        }
        assert!(
            !history_json(&result.session)
                .to_string()
                .contains("MODEL_CALL_ATTEMPT_ABANDONED")
        );
    }
}

#[tokio::test]
async fn interrupted_inline_result_survives_while_only_the_unanswered_provider_call_is_abandoned() {
    let runs = StdArc::new(AtomicUsize::new(0));
    let collector = EventCollector::new();
    let observed = collector.clone();
    let model = StreamingModel::new(move |_, index| {
        Ok(if index == 0 {
            let mut provider = tool_call(
                "provider-unconfirmed",
                "web_search",
                json!({"query":"weather"}),
            );
            if let ModelStreamPart::ToolCall {
                provider_executed, ..
            } = &mut provider
            {
                *provider_executed = true;
            }
            let mut parts = vec![
                Ok(tool_call("call-write", "write", json!({}))),
                Ok(provider),
            ];
            parts.extend(text_parts("A partial reply").into_iter().map(Ok));
            parts.push(Err(lost_reply()));
            Box::pin(futures::stream::iter(parts)) as ModelStream
        } else {
            assert_eq!(abandoned(&observed).len(), 1);
            parts_stream(reply("Written once.", FinishReason::Stop))
        })
    });
    let harness = ToolLoopHarness::new(streaming_config(
        tool_map(vec![counting_tool("write", &runs)]),
        &model,
        collector.emit_fn(),
    ));
    let first = harness
        .run_step(test_session(), Some(user_input("Write once.")))
        .await
        .unwrap();
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    assert!(matches!(first.next, StepNext::Continue));
    let abandoned = abandoned(&collector);
    assert_eq!(abandoned.len(), 1);
    let StreamEventBody::ActionResult(data) = &abandoned[0] else {
        unreachable!()
    };
    assert_eq!(data.result.call_id(), "provider-unconfirmed");
    assert!(
        data.error
            .as_ref()
            .unwrap()
            .message
            .contains("without a confirmed outcome")
    );
    assert!(history_json(&first.session).to_string().contains("written"));
    assert!(
        !history_json(&first.session)
            .to_string()
            .contains("without a confirmed outcome")
    );
    assert!(
        !history_json(&first.session)
            .to_string()
            .contains("MODEL_CALL_ATTEMPT_ABANDONED")
    );
    let second = harness.run_step(first.session, None).await.unwrap();
    assert!(second.next.is_park());
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    assert_eq!(model.calls(), 2);
    assert!(model.prompt(1).contains("written"));
    assert!(!model.prompt(1).contains("provider-unconfirmed"));
    assert_eq!(collector.events.lock().iter().filter(|event| matches!(event,StreamEventBody::ActionResult(data) if data.result.call_id()=="call-write")).count(), 1);
}
