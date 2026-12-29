//! Known context overflow stops one turn without losing its input or completed summary spend.
use super::manual_compaction::is_summary;
use super::*;
use crate::turn_tag_state::get_turn_usage_state;

fn limited_session(window: Option<u64>, threshold: u64, policy: &str) -> HarnessSession {
    let mut session = test_session();
    session
        .agent
        .model_reference
        .as_mut()
        .unwrap()
        .model
        .context_window_tokens = window;
    session.agent.system = policy.into();
    session.compaction.threshold = threshold;
    session
}

fn kinds(collector: &EventCollector, kind: &str) -> usize {
    collector
        .types()
        .iter()
        .filter(|actual| **actual == kind)
        .count()
}

fn failure_code(collector: &EventCollector) -> JsonValue {
    serde_json::to_value(collector.find("turn.failed").unwrap()).unwrap()["data"]["failure"]["code"]
        .clone()
}

fn paid_summary(text: &str) -> Vec<ModelStreamPart> {
    let mut parts = text_parts(text);
    parts.push(ModelStreamPart::Finish {
        finish_reason: FinishReason::Stop,
        usage: usage(11, 3),
        provider_metadata: Some(object(json!({"gateway":{"cost":0.25}}))),
    });
    parts
}

#[tokio::test]
async fn context_limit_headroom_and_unknown_window_keep_the_actual_request() {
    for window in [Some(10_000), None] {
        let policy = "Protected policy. ".repeat(100);
        let expected = policy.clone();
        let model = ScriptedModel::new(move |request, _| {
            assert!(
                !is_summary(request),
                "fixed headroom alone does not repeatedly summarize"
            );
            assert!(
                serde_json::to_string(&request.system)
                    .unwrap()
                    .contains(&expected)
            );
            assert!(
                serde_json::to_string(&request.messages)
                    .unwrap()
                    .contains("current request")
            );
            Ok(reply("OK", FinishReason::Stop))
        });
        let collector = EventCollector::new();
        let harness = ToolLoopHarness::new(scripted_config(
            RunMode::Conversation,
            HarnessToolMap::new(),
            &model,
            &collector,
        ));
        let result = harness
            .run_step(
                limited_session(window, 100, &policy),
                Some(user_input("current request")),
            )
            .await
            .unwrap();
        assert_eq!(model.calls(), 1);
        assert_eq!(kinds(&collector, "compaction.requested"), 0);
        assert_eq!(kinds(&collector, "turn.failed"), 0);
        assert!(
            result
                .session
                .history
                .contains(&ModelMessage::user_text("current request"))
                || history_json(&result.session)
                    .to_string()
                    .contains("current request")
        );
    }
    // Fixed context exceeds headroom, while old history needs a real summary for a known window.
    // The same request with an unknown window must remain unchanged rather than lose context.
    for window in [Some(10_000), None] {
        let policy = "Protected policy. ".repeat(100);
        let protected = "Protected client context. ".repeat(30);
        let expected_policy = policy.clone();
        let expected_protected = protected.clone();
        let model = ScriptedModel::new(move |request, _| {
            if is_summary(request) {
                assert!(window.is_some(), "Unknown-window request stays unchanged");
                return Ok(paid_summary("Prior task progress"));
            }
            let system = serde_json::to_string(&request.system).unwrap();
            let messages = serde_json::to_string(&request.messages).unwrap();
            assert!(system.contains(&expected_policy));
            assert!(messages.contains(&expected_protected));
            assert!(messages.contains("current fallback request"));
            assert!(!messages.contains("eve.harness.compactingInput"));
            let fixed = crate::token_estimate::estimate_tokens(&request.system)
                + crate::token_estimate::estimate_tokens(&request.tools)
                + crate::token_estimate::estimate_tokens(&expected_protected);
            assert!(fixed > 100.0 && fixed < 10_000.0);
            if let Some(window) = window {
                assert!(
                    crate::token_estimate::estimate_tokens(&request.system)
                        + crate::token_estimate::estimate_tokens(&request.messages)
                        + crate::token_estimate::estimate_tokens(&request.tools)
                        <= window as f64
                );
                assert!(!messages.contains("Old bulky evidence"));
            } else {
                assert!(messages.contains("Old bulky evidence"));
            }
            Ok(reply("Fits the actual request", FinishReason::Stop))
        });
        let collector = EventCollector::new();
        let harness = ToolLoopHarness::new(scripted_config(
            RunMode::Conversation,
            HarnessToolMap::new(),
            &model,
            &collector,
        ));
        let mut session = limited_session(window, 100, &policy);
        session.history = vec![
            ModelMessage::user_text("Prior task"),
            ModelMessage::assistant_text("Old bulky evidence. ".repeat(10_000)),
        ]
        .into();
        session.compaction.recent_window_size = 1;
        let mut input = user_input("current fallback request");
        input.client_context = Some(vec![protected]);
        let result = harness.run_step(session, Some(input)).await.unwrap();
        assert!(result.next.is_park());
        assert_eq!(model.calls(), if window.is_some() { 2 } else { 1 });
        assert_eq!(
            super::manual_compaction::summary_requests(&model).len(),
            usize::from(window.is_some())
        );
        assert_eq!(
            kinds(&collector, "compaction.requested"),
            usize::from(window.is_some())
        );
        assert_eq!(
            kinds(&collector, "compaction.completed"),
            usize::from(window.is_some())
        );
        assert_eq!(kinds(&collector, "turn.failed"), 0);
        assert_eq!(
            result
                .session
                .history
                .iter()
                .filter(|message| **message == ModelMessage::user_text("current fallback request"))
                .count(),
            1
        );
    }
}

#[tokio::test]
async fn context_limit_fixed_window_failure_preserves_input_and_smaller_followup_succeeds() {
    for protected_client in [false, true] {
        let model = ScriptedModel::new(|request, _| {
            assert!(!is_summary(request));
            Ok(reply("Shorter request accepted", FinishReason::Stop))
        });
        let collector = EventCollector::new();
        let harness = ToolLoopHarness::new(scripted_config(
            RunMode::Conversation,
            HarnessToolMap::new(),
            &model,
            &collector,
        ));
        let mut input = user_input("owned over-window request");
        let policy = if protected_client {
            "short".to_string()
        } else {
            "Fixed policy. ".repeat(1_000)
        };
        if protected_client {
            input.client_context = Some(vec!["Private current context. ".repeat(1_000)]);
        }
        let failed = harness
            .run_step(limited_session(Some(2_000), 1_500, &policy), Some(input))
            .await
            .unwrap();
        assert!(failed.next.is_park());
        assert_eq!(
            model.calls(),
            0,
            "fixed guard precedes both summary and ordinary provider"
        );
        assert_eq!(kinds(&collector, "turn.failed"), 1);
        assert_eq!(kinds(&collector, "session.failed"), 0);
        assert_eq!(
            serde_json::to_value(collector.find("turn.failed").unwrap()).unwrap()["data"]["code"],
            json!("COMPACTION_FAILED")
        );
        assert_eq!(
            failure_code(&collector),
            json!("model_context_too_small"),
            "a new conversation has no more room than this one"
        );
        let encoded = history_json(&failed.session).to_string();
        assert!(encoded.contains("owned over-window request"));
        assert!(
            !encoded.contains("Private current context"),
            "client context remains ephemeral"
        );
        let mut reopened: HarnessSession =
            serde_json::from_value(serde_json::to_value(failed.session).unwrap()).unwrap();
        reopened.agent.system = "short".into();
        collector.clear();
        let next = harness
            .run_step(reopened, Some(user_input("short follow-up")))
            .await
            .unwrap();
        assert_eq!(model.calls(), 1);
        assert_eq!(kinds(&collector, "turn.failed"), 0);
        assert!(
            history_json(&next.session)
                .to_string()
                .contains("short follow-up")
        );
    }
}

#[tokio::test]
async fn context_limit_paid_summary_blank_or_late_callback_failure_retains_receipt_and_history_once()
 {
    for blank in [true, false] {
        let model = ScriptedModel::new(move |request, _| {
            assert!(
                is_summary(request),
                "no ordinary provider after summary validation failure"
            );
            let text = if blank {
                String::new()
            } else {
                "large summary ".repeat(5_000)
            };
            Ok(paid_summary(&text))
        });
        let collector = EventCollector::new();
        let mut config = scripted_config(
            RunMode::Conversation,
            HarnessToolMap::new(),
            &model,
            &collector,
        );
        if !blank {
            // An oversized successful summary now fits by clipping. Preserve the distinct
            // paid-then-late-failure contract through the existing real callback boundary.
            #[allow(clippy::result_large_err)]
            let fail_validation = || Err(HarnessError::message("late compaction callback failure"));
            config.on_compaction = Some(Arc::new(fail_validation));
        }
        let harness = ToolLoopHarness::new(config);
        let mut session = limited_session(Some(10_000), 5_000, "short policy");
        session.history = vec![ModelMessage::user_text("old evidence ".repeat(10_000))].into();
        session.compaction.recent_window_size = 0;
        let original = session.history.clone();
        let ctx = test_context();
        let failed = adam_context::scoped(
            ctx.clone(),
            harness.run_step(session, Some(user_input("preserved current input"))),
        )
        .await
        .unwrap();
        assert!(failed.next.is_park());
        assert_eq!(model.calls(), 1);
        assert_eq!(
            &failed.session.history[..original.len()],
            original.as_slice()
        );
        assert!(
            history_json(&failed.session)
                .to_string()
                .contains("preserved current input")
        );
        assert_eq!(kinds(&collector, "turn.failed"), 1);
        assert_eq!(kinds(&collector, "compaction.completed"), 0);
        let totals = get_turn_usage_state(failed.session.state.as_ref()).unwrap();
        assert_eq!(totals.session.input_tokens, 11);
        assert_eq!(totals.session.output_tokens, 3);
        assert_eq!(totals.session.cost_usd, 0.25);
        let applied = crate::applied_session::read(&ctx).unwrap().0;
        assert_eq!(
            get_turn_usage_state(applied.state.as_ref()),
            Some(totals.clone())
        );
        assert_eq!(crate::applied_session::read(&ctx).unwrap().0, applied);
    }
}

#[tokio::test]
async fn context_limit_paid_summary_cancel_credits_only_the_completed_native_receipt() {
    let abort = CancelToken::new();
    let signal = abort.clone();
    let model = ScriptedModel::new(move |request, _| {
        assert!(is_summary(request));
        signal.cancel();
        Ok(paid_summary(""))
    });
    let collector = EventCollector::new();
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    );
    config.abort = Some(abort);
    let mut session = test_session();
    session.history = vec![ModelMessage::user_text("old notes ".repeat(10_000))].into();
    session.compaction.threshold = 5_000;
    session.compaction.recent_window_size = 0;
    let ctx = test_context();
    let error = adam_context::scoped(
        ctx.clone(),
        ToolLoopHarness::new(config).run_step(session, Some(user_input("cancelled current input"))),
    )
    .await
    .unwrap_err();
    assert!(crate::turn_cancellation::is_turn_cancellation(&error));
    assert_eq!(kinds(&collector, "turn.failed"), 0);
    let applied = crate::applied_session::read(&ctx).unwrap().0;
    assert_eq!(
        get_turn_usage_state(applied.state.as_ref())
            .unwrap()
            .session
            .input_tokens,
        11
    );
    assert_eq!(crate::applied_session::read(&ctx).unwrap().0, applied);
    assert_eq!(model.calls(), 1);
}

#[tokio::test]
async fn context_limit_multiple_actual_summary_generates_keep_distinct_ordinals() {
    let model = ScriptedModel::new(|request, _| {
        assert!(is_summary(request));
        Ok(paid_summary(&"s".repeat(4_000)))
    });
    let ctx = test_context();
    adam_context::scoped(ctx.clone(), async {
        crate::applied_session::enter();
        let session = test_session();
        crate::applied_session::record(session.clone(), None);
        let observed =
            crate::attempt_usage::SummaryUsage::new(crate::attempt_usage::AttemptUsageOwner {
                session_id: session.session_id.clone(),
                turn_id: "turn_0".into(),
                step_index: 0,
                attempt_index: 7,
                purpose: crate::attempt_usage::AttemptUsagePurpose::Model,
            });
        let mut history = vec![
            ModelMessage::user_text("old prose ".repeat(1_000)),
            ModelMessage::assistant_text("recent answer"),
            ModelMessage::user_text("current request"),
        ];
        for batch in 0..2 {
            if batch > 0 {
                // A genuinely separate compaction after new history, not another summary
                // solely to retry fitting the same checkpoint beside a shorter tail.
                history.push(ModelMessage::user_text("new evidence ".repeat(1_000)));
            }
            history = crate::compaction::compact_messages_with_start(
                &history,
                &(model.clone() as SharedModel),
                &CompactionConfig {
                    threshold: 500,
                    recent_window_size: 2,
                    ..Default::default()
                },
                None,
                BTreeMap::new(),
                None,
                false,
                None,
                None,
                Some(&observed),
            )
            .await
            .unwrap();
        }
        assert_eq!(
            model.calls(),
            2,
            "one actual summary per independently triggered compaction"
        );
        let credited = observed.apply(&session);
        let usage = get_turn_usage_state(credited.state.as_ref()).unwrap();
        assert_eq!(usage.session.input_tokens, 11 * model.calls() as u64);
        assert_eq!(usage.session.output_tokens, 3 * model.calls() as u64);
        assert_eq!(
            get_turn_usage_state(crate::applied_session::read(&ctx).unwrap().0.state.as_ref()),
            Some(usage)
        );
        assert_eq!(observed.apply(&credited), credited);
    })
    .await;
}

// Bounds the live localhost HTTP fixture; no external provider is contacted.
#[allow(clippy::disallowed_methods)]
#[tokio::test]
async fn context_limit_native_openai_http_and_stream_code_stop_one_turn_then_accept_followup() {
    use tokio::io::AsyncWriteExt;
    for status in [400, 413, 200] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let mut posts = Vec::new();
            for index in 0..2 {
                let (mut socket, _) = listener.accept().await.unwrap();
                posts.push(
                    super::anthropic_http_recovery::receive_post(&mut socket)
                        .await
                        .1,
                );
                let (code, mime, body) = if index == 0 {
                    let error = json!({"error":{"code":"context_length_exceeded","message":"maximum context length exceeded"}});
                    if status == 200 {
                        (200, "text/event-stream", format!("data: {error}\n\n"))
                    } else {
                        (status, "application/json", error.to_string())
                    }
                } else {
                    (
                        200,
                        "text/event-stream",
                        format!(
                            "data: {}\n\ndata: [DONE]\n\n",
                            json!({"id":"ok", "choices":[{"index":0,"delta":{"content":"Recovered"},"finish_reason":"stop"}],"usage":{"prompt_tokens":5,"completion_tokens":1,"total_tokens":6}})
                        ),
                    )
                };
                socket.write_all(format!("HTTP/1.1 {code} Fixture\r\nContent-Type: {mime}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
            }
            posts
        });
        let model: SharedModel = StdArc::new(
            adam_model::providers::OpenAiChatModel::new("fixture", "fixture").with_base_url(url),
        );
        let resolve: ResolveModelFn = StdArc::new(move |_, _| {
            let model = model.clone();
            Box::pin(async move { Ok(model) })
        });
        let collector = EventCollector::new();
        let mut config =
            ToolLoopHarnessConfig::new(RunMode::Conversation, HarnessToolMap::new(), resolve);
        config.handle_event = Some(collector.emit_fn());
        config.clock = StdArc::new(TestClock);
        let harness = ToolLoopHarness::new(config);
        let failed = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            harness.run_step(
                test_session(),
                Some(user_input("over-window original request")),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(failed.next.is_park());
        assert_eq!(kinds(&collector, "turn.failed"), 1);
        assert_eq!(kinds(&collector, "session.failed"), 0);
        assert!(
            history_json(&failed.session)
                .to_string()
                .contains("over-window original request")
        );
        let reopened: HarnessSession =
            serde_json::from_value(serde_json::to_value(failed.session).unwrap()).unwrap();
        collector.clear();
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            harness.run_step(reopened, Some(user_input("short follow-up"))),
        )
        .await
        .unwrap()
        .unwrap();
        let posts = server.await.unwrap();
        assert_eq!(
            posts.len(),
            2,
            "one actual failed call and one actual new turn"
        );
        assert!(posts[1].to_string().contains("short follow-up"));
        assert_eq!(kinds(&collector, "turn.failed"), 0);
    }
}

/// The server measured the request and stopped. Whether a new conversation helps depends on
/// what filled the context: the conversation, or what the agent sends with every message.
#[tokio::test]
async fn context_limit_names_what_filled_the_context_when_the_server_refuses_the_size() {
    let long = "Fixed policy. ".repeat(1_000);
    let earlier = vec![
        ModelMessage::user_text("earlier question"),
        ModelMessage::assistant_text("Earlier answer. ".repeat(20)),
    ];
    for (case, window, policy, history, message, expected) in [
        (
            "instructions fill a context of unknown size at the first message",
            None,
            long.as_str(),
            vec![],
            "hello".to_string(),
            "model_context_too_small",
        ),
        (
            "instructions pass the point where a conversation is shortened",
            Some(3_800),
            long.as_str(),
            earlier.clone(),
            "hello".to_string(),
            "model_context_too_small",
        ),
        (
            "earlier messages count",
            None,
            long.as_str(),
            earlier.clone(),
            "hello".to_string(),
            "conversation_too_long",
        ),
        (
            "the first message itself is long",
            None,
            "short",
            vec![],
            "A long message. ".repeat(1_000),
            "conversation_too_long",
        ),
        (
            "a large first message is smaller than the instructions, and a short one can fit",
            None,
            long.as_str(),
            vec![],
            "A long message. ".repeat(400),
            "conversation_too_long",
        ),
    ] {
        let model = ScriptedModel::new(|_, _| {
            Err(adam_model::http::api_error(
                "openai-compatible",
                400,
                &json!({"error":{"code":400,"message":"request (33012 tokens) exceeds the available context size (32768 tokens), try increasing it","type":"exceed_context_size_error"}}).to_string(),
            ))
        });
        let collector = EventCollector::new();
        let harness = ToolLoopHarness::new(scripted_config(
            RunMode::Conversation,
            HarnessToolMap::new(),
            &model,
            &collector,
        ));
        let mut session = limited_session(window, 100_000, policy);
        session.history = history.into();
        let failed = harness
            .run_step(session, Some(user_input(&message)))
            .await
            .unwrap();
        assert!(failed.next.is_park(), "{case}");
        assert_eq!(
            model.calls(),
            1,
            "{case}: the same request is not sent again"
        );
        assert_eq!(failure_code(&collector), json!(expected), "{case}");
    }
}
