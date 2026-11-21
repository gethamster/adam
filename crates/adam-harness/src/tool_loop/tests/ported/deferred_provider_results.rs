//! #4891/#4892: one actual response owns the pending provider-result boundary.
use super::*;
use crate::announcements::{Announcement, set_pending_announcement};
use adam_context::ContextReaderExt;
use adam_context::keys::{HISTORY_STATE_KEY, HistoryState};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use crate::usage_handoff::{
    ProviderCallDescriptor, ProviderCallLookup, ProviderCallOwner, ProviderCallSource,
    SessionDeliveryDecision, SessionDeliveryDecisionSink, UsageHandoffCapture,
};

/// Controlled dispatch contract only. Real native ownership, persistence and recovery are
/// exercised by the Session/SQLite fixture; this sink cannot stand in for that authority.
pub(super) struct ProviderDispatchFixture {
    emit: crate::types::HarnessEmitFn,
    calls: StdArc<PlMutex<std::collections::BTreeMap<String, (ProviderCallDescriptor, bool)>>>,
    fail_terminal_ack: StdArc<AtomicBool>,
}

impl ProviderDispatchFixture {
    pub(super) fn new(emit: crate::types::HarnessEmitFn) -> StdArc<Self> {
        StdArc::new(Self {
            emit,
            calls: StdArc::default(),
            fail_terminal_ack: StdArc::default(),
        })
    }
    pub(super) fn capture(self: &StdArc<Self>) -> UsageHandoffCapture {
        UsageHandoffCapture::new("sess-test")
            .unwrap()
            .with_delivery_decision_sink(self.clone())
    }
}

impl SessionDeliveryDecisionSink for ProviderDispatchFixture {
    fn record(&self, _: &StepInput, _: SessionDeliveryDecision) -> HarnessResult<()> {
        Ok(())
    }
    fn provider_call_owner(&self) -> Option<ProviderCallOwner> {
        Some(ProviderCallOwner {
            run_id: "unit-native-run".into(),
            step_id: "unit-native-step".into(),
            attempt: 1,
        })
    }
    fn mint_provider_call(
        &self,
        source: ProviderCallSource,
    ) -> HarnessResult<ProviderCallDescriptor> {
        Ok(ProviderCallDescriptor::from_native(
            source,
            self.provider_call_owner().unwrap(),
        ))
    }
    fn lookup_provider_call<'a>(
        &'a self,
        call_id: &'a str,
        parent: Option<&'a str>,
        tool: &'a str,
    ) -> futures::future::BoxFuture<'a, HarnessResult<ProviderCallLookup>> {
        Box::pin(async move {
            match self.calls.lock().get(call_id) {
                None => Ok(ProviderCallLookup::Absent),
                Some((descriptor, settled)) => {
                    let request = &descriptor.source().request;
                    let adam_protocol::RuntimeActionRequest::ToolCall { tool_name, .. } = request
                    else {
                        return Err(HarnessError::message("Not a provider tool source."));
                    };
                    if request.parent_call_id() != parent || tool_name != tool {
                        return Err(HarnessError::message(
                            "Provider source parent/tool mismatch.",
                        ));
                    }
                    Ok(if *settled {
                        ProviderCallLookup::Settled(descriptor.clone())
                    } else {
                        ProviderCallLookup::Pending(descriptor.clone())
                    })
                }
            }
        })
    }
    fn emit_provider_call(
        &self,
        descriptors: Vec<ProviderCallDescriptor>,
        event: StreamEventBody,
        messages: Option<Vec<ModelMessage>>,
    ) -> futures::future::BoxFuture<'static, HarnessResult<()>> {
        let calls = self.calls.clone();
        let fail = self.fail_terminal_ack.clone();
        let emit = self.emit.clone();
        Box::pin(async move {
            let terminal = matches!(event, StreamEventBody::ActionResult(_));
            emit(event, messages).await?;
            for descriptor in descriptors {
                calls.lock().insert(
                    descriptor.source().request.call_id().into(),
                    (descriptor, terminal),
                );
            }
            if terminal && fail.swap(false, Ordering::SeqCst) {
                return Err(HarnessError::boundary_hook(HarnessError::message(
                    "after physical terminal",
                )));
            }
            Ok(())
        })
    }
}

fn provider_call() -> ModelStreamPart {
    let mut part = tool_call("server", "web_search", json!({"query":"Current facts"}));
    if let ModelStreamPart::ToolCall {
        provider_executed, ..
    } = &mut part
    {
        *provider_executed = true;
    }
    part
}
fn provider_result() -> ModelStreamPart {
    ModelStreamPart::ToolResult {
        tool_call_id: "server".into(),
        tool_name: "web_search".into(),
        result: json!({"actual":"search result"}),
        is_error: false,
    }
}
fn set_catalog(context: &adam_context::SharedContext, version: &str) {
    let version = version.to_string();
    set_pending_announcement(
        &mut context.lock(),
        "catalog",
        Some(Announcement::new(version.clone(), move |_| {
            Some(format!("Catalog {version}"))
        })),
    );
}
fn assert_waiting_request(request: &ModelRequest) {
    assert!(matches!(
        request.messages.last(),
        Some(ModelMessage::Tool { .. })
    ));
    assert!(crate::provider_tool_history::awaits_provider_tool_result(
        &request.messages
    ));
    let text = serde_json::to_string(&request.messages).unwrap();
    for withheld in [
        "Steering instruction",
        "Durable delivery context",
        "Current client page",
        "Catalog v2",
    ] {
        assert!(!text.contains(withheld), "{text}");
    }
    let body = adam_model::providers::AnthropicModel::new("claude-opus-4-6", "unused-fixture-key")
        .build_body(request)
        .unwrap();
    let tail = body["messages"].as_array().unwrap().last().unwrap();
    assert_eq!(tail["role"], "user");
    assert!(
        tail["content"]
            .as_array()
            .unwrap()
            .iter()
            .any(|part| part["type"] == "tool_result" && part["tool_use_id"] == "local")
    );
    assert!(
        body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|message| message["content"].as_array().unwrap())
            .any(|part| part["type"] == "server_tool_use" && part["id"] == "server")
    );
}

async fn run_deferred_case(result_arrives: bool, empty_retry: bool, quiet_response: bool) {
    assert!(!quiet_response || (!result_arrives && !empty_retry));
    let context = test_context();
    set_catalog(&context, "v1");
    let effects = StdArc::new(AtomicUsize::new(0));
    let observed = effects.clone();
    let mut local =
        HarnessToolDefinition::new("read_file", "Read once", object(json!({"type":"object"})));
    local.execute = Some(HarnessToolDefinition::execute_fn(move |_, _| {
        let effects = observed.clone();
        async move {
            effects.fetch_add(1, Ordering::SeqCst);
            Ok(ToolOutcome::Value(json!("Local body")))
        }
    }));
    let response_index = if empty_retry { 2 } else { 1 };
    let model = ScriptedModel::with_provider("anthropic.messages", move |request, index| {
        if index == 0 {
            return Ok(vec![
                provider_call(),
                tool_call("local", "read_file", json!({})),
                finish(FinishReason::ToolCalls, usage(1, 1)),
            ]);
        }
        if index <= response_index {
            assert_waiting_request(request);
            if index > 1 {
                assert!(
                    request
                        .system
                        .iter()
                        .any(|message| message.content.contains("previous reply was empty"))
                );
                assert!(
                    !serde_json::to_string(&request.messages)
                        .unwrap()
                        .contains("previous reply was empty")
                );
            }
            if empty_retry && index == 1 {
                // An intentional root Stop is quiet success; Other still exercises retry notes.
                return Ok(vec![finish(FinishReason::Other, usage(1, 0))]);
            }
            let mut parts = if result_arrives {
                vec![provider_result()]
            } else {
                vec![]
            };
            if quiet_response {
                parts.push(finish(FinishReason::Stop, usage(1, 0)));
            } else {
                parts.extend(reply("The next response completed.", FinishReason::Stop));
            }
            return Ok(parts);
        }
        assert_eq!(
            index,
            response_index + 1,
            "No duplicate provider invocation"
        );
        let text = serde_json::to_string(&request.messages).unwrap();
        for released in [
            "Steering instruction",
            "Durable delivery context",
            "Current client page",
            "Catalog v2",
        ] {
            assert!(text.contains(released), "{text}");
        }
        assert_eq!(text.matches("Steering instruction").count(), 1);
        let results:Vec<_>=request.messages.iter().filter_map(|message| match message {ModelMessage::Tool{content,..}=>Some(content),_=>None}).flatten().filter(|part| matches!(part,ToolContentPart::ToolResult{tool_call_id,..} if tool_call_id=="server")).collect();
        assert_eq!(results.len(), usize::from(!result_arrives));
        if !result_arrives {
            assert!(
                serde_json::to_string(&results)
                    .unwrap()
                    .contains("execution outcome is unknown")
            );
        }
        let _ = adam_model::providers::AnthropicModel::new("claude-opus-4-6", "unused-fixture-key")
            .build_body(request)?;
        Ok(reply("Steering applied.", FinishReason::Stop))
    });
    let collector = EventCollector::new();
    let native = ProviderDispatchFixture::new(collector.emit_fn());
    let capture = native.capture();
    let config = || {
        scripted_config(
            RunMode::Conversation,
            tool_map(vec![local.clone()]),
            &model,
            &collector,
        )
    };
    let first = capture
        .scope(adam_context::scoped(
            context.clone(),
            Box::pin(ToolLoopHarness::new(config()).run_step(
                test_session(),
                Some(user_input("Search and read the file.")),
            )),
        ))
        .await
        .unwrap();
    assert!(first.next.is_continue());
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    assert_eq!(
        context
            .lock()
            .get(&HISTORY_STATE_KEY)
            .unwrap()
            .announcements["catalog"],
        "v1"
    );
    set_catalog(&context, "v2");
    let steering = StepInput {
        message: Some(UserContent::Text("Steering instruction".into())),
        context: Some(vec!["Durable delivery context".into()]),
        client_context: Some(vec!["Current client page".into()]),
        ..Default::default()
    };
    let second = capture
        .scope(adam_context::scoped(
            context.clone(),
            Box::pin(ToolLoopHarness::new(config()).run_step(first.session, Some(steering))),
        ))
        .await
        .unwrap();
    assert!(
        second.next.is_continue(),
        "Queued input is released after one response"
    );
    assert_eq!(model.calls(), response_index + 1);
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    let baseline = context
        .lock()
        .get(&HISTORY_STATE_KEY)
        .cloned()
        .unwrap_or_else(HistoryState::default);
    assert_eq!(baseline.announcements["catalog"], "v1");
    assert!(crate::pending_input_batches::get_deferred_step_input(&second.session).is_some());
    let bytes = serde_json::to_vec(&second.session).unwrap();
    let bound = context
        .lock()
        .get(&adam_context::keys::SESSION_KEY)
        .cloned()
        .unwrap();
    let mut durable_context = context.lock().fork();
    durable_context.delete(&adam_context::keys::SESSION_KEY);
    let snapshot = adam_context::serialize_context(&durable_context).unwrap();
    let mut cold = adam_context::deserialize_context(snapshot).await.unwrap();
    cold.set_virtual_context(&adam_context::keys::SESSION_KEY, bound);
    let cold = adam_context::share(cold);
    set_catalog(&cold, "v2");
    let done = capture
        .scope(adam_context::scoped(
            cold.clone(),
            Box::pin(
                ToolLoopHarness::new(config())
                    .run_step(serde_json::from_slice(&bytes).unwrap(), None),
            ),
        ))
        .await
        .unwrap();
    assert!(done.next.is_park());
    assert_eq!(model.calls(), response_index + 2);
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    assert!(crate::pending_input_batches::get_deferred_step_input(&done.session).is_none());
    assert_eq!(
        cold.lock().get(&HISTORY_STATE_KEY).unwrap().announcements["catalog"],
        "v2"
    );
    let history = serde_json::to_string(&done.session.history).unwrap();
    assert_eq!(history.matches("Steering instruction").count(), 1);
    assert!(!history.contains("previous reply was empty"));
    let requests = events_of(&collector, "actions.requested");
    let introductions: Vec<_> = requests
        .iter()
        .filter(|event| {
            event["data"]["actions"]
                .as_array()
                .unwrap()
                .iter()
                .any(|action| action["callId"] == "server")
        })
        .collect();
    assert_eq!(
        introductions.len(),
        1,
        "A deferred result never reintroduces its call"
    );
    for result in events_of(&collector, "action.result")
        .iter()
        .filter(|event| event["data"]["result"]["callId"] == "server")
    {
        for coordinate in ["sequence", "stepIndex", "turnId"] {
            assert_eq!(
                result["data"][coordinate],
                introductions[0]["data"][coordinate]
            );
        }
    }
    let provider_events = events_of(&collector, "action.result")
        .into_iter()
        .filter(|event| event["data"]["result"]["callId"] == "server")
        .count();
    assert_eq!(
        provider_events,
        usize::from(result_arrives),
        "Pure history repair adds no action settlement"
    );
}

#[tokio::test]
async fn holds_input_and_catalog_for_one_response_with_and_without_the_deferred_result() {
    for arrives in [false, true] {
        run_deferred_case(arrives, false, false).await;
    }
    // A genuine quiet root Stop still holds queued input/catalog until this response completes,
    // then the cold next step releases them once and repairs the missing provider result.
    run_deferred_case(false, false, true).await;
}

#[tokio::test]
async fn keeps_empty_retry_notes_system_only_and_releases_queued_input_after_the_response() {
    run_deferred_case(true, true, false).await;
}

#[test]
fn steering_split_keeps_attributed_answers_and_native_receipt_evidence_in_the_current_invocation() {
    let response = InputResponse {
        request_id: "approval-1".into(),
        option_id: Some("approve".into()),
        text: None,
    };
    let receipt = adam_protocol::NativeApprovalReceipt::for_admitted_response(
        adam_protocol::AcceptedDeliveryReceipt::new("session".into(), "delivery".into()).unwrap(),
        "session",
        None,
        Some("source".into()),
        response.clone(),
    )
    .unwrap();
    let mut input = StepInput {
        native_approval_receipts: vec![receipt.clone()],
        attributed_input_responses: Some(vec![adam_protocol::AttributedInputResponse {
            source_delivery_id: Some("source".into()),
            auth: None,
            response: response.clone(),
        }]),
        input_responses: Some(vec![response]),
        message: Some(UserContent::Text("Steering".into())),
        context: Some(vec!["Context".into()]),
        client_context: Some(vec!["Client".into()]),
        ..Default::default()
    };
    let attributed = input.attributed_input_responses.clone();
    let responses = input.input_responses.clone();
    let queued = take_steering_input(&mut input);
    assert_eq!(input.native_approval_receipts, vec![receipt]);
    assert_eq!(input.attributed_input_responses, attributed);
    assert_eq!(input.input_responses, responses);
    assert!(input.message.is_none());
    assert!(input.context.is_none());
    assert!(input.client_context.is_none());
    assert!(queued.native_approval_receipts.is_empty());
    assert!(queued.attributed_input_responses.is_none());
    assert!(queued.input_responses.is_none());
    let saved = serde_json::to_value(&queued).unwrap();
    assert!(!saved.to_string().contains("approval-1"));
    assert_eq!(serde_json::from_value::<StepInput>(saved).unwrap(), queued);
}

fn source_state(sequence: u64, step_index: u64) -> crate::emission_state::HarnessEmissionState {
    crate::emission_state::HarnessEmissionState {
        assistant_output_started: None,
        session_started: true,
        sequence,
        step_index,
        turn_id: format!("turn-{sequence}"),
    }
}
fn streamed_provider_call() -> crate::model_call::HarnessStreamPart {
    crate::model_call::HarnessStreamPart::ToolCall(crate::step_hooks::StepToolCall {
        tool_call_id: "server".into(),
        tool_name: "web_search".into(),
        input: json!({"query":"original"}),
        raw_input: None,
        provider_executed: true,
        invalid: None,
        dynamic: false,
        provider_metadata: None,
    })
}
fn streamed_provider_result(error: bool) -> crate::model_call::HarnessStreamPart {
    if error {
        crate::model_call::HarnessStreamPart::ToolError(crate::step_hooks::StepToolError {
            tool_call_id: "server".into(),
            tool_name: "web_search".into(),
            input: json!({"query":"changed result-side data"}),
            error: "late search failed".into(),
            provider_executed: true,
        })
    } else {
        crate::model_call::HarnessStreamPart::ToolResult(crate::step_hooks::StepToolResult {
            tool_call_id: "server".into(),
            tool_name: "web_search".into(),
            input: json!({"query":"changed result-side data"}),
            output: json!({"actual":"late search"}),
            provider_executed: true,
            preliminary: false,
        })
    }
}
async fn consume_provider_parts(
    collector: &StdArc<EventCollector>,
    state: &crate::emission_state::HarnessEmissionState,
    parts: Vec<crate::model_call::HarnessStreamPart>,
    calls: Option<crate::emission::AttemptCalls>,
) -> HarnessResult<crate::emission::EmittedStreamContent> {
    let options = crate::emission::StreamActionEmissionOptions {
        result_origins: Default::default(),
        attempt_calls: calls,
        excluded_action_tool_names: Default::default(),
        tools: HarnessToolMap::new(),
    };
    crate::emission::emit_stream_content(
        &collector.emit_fn(),
        state,
        Box::pin(futures::stream::iter(parts)),
        Some(&options),
    )
    .await
}

#[tokio::test]
async fn native_descriptor_settles_late_success_and_error_at_original_coordinates_once() {
    for error in [false, true] {
        let collector = EventCollector::new();
        let native = ProviderDispatchFixture::new(collector.emit_fn());
        let original = source_state(7, 2);
        native
            .capture()
            .scope(consume_provider_parts(
                &collector,
                &original,
                vec![streamed_provider_call()],
                None,
            ))
            .await
            .unwrap();
        let later = source_state(11, 4);
        // Fresh runtime capture, retained source descriptor; model-result input cannot replace it.
        native
            .capture()
            .scope(consume_provider_parts(
                &collector,
                &later,
                vec![streamed_provider_result(error)],
                None,
            ))
            .await
            .unwrap();
        native
            .capture()
            .scope(consume_provider_parts(
                &collector,
                &later,
                vec![streamed_provider_result(!error)],
                None,
            ))
            .await
            .unwrap();
        assert_eq!(events_of(&collector, "actions.requested").len(), 1);
        let results = events_of(&collector, "action.result");
        assert_eq!(results.len(), 1, "Settled calls cannot be resurrected");
        assert_eq!(results[0]["data"]["sequence"], 7);
        assert_eq!(results[0]["data"]["stepIndex"], 2);
        assert_eq!(results[0]["data"]["turnId"], "turn-7");
        assert_eq!(results[0]["data"]["result"]["toolName"], "web_search");
        assert_eq!(
            results[0]["data"]["status"],
            if error { "failed" } else { "completed" }
        );
        let calls = native.calls.lock();
        assert_eq!(
            calls["server"].0.source().request.input(),
            &object(json!({"query":"original"}))
        );
    }
}

#[tokio::test]
async fn terminal_commit_without_handler_ack_is_not_replaced_by_abandonment_or_repeated_result() {
    let collector = EventCollector::new();
    let native = ProviderDispatchFixture::new(collector.emit_fn());
    let calls = crate::emission::AttemptCalls::default();
    let state = source_state(3, 1);
    native
        .capture()
        .scope(consume_provider_parts(
            &collector,
            &state,
            vec![streamed_provider_call()],
            Some(calls.clone()),
        ))
        .await
        .unwrap();
    native.fail_terminal_ack.store(true, Ordering::SeqCst);
    let error = native
        .capture()
        .scope(consume_provider_parts(
            &collector,
            &source_state(4, 8),
            vec![streamed_provider_result(false)],
            Some(calls.clone()),
        ))
        .await
        .unwrap_err();
    assert!(
        error.is_boundary_hook(),
        "The original handler failure stays observable; actual {error:?}"
    );
    native
        .capture()
        .scope(calls.settle(&collector.emit_fn()))
        .await
        .unwrap();
    native
        .capture()
        .scope(consume_provider_parts(
            &collector,
            &source_state(4, 8),
            vec![streamed_provider_result(false)],
            None,
        ))
        .await
        .unwrap();
    assert_eq!(events_of(&collector, "actions.requested").len(), 1);
    let results = events_of(&collector, "action.result");
    assert_eq!(results.len(), 1);
    assert_eq!(
        results[0]["data"]["result"]["output"],
        json!({"actual":"late search"})
    );
    assert!(results[0]["data"]["error"].is_null());
}

#[tokio::test]
async fn missing_native_owner_never_fabricates_a_late_introduction_but_same_stream_still_validates()
{
    let collector = EventCollector::new();
    let state = source_state(1, 0);
    let error = consume_provider_parts(
        &collector,
        &state,
        vec![streamed_provider_result(false)],
        None,
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("unavailable"));
    assert!(collector.events.lock().is_empty());
    consume_provider_parts(
        &collector,
        &state,
        vec![streamed_provider_call(), streamed_provider_result(false)],
        None,
    )
    .await
    .unwrap();
    assert_eq!(events_of(&collector, "actions.requested").len(), 1);
    assert_eq!(events_of(&collector, "action.result").len(), 1);
}

#[tokio::test]
async fn source_lookup_refuses_foreign_parent_or_tool_without_new_publication() {
    for (parent, tool) in [(Some("foreign-parent"), "web_search"), (None, "other-tool")] {
        let collector = EventCollector::new();
        let native = ProviderDispatchFixture::new(collector.emit_fn());
        let source = ProviderCallSource {
            request: adam_protocol::RuntimeActionRequest::ToolCall {
                call_id: "server".into(),
                parent_call_id: parent.map(str::to_owned),
                input: object(json!({"query":"original"})),
                tool_name: tool.into(),
            },
            sequence: 2,
            step_index: 1,
            turn_id: "owned-turn".into(),
        };
        native.calls.lock().insert(
            "server".into(),
            (native.mint_provider_call(source).unwrap(), false),
        );
        let error = native
            .capture()
            .scope(consume_provider_parts(
                &collector,
                &source_state(9, 8),
                vec![streamed_provider_result(false)],
                None,
            ))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("parent/tool mismatch"));
        assert!(collector.events.lock().is_empty());
        assert!(!native.calls.lock()["server"].1);
    }
}

#[tokio::test]
async fn unavailable_prefix_and_invalid_absent_input_cannot_acquire_call_ownership() {
    struct Unavailable;
    impl SessionDeliveryDecisionSink for Unavailable {
        fn record(&self, _: &StepInput, _: SessionDeliveryDecision) -> HarnessResult<()> {
            Ok(())
        }
        fn provider_call_owner(&self) -> Option<ProviderCallOwner> {
            Some(ProviderCallOwner {
                run_id: "unavailable".into(),
                step_id: "unavailable".into(),
                attempt: 1,
            })
        }
    }
    let collector = EventCollector::new();
    let capture = UsageHandoffCapture::new("sess-test")
        .unwrap()
        .with_delivery_decision_sink(StdArc::new(Unavailable));
    let error = capture
        .scope(consume_provider_parts(
            &collector,
            &source_state(1, 0),
            vec![streamed_provider_result(false)],
            None,
        ))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("unavailable"));
    assert!(collector.events.lock().is_empty());

    let native = ProviderDispatchFixture::new(collector.emit_fn());
    let mut result = streamed_provider_result(false);
    let crate::model_call::HarnessStreamPart::ToolResult(result) = &mut result else {
        unreachable!()
    };
    result.input = json!("invalid object");
    let part = crate::model_call::HarnessStreamPart::ToolResult(result.clone());
    native
        .capture()
        .scope(consume_provider_parts(
            &collector,
            &source_state(1, 0),
            vec![part],
            None,
        ))
        .await
        .unwrap();
    assert!(events_of(&collector, "actions.requested").is_empty());
    assert_eq!(events_of(&collector, "action.result").len(), 1);
    assert!(
        native.calls.lock().is_empty(),
        "Invalid fallback cannot mint an introduction"
    );
}
