//! Authored callbacks read the actual native Session prompt projection, not a JSON decision.
use super::*;
use adam_channel::define_channel::ChannelEvents;
use std::sync::LazyLock;

const KIND: &str = "typed-public-next-prompt";
type PromptObservation = (String, Option<String>);
static OBSERVED: LazyLock<Mutex<Vec<PromptObservation>>> = LazyLock::new(|| Mutex::new(Vec::new()));
fn channel() -> adam_channel::compiled_channel::Channel {
    define_channel(
        ChannelDefinition::<()>::new(Vec::new())
            .kind_hint(KIND)
            .deliver(|payload, _| async move {
                Ok(Some(ChannelDeliveryReplacement {
                    answer_text: Some("no".into()),
                    ..payload.into_replacement()
                }))
            })
            .events(
                ChannelEvents::default()
                    .session_waiting(|_, channel, _| async move {
                        let head = channel
                            .session
                            .next_prompt()?
                            .map(|request| request.request_id);
                        OBSERVED.lock().push(("session.waiting".into(), head));
                        Ok(())
                    })
                    .input_requested(|_, channel, _| async move {
                        let head = channel
                            .session
                            .next_prompt()?
                            .map(|request| request.request_id);
                        OBSERVED.lock().push(("input.requested".into(), head));
                        Ok(())
                    })
                    .turn_completed(|_, _, _| async move {
                        OBSERVED.lock().push(("turn.completed".into(), None));
                        Ok(())
                    })
                    .input_resolved(|_, channel, _| async move {
                        let head = channel
                            .session
                            .next_prompt()?
                            .map(|request| request.request_id);
                        OBSERVED.lock().push(("input.resolved".into(), head));
                        Ok(())
                    }),
            ),
    )
}
pub(super) fn register_adapters() {
    adam_runtime::compiled_agent_cache::register_framework_adapter(channel().adapter.clone());
}
fn request(id: &str) -> InputRequest {
    serde_json::from_value(
        json!({"kind":"question","requestId":id,"prompt":id,"allowFreeform":false,
        "options":[{"id":"yes","label":"Yes"},{"id":"no","label":"No"}],
        "action":{"kind":"tool-call","callId":id,"toolName":"ask","input":{}}}),
    )
    .unwrap()
}

#[tokio::test]
async fn an_actual_partial_answer_publishes_one_advanced_head_callback_without_model_or_turn_settlement()
 {
    OBSERVED.lock().clear();
    let model_calls = Arc::new(AtomicUsize::new(0));
    let calls = model_calls.clone();
    let model = Arc::new(MockModel::respond(move |_| {
        calls.fetch_add(1, Ordering::SeqCst);
        MockModelResponse::from("must remain parked")
    }));
    let mut owner = adam_context::deserialize_context(
        serialized_context_with_channel(channel().adapter.clone()).await,
    )
    .await
    .unwrap();
    owner.set(&adam_context::keys::AUTH_KEY, Some(original_auth()));
    owner.set(
        &adam_context::keys::INITIATOR_AUTH_KEY,
        Some(original_auth()),
    );
    let owner = adam_context::share(owner);
    let initial = adam_context::scoped(owner.clone(), async {
        adam_harness::pending_input_batches::append_pending_input_batch(
            &HarnessSession {
                session_id: "parent-session".into(),
                ..stub_session()
            },
            Some(
                adam_harness::pending_input_batches::PendingInputBatchEvent {
                    sequence: 0,
                    step_index: 0,
                    turn_id: "turn_0".into(),
                },
            ),
            None,
            vec![request("raw-question-a"), request("raw-question-b")],
            None,
            Vec::new(),
        )
    })
    .await;
    let context = adam_context::serialize_context(&owner.lock()).unwrap();
    let mut step = Step::new(
        context,
        durable_state(&initial),
        script_call(move |mut call| {
            let model = model.clone();
            async move {
                assert_eq!(
                    call.input.as_ref().unwrap().message_auth,
                    Some(Some(original_auth()))
                );
                call.session.agent.model_reference =
                    Some(adam_context::keys::RuntimeModelReference {
                        model: adam_compiler::manifest::CompiledRuntimeModelReference {
                            id: "mock/prompt-view".into(),
                            routing: adam_definitions::agent::ModelRouting::External {
                                provider: "mock".into(),
                            },
                            context_window_tokens: None,
                            max_output_tokens: None,
                            provider_options: None,
                            prompt_cache_ttl: None,
                            source: None,
                        },
                        reasoning: None,
                    });
                let resolve: adam_harness::ResolveModelFn = Arc::new(move |_, _| {
                    let model = model.clone() as adam_model::SharedModel;
                    Box::pin(async move { Ok(model) })
                });
                let mut config = adam_harness::ToolLoopHarnessConfig::new(
                    RunMode::Conversation,
                    Default::default(),
                    resolve,
                );
                config.handle_event = Some(call.handle_event);
                let harness = adam_harness::ToolLoopHarness::new(config);
                Box::pin(harness.run_step(call.session, call.input))
                    .await
                    .map_err(|error| Box::new(error) as BoxError)
            }
        }),
    );
    step.input = Some(deliver(json!({"auth":original_auth(),
        "deliveryMetadata":[{"channelKind":KIND,"channelName":KIND,"deliveryId":"raw-question-source","payloadIndex":0}],
        "payloads":[{"message":"DISPLAY attributed answer","__eveInputText":"yes"}]})));
    let result = turn_step(step).await.unwrap();
    assert_eq!(model_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        &*OBSERVED.lock(),
        &[("session.waiting".into(), Some("raw-question-b".into()))]
    );
    let private = result.fields.session_state.session_state().unwrap();
    let deferred = &private[adam_harness::pending_input_batches::DEFERRED_STEP_INPUT_KEY];
    assert_eq!(deferred["inputResponses"][0]["optionId"], "no");
    assert_eq!(
        deferred["attributedInputResponses"][0]["auth"]["principalId"],
        original_auth().principal_id
    );
    let output = serde_json::to_value(&result).unwrap();
    fn marker_paths(value: &serde_json::Value, path: &str, out: &mut Vec<String>) {
        match value {
            serde_json::Value::String(text) if text.contains("DISPLAY attributed answer") => {
                out.push(path.into())
            }
            serde_json::Value::Array(values) => {
                for (i, value) in values.iter().enumerate() {
                    marker_paths(value, &format!("{path}/{i}"), out);
                }
            }
            serde_json::Value::Object(values) => {
                for (key, value) in values {
                    marker_paths(value, &format!("{path}/{key}"), out);
                }
            }
            _ => {}
        }
    }
    let mut paths = Vec::new();
    marker_paths(&output, "", &mut paths);
    // The existing Session title fallback legitimately derives a first title from delivered
    // display text. Consumed answer text must not enter history or the public prompt view.
    assert_eq!(
        paths,
        vec!["/serializedContext/eve.sessionTitle".to_string()]
    );
    let stored = history_json(&result.fields.session_state).to_string();
    assert!(!stored.contains("DISPLAY attributed answer"));
    assert!(
        !stored.contains("eve.runtime.typedQuestionOrigins"),
        "private classification stays outside model history"
    );
    // The native publisher binds its actual pending owner before the sink invokes the authored
    // callback. Events alone cannot create display rows or answer authority.
    let context = adam_context::serialize_context(&owner.lock()).unwrap();
    let mut step = Step::new(
        context,
        durable_state(&stub_session()),
        script_call(|mut call| async move {
            call.session = adam_harness::pending_input_batches::append_pending_input_batch(
                &call.session,
                Some(
                    adam_harness::pending_input_batches::PendingInputBatchEvent {
                        sequence: 0,
                        step_index: 0,
                        turn_id: "turn_0".into(),
                    },
                ),
                None,
                vec![request("event-a"), request("event-b")],
                None,
                Vec::new(),
            );
            call.session = adam_harness::prompt_selection::record_local_requests(&call.session)?;
            adam_harness::prompt_selection::publish_prompt_view(&call.session)?;
            (call.handle_event)(
                StreamEventBody::InputRequested(InputRequestedData {
                    requests: vec![request("event-a"), request("event-b")],
                    sequence: 0,
                    step_index: 0,
                    turn_id: "turn_0".into(),
                }),
                None,
            )
            .await?;
            for id in ["event-a", "event-b"] {
                (call.handle_event)(
                    StreamEventBody::InputResolved(adam_protocol::InputResolvedData {
                        resolutions: vec![adam_protocol::InputResolution {
                            request_id: id.into(),
                            kind: adam_protocol::InputRequestKind::Question,
                            outcome: adam_protocol::InputResolutionOutcome::Answered,
                            response: None,
                        }],
                        sequence: 0,
                        step_index: 0,
                        turn_id: "turn_0".into(),
                    }),
                    None,
                )
                .await?;
            }
            call.session = adam_harness::pending_input_batches::remove_pending_input_batches(
                &call.session,
                &adam_harness::pending_input_batches::try_get_pending_input_batches(
                    call.session.state.as_ref(),
                )?,
            );
            call.session = adam_harness::pending_input_batches::append_pending_input_batch(
                &call.session,
                Some(
                    adam_harness::pending_input_batches::PendingInputBatchEvent {
                        sequence: 0,
                        step_index: 0,
                        turn_id: "turn_0".into(),
                    },
                ),
                None,
                vec![request("clear-head")],
                None,
                Vec::new(),
            );
            call.session = adam_harness::prompt_selection::record_local_requests(&call.session)?;
            adam_harness::prompt_selection::publish_prompt_view(&call.session)?;
            (call.handle_event)(
                StreamEventBody::InputRequested(InputRequestedData {
                    requests: vec![request("clear-head")],
                    sequence: 0,
                    step_index: 0,
                    turn_id: "turn_0".into(),
                }),
                None,
            )
            .await?;
            call.session = adam_harness::pending_input_batches::remove_pending_input_batches(
                &call.session,
                &adam_harness::pending_input_batches::try_get_pending_input_batches(
                    call.session.state.as_ref(),
                )?,
            );
            (call.handle_event)(
                StreamEventBody::ContextCleared(adam_protocol::ContextClearedData {
                    sequence: 0,
                    session_id: call.session.session_id.clone(),
                    turn_id: "turn_0".into(),
                }),
                None,
            )
            .await?;
            (call.handle_event)(
                adam_harness::emission::session_waiting_event(&call.session.continuation_token),
                None,
            )
            .await?;
            Ok(StepResult::park(call.session))
        }),
    );
    step.input = Some(deliver(
        json!({"auth":original_auth(),"payloads":[{"message":"Publish native prompt events"}]}),
    ));
    turn_step(step).await.unwrap();
    assert_eq!(
        &*OBSERVED.lock(),
        &[
            ("session.waiting".into(), Some("raw-question-b".into())),
            ("input.requested".into(), Some("event-a".into())),
            ("input.resolved".into(), Some("event-b".into())),
            ("input.resolved".into(), None),
            ("input.requested".into(), Some("clear-head".into())),
            ("session.waiting".into(), None),
        ]
    );
}
